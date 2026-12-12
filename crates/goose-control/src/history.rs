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

mod task_tails;

use std::collections::VecDeque;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::UNIX_EPOCH;

use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_exec::MetricsSnapshot;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::format_date32;
use goose_optimizer::RuleTraceEntry;
use goose_vector::RowVector;
use parking_lot::Mutex;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Number;
use serde_json::Value;

use crate::catalog::FieldDto;
use crate::catalog::schema_to_field_dtos;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RoutingMode {
    LocalScaleUp,
    DistributedCluster,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum QueryStatus {
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RboTraceDto {
    pub iteration: usize,
    pub rule_name: String,
    pub changed: bool,
    pub plan_tree: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MetricsDto {
    pub wall_time_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_timing: Option<ScanTimingDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fragment_reads: Option<FragmentReadsDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_parquet_footers: Option<FooterReadsDto>,
    #[serde(default)]
    pub spilled_bytes: u64,
    #[serde(default)]
    pub spill_files: u64,
    pub rows_in: u64,
    pub rows_out: u64,
    pub batches_in: u64,
    pub batches_out: u64,
    pub morsels_processed: u64,
    pub bytes_scanned: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
}

/// Object-store ranges requested by the Parquet reader, above the cache.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct FooterReadsDto {
    pub opens: u64,
    pub ranges: u64,
    pub bytes: u64,
}

impl From<goose_vector::FooterReads> for FooterReadsDto {
    fn from(r: goose_vector::FooterReads) -> Self {
        Self {
            opens: r.opens,
            ranges: r.ranges,
            bytes: r.bytes,
        }
    }
}

/// Storage operations on the root of a distributed stage.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FragmentReadsDto {
    pub get_requests: u64,
    pub get_bytes: u64,
    pub get_ms: f64,
    pub stat_requests: u64,
    pub stat_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parquet_footers: Option<FooterReadsDto>,
}

/// Sample totals cover only source intervals with a working thread CPU clock.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScanTimingDto {
    #[serde(default)]
    pub planned_row_groups: u64,
    pub read_intervals: u64,
    pub cpu_samples: u64,
    pub unavailable_samples: u64,
    pub sampled_source_cpu_ms: Option<f64>,
    pub sampled_source_wall_ms: f64,
    pub claim_calls: u64,
    pub claim_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShuffleEdgeDto {
    pub exchange: String,
    pub sender: Option<u32>,
    pub receiver: Option<u32>,
    pub counters: std::collections::BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShuffleProfileDto {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub critical_path: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stages: Vec<Value>,
    #[serde(default)]
    pub truncated: bool,
    pub edges: Vec<ShuffleEdgeDto>,
    #[serde(default)]
    pub omitted_edge_count: u64,
    #[serde(default)]
    pub omitted_edge_count_estimated: bool,
    #[serde(default)]
    pub omitted_counters: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    pub prior_attempt_missing: bool,
    pub missing_workers: Vec<String>,
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageMemoryDto {
    pub stage_id: u64,
    pub dispatched_bytes: Option<u64>,
    /// Distinct pool limits reported by participating workers, including unbounded (null).
    pub effective_bytes: std::collections::BTreeSet<Option<u64>>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueryTimingDto {
    pub planning_ns: u64,
    pub open_job_ns: u64,
    pub final_stage_ns: u64,
    pub result_collect_ns: u64,
    pub clear_job_ns: u64,
    pub post_exec_ns: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProfileNodeDto {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_timing_ns: Option<QueryTimingDto>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stage_memory: Vec<StageMemoryDto>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub omitted_stage_memory_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shuffle: Option<ShuffleProfileDto>,
    /// Process-local recorder identities. Strings preserve all 64 bits in JSON viewers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_operator_ids: Vec<String>,
    pub operator: String,
    pub metrics: MetricsDto,
    pub children: Vec<ProfileNodeDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryRecord {
    #[serde(default = "default_tenant_id")]
    pub tenant_id: String,
    #[serde(default = "default_tenant_weight")]
    pub tenant_weight: u32,
    pub query_id: u64,
    pub sql: String,
    pub status: QueryStatus,
    pub routing_mode: RoutingMode,
    pub started_at_ms: u64,
    pub wall_ms: f64,
    pub rows_out: u64,
    pub bytes_scanned: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
    pub logical_plan: Option<String>,
    pub optimized_plan: Option<String>,
    pub rbo_trace: Vec<RboTraceDto>,
    pub physical_plan: Option<String>,
    pub profile: Option<ProfileNodeDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sink_summary: Option<goose_io::SinkCommitSummary>,
    pub error: Option<String>,
}

pub(crate) fn default_tenant_id() -> String {
    goose_ir::tenant::DEFAULT_TENANT_ID.into()
}
pub(crate) fn default_tenant_weight() -> u32 {
    goose_ir::tenant::DEFAULT_TENANT_WEIGHT
}

pub struct QueryHistory {
    next_id: AtomicU64,
    max_entries: usize,
    entries: Mutex<VecDeque<QueryRecord>>,
}

impl QueryHistory {
    pub fn new(max_entries: usize) -> Self {
        Self {
            next_id: AtomicU64::new(1),
            max_entries: max_entries.max(1),
            entries: Mutex::new(VecDeque::with_capacity(max_entries.min(512))),
        }
    }

    pub(crate) fn resume_after(&self, id: u64) {
        self.next_id
            .fetch_max(id.saturating_add(1), Ordering::Relaxed);
    }

    pub fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub fn record(&self, rec: QueryRecord) {
        let mut guard = self.entries.lock();
        if guard.len() >= self.max_entries {
            guard.pop_front();
        }
        guard.push_back(rec);
    }

    /// Returns records newest-first, up to `limit` entries.
    pub fn list(&self, limit: usize) -> Vec<QueryRecord> {
        self.list_for_tenant(limit, None)
    }
    pub(crate) fn list_for_tenant(&self, limit: usize, tenant: Option<&str>) -> Vec<QueryRecord> {
        self.entries
            .lock()
            .iter()
            .rev()
            .filter(|r| tenant.is_none_or(|id| id == r.tenant_id))
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn get(&self, query_id: u64) -> Option<QueryRecord> {
        let guard = self.entries.lock();
        guard.iter().rev().find(|r| r.query_id == query_id).cloned()
    }
}

pub fn now_epoch_ms() -> u64 {
    goose_ir::GlobalContext::current()
        .now_system_time()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub fn metrics_to_dto(m: &MetricsSnapshot) -> MetricsDto {
    MetricsDto {
        wall_time_ms: (m.wall_time_ns as f64) / 1_000_000.0,
        scan_timing: m.scan_timing.recorded().then(|| {
            let t = &m.scan_timing;
            ScanTimingDto {
                planned_row_groups: t.planned_row_groups,
                read_intervals: t.read_intervals,
                cpu_samples: t.cpu_samples,
                unavailable_samples: t.unavailable_samples,
                sampled_source_cpu_ms: (t.cpu_samples != 0)
                    .then_some(t.sampled_cpu_ns as f64 / 1e6),
                sampled_source_wall_ms: t.sampled_wall_ns as f64 / 1e6,
                claim_calls: t.claim_calls,
                claim_ms: t.claim_ns as f64 / 1e6,
            }
        }),
        coordinator_parquet_footers: None,
        fragment_reads: {
            let r = &m.fragment_reads;
            r.recorded().then_some(FragmentReadsDto {
                parquet_footers: (r.parquet_footers.opens > 0).then(|| r.parquet_footers.into()),
                get_requests: r.get_requests,
                get_bytes: r.get_bytes,
                get_ms: r.get_ns as f64 / 1e6,
                stat_requests: r.stat_requests,
                stat_ms: r.stat_ns as f64 / 1e6,
            })
        },
        spilled_bytes: m.spilled_bytes,
        spill_files: m.spill_files,
        rows_in: m.rows_in,
        rows_out: m.rows_out,
        batches_in: m.batches_in,
        batches_out: m.batches_out,
        morsels_processed: m.morsels_processed,
        bytes_scanned: m.bytes_scanned,
        pruned_row_groups: m.pruned_row_groups,
        pruned_files: m.pruned_files,
    }
}

pub fn execution_profile_to_dto(profile: &ExecutionProfile) -> Option<ProfileNodeDto> {
    let mut stages: std::collections::HashMap<_, _> = profile.exchange_profiles.iter().collect();
    let mut root = build_profile_tree(profile.root.as_ref()?, &mut stages);
    root.query_timing_ns = profile.query_timing.map(|t| QueryTimingDto {
        planning_ns: t.planning_ns,
        open_job_ns: t.open_job_ns,
        final_stage_ns: t.final_stage_ns,
        result_collect_ns: t.result_collect_ns,
        clear_job_ns: t.clear_job_ns,
        post_exec_ns: t.post_exec_ns,
    });
    for stage in &profile.stage_telemetry {
        let mut reports = stage
            .worker_samples
            .iter()
            .filter_map(|sample| sample.remote_memory);
        if let Some(first) = reports.next() {
            root.stage_memory.push(StageMemoryDto {
                stage_id: stage.stage_id,
                dispatched_bytes: first.dispatched_bytes,
                effective_bytes: std::iter::once(first)
                    .chain(reports)
                    .map(|m| m.effective_bytes)
                    .collect(),
            });
        }
    }
    root.stage_memory
        .sort_unstable_by_key(|entry| entry.stage_id);
    root.shuffle = profile.shuffle.as_ref().map(|edges| ShuffleProfileDto {
        critical_path: None,
        stages: Vec::new(),
        truncated: false,
        prior_attempt_missing: edges.prior_attempt_missing,
        omitted_edge_count: edges.omitted_edges.count(),
        omitted_edge_count_estimated: edges.omitted_edges.is_estimate(),
        omitted_counters: edges
            .omitted
            .iter()
            .map(|(m, n)| (m.label().to_owned(), *n))
            .collect(),
        edges: edges
            .edges
            .iter()
            .map(|(edge, counters)| ShuffleEdgeDto {
                exchange: edge.exchange.to_string(),
                sender: edge.sender,
                receiver: edge.receiver,
                counters: counters
                    .iter()
                    .map(|(metric, n)| (metric.label().to_owned(), *n))
                    .collect(),
            })
            .collect(),
        missing_workers: profile.missing_shuffle_workers.clone(),
    });
    if let Some(shuffle) = &mut root.shuffle {
        if let Some(tails) = &profile.task_tails {
            task_tails::collect(shuffle, tails, profile);
        }
        task_tails::limit_tree(&mut root);
    }
    Some(root)
}

pub fn profile_node_to_dto(node: &ExecutionProfileNode) -> ProfileNodeDto {
    build_profile_tree(node, &mut Default::default())
}

fn build_profile_tree(
    node: &ExecutionProfileNode,
    stages: &mut std::collections::HashMap<&u64, &ExecutionProfileNode>,
) -> ProfileNodeDto {
    let mut children: Vec<_> = node
        .children
        .iter()
        .map(|child| build_profile_tree(child, stages))
        .collect();
    if let goose_exec::ProfileOperatorKind::ExchangeSource { exchange_id } = node.kind
        && let Some(stage) = stages.remove(&exchange_id)
    {
        children.push(build_profile_tree(stage, stages));
    }
    ProfileNodeDto {
        query_timing_ns: None,
        stage_memory: Vec::new(),
        omitted_stage_memory_count: 0,
        shuffle: None,
        local_operator_ids: if node.metrics.incomplete_local_cost {
            Vec::new()
        } else {
            node.metrics
                .local_operator_ids
                .iter()
                .map(u64::to_string)
                .collect()
        },
        operator: goose_io::redact_uri_in_text(&node.operator),
        metrics: metrics_to_dto(&node.metrics),
        children,
    }
}

pub fn aggregate_bytes_scanned(profile: &ExecutionProfile) -> u64 {
    profile.aggregate_bytes_scanned()
}

pub fn rbo_trace_to_dtos(trace: &[RuleTraceEntry]) -> Vec<RboTraceDto> {
    trace
        .iter()
        .map(|e| RboTraceDto {
            iteration: e.iteration,
            rule_name: e.rule_name.to_string(),
            changed: e.changed,
            plan_tree: goose_io::redact_uri_in_text(&e.plan_tree),
        })
        .collect()
}

// JSON numbers cannot represent IEEE non-finite values. Preserve them distinctly from SQL NULL.
fn float_to_json(value: f64) -> Value {
    Number::from_f64(value)
        .map(Value::Number)
        .unwrap_or_else(|| {
            let text = if value.is_nan() {
                "NaN"
            } else if value.is_sign_negative() {
                "-Infinity"
            } else {
                "Infinity"
            };
            Value::String(text.to_string())
        })
}

pub fn scalar_to_json(val: &ScalarValue) -> Value {
    match val {
        ScalarValue::Null(_) => Value::Null,
        ScalarValue::Boolean(b) => Value::Bool(*b),
        ScalarValue::Int32(v) => Value::Number(Number::from(*v)),
        ScalarValue::Int8(v) => Value::Number(Number::from(*v)),
        ScalarValue::Int16(v) => Value::Number(Number::from(*v)),
        ScalarValue::UInt8(v) => Value::Number(Number::from(*v)),
        ScalarValue::UInt16(v) => Value::Number(Number::from(*v)),
        ScalarValue::UInt32(v) => Value::Number(Number::from(*v)),
        ScalarValue::UInt64(v) => Value::Number(Number::from(*v)),
        ScalarValue::Binary(_) => Value::String(val.to_string()),
        ScalarValue::Int64(v) => Value::Number(Number::from(*v)),
        ScalarValue::Float32(v) => float_to_json(f64::from(*v)),
        ScalarValue::Float64(v) => float_to_json(*v),
        ScalarValue::Decimal128(..) => Value::String(val.to_string()),
        ScalarValue::Utf8(s) => Value::String(s.clone()),
        ScalarValue::Variant(v) => {
            let json = v.to_json_string();
            serde_json::from_str(&json).unwrap_or(Value::String(json))
        }
        ScalarValue::Date32(days) => Value::String(format_date32(*days)),
        ScalarValue::TimestampMicros(us) => Value::String(goose_ir::format_timestamp_micros(*us)),
    }
}

pub fn batches_to_json_rows(
    schema: &Schema,
    batches: &[RowVector],
    max_rows: usize,
) -> (Vec<FieldDto>, Vec<Vec<Value>>, usize, bool) {
    let columns = schema_to_field_dtos(schema);
    let mut rows = Vec::new();
    let mut total_rows = 0usize;
    let mut truncated = false;

    for batch in batches {
        let compacted = batch.compact();
        total_rows += compacted.num_rows;
        for r in 0..compacted.num_rows {
            if rows.len() < max_rows {
                let row_vals = compacted
                    .get_row(r)
                    .iter()
                    .map(scalar_to_json)
                    .collect::<Vec<_>>();
                rows.push(row_vals);
            } else {
                truncated = true;
            }
        }
    }

    (columns, rows, total_rows, truncated)
}
