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

//! Build an aligned memory timeline report and peak-operator attribution from `memory.json`.

use std::io;
use std::path::Path;

use serde::Serialize;

use super::timeline;
use super::timeline::ActiveOperator;
use crate::profile::memory::HeapDumpInfo;
use crate::profile::memory::MemoryCapture;
use crate::profile::memory::MemorySample;

/// Threshold above which `VmHWM` vs sampled peak RSS warns that a short peak may have fallen
/// between periodic samples.
const VM_HWM_WARNING_RATIO: f64 = 1.05;

#[derive(Debug, Serialize)]
pub(super) struct MemoryReport {
    pub(super) interval_ms: u64,
    pub(super) extent_us: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) vm_hwm_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) sampled_peak_rss_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) vm_hwm_gap_pct: Option<f64>,
    pub(super) between_samples_warning: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) heap_dump: Option<HeapDumpInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) peak_rss: Option<MemoryPeak>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) peak_allocated: Option<MemoryPeak>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) peak_resident: Option<MemoryPeak>,
    pub(super) samples: Vec<MemoryPoint>,
}

#[derive(Debug, Serialize)]
pub(super) struct MemoryPeak {
    pub(super) t_us: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) rss_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) allocated_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) active_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) resident_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) retained_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) mapped_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) breakdown: Option<RssBreakdown>,
    pub(super) active_operators: Vec<ActiveOperator>,
}

/// Four-way decomposition of OS RSS at a sample point when both OS RSS and jemalloc stats exist:
/// - `allocated_bytes`: live allocations tracked by jemalloc (`stats.allocated`)
/// - `slab_overhead_bytes`: jemalloc size-class / page internal fragmentation (`active -
///   allocated`)
/// - `dirty_pages_bytes`: jemalloc dirty/muzzy pages not yet purged back to the OS (`resident -
///   active`)
/// - `non_jemalloc_rss_bytes`: OS RSS outside jemalloc (`rss - resident`), including executable
///   text/data, thread stacks, glibc/libc allocations, mmap'd file pages, and foreign Arrow buffers
/// - `retained_bytes`: virtual extents retained by jemalloc (`stats.retained`, not necessarily RSS)
#[derive(Debug, Serialize)]
pub(super) struct RssBreakdown {
    pub(super) allocated_bytes: u64,
    pub(super) slab_overhead_bytes: u64,
    pub(super) dirty_pages_bytes: u64,
    pub(super) non_jemalloc_rss_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) retained_bytes: Option<u64>,
}

#[derive(Debug, Serialize)]
pub(super) struct MemoryPoint {
    pub(super) t_us: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) rss_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) allocated_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) active_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) resident_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) retained_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) mapped_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) top_ops: Vec<String>,
}

fn breakdown_for(sample: &MemorySample) -> Option<RssBreakdown> {
    let rss = sample.rss_bytes?;
    let allocated = sample.allocated_bytes?;
    let active = sample.active_bytes?;
    let resident = sample.resident_bytes?;
    Some(RssBreakdown {
        allocated_bytes: allocated,
        slab_overhead_bytes: active.saturating_sub(allocated),
        dirty_pages_bytes: resident.saturating_sub(active),
        non_jemalloc_rss_bytes: rss.saturating_sub(resident),
        retained_bytes: sample.retained_bytes,
    })
}

fn format_op_brief(op: &ActiveOperator) -> String {
    match &op.phase {
        Some(phase) => format!("{} / {} ({}t)", op.operator, phase, op.threads),
        None if op.state == "compute" => format!("{} ({}t)", op.operator, op.threads),
        None => format!("{} [{}] ({}t)", op.operator, op.state, op.threads),
    }
}

fn build_peak(sample: &MemorySample, active_operators: Vec<ActiveOperator>) -> MemoryPeak {
    MemoryPeak {
        t_us: sample.t_ns as f64 / 1000.0,
        rss_bytes: sample.rss_bytes,
        allocated_bytes: sample.allocated_bytes,
        active_bytes: sample.active_bytes,
        resident_bytes: sample.resident_bytes,
        retained_bytes: sample.retained_bytes,
        mapped_bytes: sample.mapped_bytes,
        breakdown: breakdown_for(sample),
        active_operators,
    }
}

/// Returns the earliest sample index achieving the maximum value (first-peak tie-breaking), so a
/// post-peak plateau (e.g. jemalloc dirty pages staying flat after operators finish) attributes to
/// the moment memory actually reached its peak.
fn first_max_index(
    samples: &[MemorySample],
    get: impl Fn(&MemorySample) -> Option<u64>,
) -> Option<usize> {
    let mut best: Option<(usize, u64)> = None;
    for (i, s) in samples.iter().enumerate() {
        if let Some(v) = get(s) {
            if best.is_none_or(|(_, max_v)| v > max_v) {
                best = Some((i, v));
            }
        }
    }
    best.map(|(i, _)| i)
}

pub(super) fn build_report(
    capture: MemoryCapture,
    expected_pid: u64,
    timeline_extent_us: f64,
    trace_path: &Path,
) -> io::Result<MemoryReport> {
    if capture.pid != expected_pid {
        return Err(io::Error::other(
            "memory.json belongs to a different process",
        ));
    }
    let mut samples = capture.samples;
    samples.sort_by_key(|s| s.t_ns);
    let timestamps_us: Vec<f64> = samples.iter().map(|s| s.t_ns as f64 / 1000.0).collect();
    let active_by_sample = if trace_path.is_file() && !timestamps_us.is_empty() {
        timeline::sample_active_operators(trace_path, expected_pid, &timestamps_us)?
    } else {
        vec![Vec::new(); timestamps_us.len()]
    };

    let peak_rss_idx = first_max_index(&samples, |s| s.rss_bytes);
    let peak_allocated_idx = first_max_index(&samples, |s| s.allocated_bytes);
    let peak_resident_idx = first_max_index(&samples, |s| s.resident_bytes);

    let sampled_peak_rss_bytes = peak_rss_idx.and_then(|i| samples[i].rss_bytes);
    let (vm_hwm_gap_pct, between_samples_warning) =
        match (capture.vm_hwm_bytes, sampled_peak_rss_bytes) {
            (Some(hwm), Some(sampled)) if sampled > 0 => {
                if hwm > sampled {
                    let gap_pct = (hwm - sampled) as f64 * 100.0 / sampled as f64;
                    let warn = (hwm as f64) > (sampled as f64) * VM_HWM_WARNING_RATIO;
                    (Some(gap_pct), warn)
                } else {
                    (Some(0.0), false)
                }
            }
            _ => (None, false),
        };

    let peak_rss = peak_rss_idx.map(|i| build_peak(&samples[i], active_by_sample[i].clone()));
    let peak_allocated =
        peak_allocated_idx.map(|i| build_peak(&samples[i], active_by_sample[i].clone()));
    let peak_resident =
        peak_resident_idx.map(|i| build_peak(&samples[i], active_by_sample[i].clone()));

    let max_sample_us = timestamps_us.last().copied().unwrap_or(0.0);
    let extent_us = timeline_extent_us.max(max_sample_us);

    let points = samples
        .into_iter()
        .zip(active_by_sample)
        .map(|(s, ops)| {
            let top_ops = ops.iter().take(3).map(format_op_brief).collect();
            MemoryPoint {
                t_us: s.t_ns as f64 / 1000.0,
                rss_bytes: s.rss_bytes,
                allocated_bytes: s.allocated_bytes,
                active_bytes: s.active_bytes,
                resident_bytes: s.resident_bytes,
                retained_bytes: s.retained_bytes,
                mapped_bytes: s.mapped_bytes,
                top_ops,
            }
        })
        .collect();

    Ok(MemoryReport {
        interval_ms: capture.interval_ms,
        extent_us,
        vm_hwm_bytes: capture.vm_hwm_bytes,
        sampled_peak_rss_bytes,
        vm_hwm_gap_pct,
        between_samples_warning,
        heap_dump: capture.heap_dump,
        peak_rss,
        peak_allocated,
        peak_resident,
        samples: points,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn computes_peak_breakdown_warning_and_active_operators() {
        let dir = tempfile::tempdir().unwrap();
        let trace_path = dir.path().join("trace.json");
        std::fs::write(
            &trace_path,
            r#"{
                "traceEvents": [
                    {"ph":"X","name":"HashAgg","cat":"compute","pid":42,"tid":1,"ts":10000.0,"dur":20000.0,"args":{"operator_id":7,"phase":"radix_finalize"}},
                    {"ph":"X","name":"HashAgg","cat":"compute","pid":42,"tid":2,"ts":12000.0,"dur":18000.0,"args":{"operator_id":7,"phase":"radix_finalize"}},
                    {"ph":"X","name":"Scan","cat":"compute","pid":42,"tid":3,"ts":0.0,"dur":5000.0,"args":{"operator_id":1}}
                ],
                "dropped": 0
            }"#,
        )
        .unwrap();

        let mib = 1024 * 1024;
        let capture = MemoryCapture {
            pid: 42,
            interval_ms: 15,
            vm_hwm_bytes: Some(1_100 * mib), // > 5% above 1000 MiB sampled peak
            heap_dump: None,
            samples: vec![
                MemorySample {
                    t_ns: 2_000_000,
                    rss_bytes: Some(200 * mib),
                    allocated_bytes: Some(120 * mib),
                    active_bytes: Some(130 * mib),
                    resident_bytes: Some(150 * mib),
                    retained_bytes: Some(300 * mib),
                    mapped_bytes: Some(160 * mib),
                },
                MemorySample {
                    t_ns: 15_000_000,
                    rss_bytes: Some(1_000 * mib),
                    allocated_bytes: Some(600 * mib),
                    active_bytes: Some(650 * mib),
                    resident_bytes: Some(820 * mib),
                    retained_bytes: Some(1_200 * mib),
                    mapped_bytes: Some(900 * mib),
                },
            ],
        };

        let report = build_report(capture, 42, 30_000.0, &trace_path).unwrap();
        assert!(report.between_samples_warning);
        assert!((report.vm_hwm_gap_pct.unwrap() - 10.0).abs() < 1e-6);
        let peak = report.peak_rss.as_ref().unwrap();
        assert_eq!(peak.t_us, 15_000.0);
        let bd = peak.breakdown.as_ref().unwrap();
        assert_eq!(bd.allocated_bytes, 600 * mib);
        assert_eq!(bd.slab_overhead_bytes, 50 * mib);
        assert_eq!(bd.dirty_pages_bytes, 170 * mib);
        assert_eq!(bd.non_jemalloc_rss_bytes, 180 * mib);
        assert_eq!(peak.active_operators.len(), 1);
        assert_eq!(peak.active_operators[0].operator, "HashAgg");
        assert_eq!(
            peak.active_operators[0].phase.as_deref(),
            Some("radix_finalize")
        );
        assert_eq!(peak.active_operators[0].threads, 2);

        // Wrong PID is rejected.
        let wrong = MemoryCapture {
            pid: 99,
            interval_ms: 15,
            vm_hwm_bytes: None,
            heap_dump: None,
            samples: vec![],
        };
        assert!(build_report(wrong, 42, 30_000.0, &trace_path).is_err());
    }
}
