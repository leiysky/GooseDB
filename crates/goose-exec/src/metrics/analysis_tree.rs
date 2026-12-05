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

//! Terminal layout for an observed plan and its optimizer estimates.
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Write;

use goose_ir::stats::Estimate;
use goose_ir::timeline::OperatorCost;

use super::cardinality::q_error;
use super::ExecutionProfile;
use super::ExecutionProfileNode;
use super::MetricsSnapshot;
use super::ProfileOperatorKind;

pub(super) type Estimates<'a> =
    HashMap<*const ExecutionProfileNode, (Option<Estimate<f64>>, Option<&'a str>)>;

fn count(n: u64) -> String {
    let digits = n.to_string();
    let mut result = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.char_indices() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            result.push(',');
        }
        result.push(c);
    }
    result
}

fn short(n: f64) -> String {
    for (unit, suffix) in [(1e12, "T"), (1e9, "B"), (1e6, "M"), (1e3, "K")] {
        if n >= unit {
            return format!("{:.2}{suffix}", n / unit);
        }
    }
    format!("{n:.2}")
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_owned()
}

fn bytes(n: u64) -> String {
    if n < 1024 {
        format!("{n} B")
    } else if n < 1024 * 1024 {
        format!("{:.1} KiB", n as f64 / 1024.)
    } else {
        format!("{:.1} MiB", n as f64 / (1024. * 1024.))
    }
}

fn local_cost(
    metrics: &MetricsSnapshot,
    lookup: impl Fn(u64) -> Option<OperatorCost>,
) -> Option<OperatorCost> {
    if metrics.incomplete_local_cost || metrics.local_operator_ids.is_empty() {
        return None;
    }
    let mut sum = OperatorCost {
        self_cpu_ns: Some(0),
        ..Default::default()
    };
    for &id in &metrics.local_operator_ids {
        let cost = lookup(id)?;
        sum.self_cpu_ns = sum
            .self_cpu_ns
            .zip(cost.self_cpu_ns)
            .and_then(|(a, b)| a.checked_add(b));
        for (reason, wait) in cost.waits_ns {
            let ns = sum.waits_ns.entry(reason).or_default();
            *ns = ns.checked_add(wait)?;
        }
    }
    Some(sum)
}

pub(super) fn render(
    profile: &ExecutionProfile,
    estimates: &Estimates<'_>,
    verbose: bool,
    scans: &mut HashMap<String, Option<usize>>,
) -> String {
    let mut out = format!(
        "Execution Profile   elapsed {:.3} ms   peak reserved {}   spilled {}\n",
        profile.total_wall_ns as f64 / 1e6,
        bytes(profile.peak_memory_bytes),
        bytes(profile.aggregate_spilled_bytes())
    );
    out.push_str(
        "Timing is summed per operator across threads. A dash marks an unmeasured field.\n",
    );
    if let Some(root) = &profile.root {
        let mut tree = Tree {
            profile,
            estimates,
            verbose,
            next_id: 1,
            scans,
            stages: HashSet::new(),
            out: &mut out,
        };
        tree.node(root, "", "", "");
    }
    profile.format_sink(&mut out);
    out
}

struct Tree<'a, 'b> {
    profile: &'a ExecutionProfile,
    estimates: &'a Estimates<'a>,
    verbose: bool,
    next_id: usize,
    scans: &'b mut HashMap<String, Option<usize>>,
    stages: HashSet<u64>,
    out: &'b mut String,
}

impl Tree<'_, '_> {
    fn estimate(&mut self, prefix: &str, estimate: Option<Estimate<f64>>, actual: u64) {
        let Some(e) = estimate.filter(|e| e.point().is_some() || e.certificate().is_some()) else {
            writeln!(self.out, "{prefix}    estimate unavailable").unwrap();
            return;
        };
        if let Some(point) = e.point() {
            let error = q_error(point, actual as f64);
            if self.verbose {
                writeln!(
                    self.out,
                    "{prefix}    estimated={point} actual={actual} q_error={error}"
                )
                .unwrap();
                writeln!(self.out, "{prefix}    source={}", e.source()).unwrap();
            } else {
                let basis = match e {
                    Estimate::Exact { .. } => "exact",
                    Estimate::Sketch { .. } => "sketch",
                    _ if e.source().uses_default() => "model with defaults",
                    _ => "model",
                };
                writeln!(
                    self.out,
                    "{prefix}    estimated={} actual={} q_error={} ({basis})",
                    short(point),
                    count(actual),
                    short(error)
                )
                .unwrap();
            }
        } else {
            writeln!(self.out, "{prefix}    actual={actual}").unwrap();
        }
        if let Some((limit, source)) = e.certificate() {
            let within = u128::from(actual) <= limit as u128;
            if self.verbose {
                writeln!(
                    self.out,
                    "{prefix}    bound={limit} within_bound={within} bound_source={source}"
                )
                .unwrap();
            } else {
                writeln!(
                    self.out,
                    "{prefix}    upper bound {} ({})",
                    short(limit),
                    if within { "satisfied" } else { "violated" }
                )
                .unwrap();
            }
        }
    }

    #[stacksafe::stacksafe]
    fn node(
        &mut self,
        node: &ExecutionProfileNode,
        prefix: &str,
        branch: &str,
        continuation: &str,
    ) {
        let m = &node.metrics;
        let id = self.next_id;
        self.next_id += 1;
        if let (true, ProfileOperatorKind::Scan { table_name }) = (self.verbose, &node.kind) {
            self.scans
                .entry(table_name.clone())
                .and_modify(|id| *id = None)
                .or_insert(Some(id));
        }
        let (estimate, detail) = self
            .estimates
            .get(&std::ptr::from_ref(node))
            .copied()
            .unwrap_or_default();
        let heading = format!("{prefix}{branch}[{id}] {}", node.operator);
        let prefix = format!("{prefix}{continuation}");
        match detail {
            Some(pred) if heading.chars().count() + pred.chars().count() + 3 <= 120 => {
                writeln!(self.out, "{heading} · {pred}").unwrap();
            }
            Some(pred) => writeln!(self.out, "{heading}\n{prefix}    {pred}").unwrap(),
            None => writeln!(self.out, "{heading}").unwrap(),
        }
        writeln!(
            self.out,
            "{prefix}    rows in {}   out {}   operator wall {:.3} ms",
            count(m.rows_in),
            count(m.rows_out),
            m.wall_time_ns as f64 / 1e6
        )
        .unwrap();
        if let Some(cost) = local_cost(m, goose_ir::timeline::operator_cost) {
            let rows = if node.children.is_empty() {
                m.rows_out
            } else {
                m.rows_in
            };
            let cpu = cost
                .self_cpu_ns
                .map_or_else(|| "—".into(), |ns| format!("{:.3} ms", ns as f64 / 1e6));
            let per_row = cost.self_cpu_ns.filter(|_| rows > 0).map_or_else(
                || "—".into(),
                |ns| format!("{:.2} ns", ns as f64 / rows as f64),
            );
            write!(self.out, "{prefix}    self CPU {cpu}   CPU/row {per_row}").unwrap();
            if cost.waits_ns.is_empty() {
                self.out.push_str("   wait 0 ms\n");
            } else {
                self.out.push('\n');
                for (reason, ns) in cost.waits_ns {
                    writeln!(
                        self.out,
                        "{prefix}    wait {reason} {:.3} ms",
                        ns as f64 / 1e6
                    )
                    .unwrap();
                }
            }
        } else {
            writeln!(self.out, "{prefix}    self CPU —   CPU/row —   wait —").unwrap();
        }
        if m.bytes_scanned != 0
            || m.morsels_processed != 0
            || m.spill_files != 0
            || m.spilled_bytes != 0
        {
            writeln!(
                self.out,
                "{prefix}    planned_bytes {}   morsels {}   spilled={} files={}",
                bytes(m.bytes_scanned),
                count(m.morsels_processed),
                bytes(m.spilled_bytes),
                count(m.spill_files)
            )
            .unwrap();
        }
        if self.verbose {
            writeln!(
                self.out,
                "{prefix}    batches in {}   out {}   pruned files {}   row groups {}",
                count(m.batches_in),
                count(m.batches_out),
                count(m.pruned_files),
                count(m.pruned_row_groups)
            )
            .unwrap();
        }
        if m.scan_timing.recorded() {
            let summary = m.scan_timing.summary();
            for line in summary.split(", ").collect::<Vec<_>>().chunks(2) {
                writeln!(self.out, "{prefix}    {}", line.join("   ")).unwrap();
            }
        }
        self.estimate(&prefix, estimate, m.rows_out);
        let stage = match node.kind {
            ProfileOperatorKind::ExchangeSource { exchange_id }
                if self.stages.insert(exchange_id) =>
            {
                self.profile.exchange_profiles.get(&exchange_id)
            }
            _ => None,
        };
        let n = node.children.len() + usize::from(stage.is_some());
        for (i, child) in node.children.iter().chain(stage).enumerate() {
            let (branch, continuation) = if i + 1 == n {
                ("└── ", "    ")
            } else {
                ("├── ", "│   ")
            };
            self.node(child, &prefix, branch, continuation);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_only_observed_instances_and_preserves_missing_cpu() {
        let local = |id| MetricsSnapshot {
            local_operator_ids: vec![id],
            rows_out: 1,
            ..Default::default()
        };
        let mut merged = local(10);
        merged.merge_from(&local(20));
        merged.merge_from(&local(10));
        let lookup = |id| {
            Some(OperatorCost {
                self_cpu_ns: Some(id),
                waits_ns: [("exchange", id)].into(),
            })
        };
        let sum = local_cost(&merged, lookup).unwrap();
        assert_eq!(sum.self_cpu_ns, Some(30));
        assert_eq!(sum.waits_ns["exchange"], 30);
        assert!(local_cost(&merged, |id| (id == 10).then(OperatorCost::default)).is_none());
        assert!(local_cost(&merged, |_| Some(OperatorCost::default()))
            .unwrap()
            .self_cpu_ns
            .is_none());
        merged.merge_from(&MetricsSnapshot {
            rows_in: 1,
            ..Default::default()
        });
        assert!(local_cost(&merged, lookup).is_none());
    }
}
