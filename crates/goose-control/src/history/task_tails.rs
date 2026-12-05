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

//! Byte budgets apply before the coordinator returns a profile to any client.
use std::collections::HashMap;
use std::io::Write;
use std::io::{self};

use goose_exec::metrics::tails::Attempt;
use goose_exec::metrics::tails::Distribution;
use goose_exec::metrics::tails::TaskStage;
use goose_exec::metrics::tails::TaskTails;
use serde::Serialize;
use serde_json::json;
use serde_json::Value;

use super::ProfileNodeDto;
use super::ShuffleProfileDto;

const STAGE_BYTES: usize = 16 * 1024;
// Reserve space for the remote capture envelope and its query identifier.
const QUERY_BYTES: usize = 1024 * 1024 - 512;

struct ByteCount(usize);
impl Write for ByteCount {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 += buf.len();
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn size(value: &impl Serialize) -> usize {
    let mut count = ByteCount(0);
    serde_json::to_writer(&mut count, value).expect("profile fields serialize to JSON");
    count.0
}

fn distribution(d: &Distribution) -> Value {
    json!({"n":d.n,"p50":d.quantile(50),"p90":d.quantile(90),"max":d.max,"mean":d.mean(),
           "approximate":d.approximate()})
}

fn attempt(a: &Attempt) -> Value {
    json!({"attempt":a.id.map(|id|id.to_string()),"shard":a.shard,"worker":a.worker,"replay":a.replay,
        "start_ns":a.start_ns,"end_ns":a.end_ns,"wall_ns":a.wall(),"input_rows":a.input_rows,"success":a.success,"phase_ns":a.parts,
        "driver_skew_ns":a.skew.map(|s|s.span_ns), "slowest_driver":a.skew.map(|s|s.last_driver)})
}

fn stage_row(id: u64, stage: &TaskStage, tails: &TaskTails) -> Value {
    let buckets = stage
        .exchange
        .and_then(|id| tails.buckets.get(&id))
        .map(|b| {
            json!({"rows":distribution(&b.rows),"bytes":distribution(&b.bytes),
               "row_max_mean":b.rows.max_mean(),"byte_max_mean":b.bytes.max_mean(),
               "largest_by_bytes":b.largest_bytes})
        });
    json!({"stage":id.to_string(),"exchange":stage.exchange.map(|e|e.to_string()),"wall_ns":distribution(&stage.elapsed),
           "max_p50":stage.max_p50(),"long_tail":stage.long_tail(),"evidence":stage.evidence(),
           "input_rows":distribution(&stage.inputs),"failures":stage.failures,"replays":stage.replays,
           "phase_ns":stage.parts.each_ref().map(distribution),"unobserved_fraction":stage.unobserved_fraction(),
           "slowest":stage.slowest.iter().map(attempt).collect::<Vec<_>>(),"buckets":buckets,"truncated":stage.detail_limited})
}

pub(super) fn collect(profile: &mut ShuffleProfileDto, tails: &TaskTails) {
    profile.truncated |= tails.truncated;
    let mut edge_bytes = HashMap::<&str, usize>::new();
    for edge in &profile.edges {
        *edge_bytes.entry(&edge.exchange).or_default() += size(edge) + 1;
    }
    for (&id, stage) in &tails.stages {
        let mut row = stage_row(id, stage, tails);
        let exchange = stage.exchange.map(|e| e.to_string());
        let peers = exchange
            .as_deref()
            .and_then(|e| edge_bytes.get(e))
            .copied()
            .unwrap_or(0);
        let budget = STAGE_BYTES.saturating_sub(peers + 4);
        if !stage.detail.is_empty() {
            row["details"] = Value::Array(stage.detail.iter().map(attempt).collect());
        }
        if size(&row) > budget {
            row["truncated"] = true.into();
            row.as_object_mut().unwrap().remove("details");
            if size(&row) > budget {
                row.as_object_mut().unwrap().remove("slowest");
                if size(&row) > budget {
                    row = json!({"stage":id.to_string(),"truncated":true});
                }
            }
        }
        profile.truncated |= row["truncated"] == true;
        profile.stages.push(row);
    }
}

/// Operator text can contain large literals. Bound the returned tree as well as
/// the exchange section, and keep the root so older readers can still open it.
pub(super) fn limit_tree(root: &mut ProfileNodeDto) {
    if size(root) <= QUERY_BYTES {
        return;
    }
    let Some(shuffle) = root.shuffle.as_mut() else {
        return;
    };
    shuffle.truncated = true;
    for stage in &mut shuffle.stages {
        if stage
            .as_object_mut()
            .is_some_and(|s| s.remove("details").is_some())
        {
            stage["truncated"] = true.into();
        }
    }
    if size(root) <= QUERY_BYTES {
        return;
    }
    root.children.clear();
    root.operator
        .truncate(root.operator.floor_char_boundary(256));
    root.local_operator_ids.clear();
    let shuffle = root.shuffle.as_mut().unwrap();
    // A failed-worker list is diagnostic. Preserve the fact that collection
    // was incomplete even if an unusually large roster cannot be named.
    if size(&shuffle.missing_workers) > STAGE_BYTES {
        shuffle.missing_workers = vec![format!(
            "{} workers (names omitted)",
            shuffle.missing_workers.len()
        )];
    }
    // Leave space for the independent stage-budget summary alongside the shuffle section.
    if size(&root.stage_memory) > STAGE_BYTES {
        root.omitted_stage_memory_count = root.stage_memory.len();
        root.stage_memory.clear();
    }
    let mut used = size(shuffle) + size(&root.stage_memory);
    while used > QUERY_BYTES - 4096 {
        let Some(last) = shuffle.stages.pop() else {
            break;
        };
        used = used.saturating_sub(size(&last));
    }
}

#[cfg(test)]
mod tests {
    use goose_exec::metrics::shuffle::ShuffleEdge;
    use goose_exec::metrics::shuffle::ShuffleMetric;
    use goose_exec::metrics::shuffle::ShuffleProfile;
    use goose_exec::ExecutionProfile;
    use goose_exec::ExecutionProfileNode;
    use goose_exec::ProfileOperatorKind;

    use super::*;
    #[test]
    fn combined_stage_and_capture_budgets_preserve_dense_shuffle_totals() {
        let mut edges = ShuffleProfile::default();
        let mut tails = TaskTails::default();
        let counts = ShuffleMetric::ALL
            .iter()
            .map(|m| (*m, u64::MAX))
            .collect::<std::collections::BTreeMap<_, _>>();
        for exchange in 1..=24 {
            let mut s = TaskStage {
                exchange: Some(exchange),
                ..Default::default()
            };
            let a = Attempt {
                id: Some(u64::MAX),
                shard: usize::MAX,
                worker: "w".repeat(128),
                start_ns: 10,
                end_ns: 16,
                parts: [2, 1, 1, 1, 1, 0],
                skew: None,
                success: true,
                input_rows: Some(u64::MAX),
                replay: false,
            };
            s.slowest = vec![a.clone(); 5];
            s.detail = vec![a; 24];
            tails.stages.insert(exchange, s);
            for peer in 0..8 {
                edges.edges.insert(
                    ShuffleEdge {
                        exchange,
                        sender: Some(peer),
                        receiver: Some(u32::MAX),
                    },
                    counts.clone(),
                );
            }
        }
        let profile = ExecutionProfile {
            root: Some(ExecutionProfileNode {
                kind: ProfileOperatorKind::Other,
                rf_meta: Default::default(),
                metrics: Default::default(),
                children: Vec::new(),
                operator: "漢".repeat(400_000),
            }),
            task_tails: Some(tails),
            shuffle: Some(edges),
            ..Default::default()
        };
        let root = crate::execution_profile_to_dto(&profile).unwrap();
        assert!(size(&root) <= QUERY_BYTES);
        let shuffle = root.shuffle.unwrap();
        assert!(shuffle.truncated);
        for stage in &shuffle.stages {
            let id = stage["stage"].as_str().unwrap();
            let peers = shuffle
                .edges
                .iter()
                .filter(|e| e.exchange == id)
                .map(|e| size(e) + 1)
                .sum::<usize>();
            assert!(size(stage) + peers + 4 <= STAGE_BYTES);
        }
        assert_eq!(shuffle.edges.len(), 192);
        assert!(shuffle
            .edges
            .iter()
            .all(|e| e.counters.len() == counts.len()));
    }
}
