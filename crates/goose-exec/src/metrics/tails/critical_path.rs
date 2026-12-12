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

//! Replay one observed dispatch DAG. Keep offsets inside a stage and the gap
//! after its last prerequisite. Only the intervention under study changes.
use std::collections::BTreeMap;

use super::Attempt;
use super::TaskTails;
use super::MAX_STAGES;

const PHASES: [&str; 6] = [
    "upstream_wait",
    "credit_wait",
    "spill_io",
    "driver_tail",
    "scan_io",
    "pool_queue_wait",
];

/// A maximum over *all* replies, independent of the bounded slowest-attempt sample.
#[derive(Clone, Debug, Default)]
pub struct StageWindow {
    first: Option<u64>,
    last_start: u64,
    end: u64,
    without_phase: [u64; PHASES.len()],
}

impl StageWindow {
    pub(super) fn record(&mut self, a: &Attempt) {
        self.first = Some(self.first.map_or(a.start_ns, |n| n.min(a.start_ns)));
        self.last_start = self.last_start.max(a.start_ns);
        self.end = self.end.max(a.end_ns);
        let waits = [
            a.parts[1],
            a.parts[2],
            a.parts[3],
            a.parts[5],
            a.rest_breakdown.scan_io_ns,
            a.rest_breakdown.pool_queue_wait_ns,
        ];
        for (end, wait) in self.without_phase.iter_mut().zip(waits) {
            *end = (*end).max(a.end_ns - wait);
        }
    }
}

/// Stages in a reserved streaming pair share a single interval. A consumer
/// can start first and the producer can be the last to finish.
#[derive(Debug, Default)]
pub struct DispatchGroup {
    pub stages: Vec<u64>,
    pub predecessors: Vec<u64>,
    pub start_ns: u64,
    pub end_ns: u64,
    pub gap_ns: u64,
    pub half_span_savings_ns: u64,
    phase_ends: [u64; PHASES.len()],
    balanced_end: u64,
    parents: Vec<usize>,
}

#[derive(Debug)]
pub struct CriticalPath {
    pub span_ns: u64,
    /// Consumer stage IDs in dependency order. Ties select one observed path.
    pub path: Vec<u64>,
    pub groups: BTreeMap<u64, DispatchGroup>,
    pub savings_ns: BTreeMap<&'static str, u64>,
}

impl TaskTails {
    /// The root is launched after the scheduler drains every outstanding
    /// exchange. Its live producer, if any, runs inside that final group.
    fn dispatch_groups(&self) -> Result<(u64, BTreeMap<u64, DispatchGroup>), &'static str> {
        if self.truncated || self.stages.len() > MAX_STAGES {
            return Err("Stage capture incomplete");
        }
        for (producer, consumer) in &self.pipelines {
            if !self.stages.contains_key(producer)
                || !self.stages.contains_key(consumer)
                || self.pipelines.contains_key(consumer)
            {
                return Err("Incomplete or nested streaming pair");
            }
        }
        let mut groups = BTreeMap::new();
        let mut owners = BTreeMap::new();
        let mut root = None;
        for (&id, stage) in &self.stages {
            if stage.failures != 0 || stage.replays != 0 {
                return Err("Failed or replayed fragments");
            }
            let key = self.pipelines.get(&id).copied().unwrap_or(id);
            let w = &stage.window;
            let start = w
                .first
                .filter(|_| stage.elapsed.n > 0)
                .ok_or("Missing fragment timing")?;
            let g = groups.entry(key).or_insert_with(|| DispatchGroup {
                start_ns: start,
                ..Default::default()
            });
            g.stages.push(id);
            g.start_ns = g.start_ns.min(start);
            g.end_ns = g.end_ns.max(w.end);
            for (end, stage_end) in g.phase_ends.iter_mut().zip(w.without_phase) {
                *end = (*end).max(stage_end);
            }
            // Equalize durations within each stage, keeping dispatch skew.
            // A late start can make equal durations slower, so retain the
            // observed schedule whenever equalization would hurt.
            let mean = stage.elapsed.sum.div_ceil(u128::from(stage.elapsed.n)) as u64;
            g.balanced_end = g
                .balanced_end
                .max(w.last_start.saturating_add(mean).min(w.end));
            match stage.exchange {
                Some(e) if owners.insert(e, key).is_none() => {}
                None if stage.is_root && root.replace(key).is_none() => {}
                _ => return Err("Ambiguous stage identity"),
            }
        }
        let root = root.ok_or("Missing root stage")?;
        if owners.len() != self.dependencies.len() {
            return Err("Incomplete exchange dependencies");
        }
        for (&exchange, inputs) in &self.dependencies {
            let key = *owners.get(&exchange).ok_or("Missing exchange stage")?;
            let g = groups.get_mut(&key).unwrap();
            for input in inputs {
                if *input == exchange {
                    return Err("Cyclic exchange dependencies");
                }
                let parent = *owners.get(input).ok_or("Missing predecessor stage")?;
                if parent != key {
                    g.predecessors.push(parent);
                }
            }
        }
        let all = groups.keys().copied().filter(|&id| id != root).collect();
        groups.get_mut(&root).unwrap().predecessors = all;
        Ok((root, groups))
    }

    /// Replay a complete schedule from the first dispatch to the final reply.
    pub fn critical_path(&self) -> Result<CriticalPath, &'static str> {
        let (root, mut groups) = self.dispatch_groups()?;
        let origin = groups.values().map(|g| g.start_ns).min().unwrap();
        let span_ns = groups[&root].end_ns - origin;
        let mut order = Vec::with_capacity(groups.len());
        let mut indices = BTreeMap::new();
        let mut chain = BTreeMap::new();
        while order.len() < groups.len() {
            let (&id, group) = groups
                .iter()
                .find(|(id, g)| {
                    !indices.contains_key(*id)
                        && g.predecessors.iter().all(|p| indices.contains_key(p))
                })
                .ok_or("Cyclic exchange dependencies")?;
            let parent = group
                .predecessors
                .iter()
                .copied()
                .max_by_key(|p| groups[p].end_ns);
            let ready = parent.map_or(origin, |p| groups[&p].end_ns);
            let group = groups.get_mut(&id).unwrap();
            group.gap_ns = group
                .start_ns
                .checked_sub(ready)
                .ok_or("Overlapping barrier stages")?;
            group.predecessors.sort_unstable();
            group.predecessors.dedup();
            group.parents = group.predecessors.iter().map(|p| indices[p]).collect();
            chain.insert(id, parent);
            indices.insert(id, order.len());
            order.push(id);
        }
        let mut path = Vec::new();
        let mut next = Some(root);
        while let Some(id) = next {
            path.push(id);
            next = chain[&id];
        }
        path.reverse();

        // Recompute the maximum at every fan-in. An unaffected sibling can
        // take over the critical path even if it was never the slowest.
        let replay = |without_gaps: bool, finish: &dyn Fn(u64, &DispatchGroup) -> u64| {
            let mut ends = [0u64; MAX_STAGES];
            for (i, &id) in order.iter().enumerate() {
                let g = &groups[&id];
                let ready = g.parents.iter().map(|&p| ends[p]).max().unwrap_or(0);
                let gap = if without_gaps { 0 } else { g.gap_ns };
                ends[i] = ready + gap + (finish(id, g) - g.start_ns);
            }
            span_ns - ends[indices[&root]]
        };
        debug_assert_eq!(replay(false, &|_, g| g.end_ns), 0);
        let mut savings_ns = BTreeMap::new();
        for (i, name) in PHASES.iter().enumerate() {
            savings_ns.insert(*name, replay(false, &|_, g| g.phase_ends[i]));
        }
        savings_ns.insert("balanced_fragments", replay(false, &|_, g| g.balanced_end));
        savings_ns.insert("dispatch_gaps", replay(true, &|_, g| g.end_ns));
        let halves: Vec<_> = path
            .iter()
            .map(|&target| {
                replay(false, &|id, g| {
                    if target == id {
                        g.end_ns - (g.end_ns - g.start_ns) / 2
                    } else {
                        g.end_ns
                    }
                })
            })
            .collect();
        for (&id, gain) in path.iter().zip(halves) {
            groups.get_mut(&id).unwrap().half_span_savings_ns = gain;
        }
        Ok(CriticalPath {
            span_ns,
            path,
            groups,
            savings_ns,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attempt(t: &mut TaskTails, id: u64, start: u64, end: u64, spill: u64) {
        let stage = t.stages.entry(id).or_default();
        stage.is_root = id == 0;
        stage.exchange = (id != 0).then_some(id);
        stage.record(
            Attempt {
                id: None,
                replay: false,
                shard: 0,
                worker: String::new(),
                start_ns: start,
                end_ns: end,
                input_rows: None,
                success: true,
                parts: [end - start - spill, 0, 0, spill, 0, 0],
                rest_breakdown: Default::default(),
                first_frame_ns: None,
                skew: None,
            },
            false,
        );
    }

    #[test]
    fn fork_join_reselects_the_latest_parent_and_preserves_dispatch_gaps() {
        let mut t = TaskTails {
            dependencies: BTreeMap::from([
                (1, vec![]),
                (2, vec![1]),
                (3, vec![1]),
                (4, vec![2, 3]),
            ]),
            ..Default::default()
        };
        attempt(&mut t, 1, 10, 20, 0);
        attempt(&mut t, 2, 20, 120, 80);
        attempt(&mut t, 3, 25, 116, 0);
        attempt(&mut t, 4, 130, 160, 5);
        attempt(&mut t, 0, 162, 170, 0);
        let p = t.critical_path().unwrap();
        assert_eq!(p.path, [1, 2, 4, 0]);
        assert_eq!(p.span_ns, 160);
        assert_eq!(p.groups[&2].half_span_savings_ns, 4);
        assert_eq!(p.groups[&3].half_span_savings_ns, 0);
        assert_eq!(p.savings_ns["spill_io"], 9);
        assert_eq!(p.savings_ns["dispatch_gaps"], 12);
        assert_eq!(p.savings_ns["balanced_fragments"], 0);
    }

    #[test]
    fn latest_finish_can_be_outside_the_slowest_sample() {
        let mut t = TaskTails::default();
        for _ in 0..63 {
            attempt(&mut t, 0, 0, 100, 99);
        }
        attempt(&mut t, 0, 51, 101, 7);
        let p = t.critical_path().unwrap();
        assert_eq!(p.span_ns, 101);
        assert_eq!(p.savings_ns["spill_io"], 7);
        assert_eq!(p.savings_ns["balanced_fragments"], 0);
        assert_eq!(t.stages[&0].slowest.len(), 5);
    }

    #[test]
    fn live_pair_counts_overlap_once_and_keeps_both_sets_of_replies() {
        let mut t = TaskTails::default();
        t.dependencies.insert(1, vec![]);
        t.dependencies.insert(2, vec![1]);
        t.pipelines.insert(2, 0);
        attempt(&mut t, 1, 10, 30, 0);
        attempt(&mut t, 2, 40, 140, 60);
        attempt(&mut t, 2, 40, 60, 0);
        attempt(&mut t, 0, 36, 118, 0);
        let p = t.critical_path().unwrap();
        assert_eq!(p.path, [1, 0]);
        assert_eq!(p.groups[&0].stages, [0, 2]);
        assert_eq!(p.groups[&0].gap_ns, 6);
        assert_eq!(p.span_ns, 130);
        assert_eq!(p.savings_ns["spill_io"], 22);
        assert_eq!(p.savings_ns["balanced_fragments"], 22);
        assert!(p.savings_ns.values().all(|&n| n <= p.span_ns));
    }

    #[test]
    fn missing_streaming_partners_and_self_dependencies_are_unavailable() {
        let mut t = TaskTails::default();
        attempt(&mut t, 0, 10, 20, 0);
        t.pipelines.insert(1, 0);
        assert!(t.critical_path().is_err());
        attempt(&mut t, 1, 0, 15, 0);
        t.dependencies.insert(1, vec![1]);
        assert!(t.critical_path().is_err());
        t.dependencies.insert(1, vec![]);
        assert!(t.critical_path().is_ok());
        t.pipelines.insert(1, 2);
        assert!(t.critical_path().is_err());
    }

    #[test]
    fn suppress_incomplete_ambiguous_and_retried_schedules() {
        let mut t = TaskTails::default();
        attempt(&mut t, 1, 0, 20, 0);
        attempt(&mut t, 0, 15, 25, 0);
        assert!(t.critical_path().is_err());
        t.dependencies.insert(1, vec![]);
        assert!(t.critical_path().is_err());
        t.pipelines.insert(1, 0);
        assert!(t.critical_path().is_ok());
        t.truncated = true;
        assert!(t.critical_path().is_err());
        t.truncated = false;
        t.stages.get_mut(&1).unwrap().replays = 1;
        assert!(t.critical_path().is_err());
    }
}
