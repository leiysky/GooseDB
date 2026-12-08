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

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::TableScanSpec;

use super::join_filter;
use super::TcpExecEnv;
use crate::planner::properties::probe_columns;
use crate::planner::PhysicalPlan as P;

/// Compile-time identity of a scan occurrence. The compiler cuts each boxed
/// fragment in place before moving it into a stage. It converts these temporary
/// identities to local scan ordinals; neither plans nor wire messages retain them.
pub(super) fn scan_id(spec: &TableScanSpec) -> usize {
    std::ptr::from_ref(spec) as usize
}

pub(super) struct JoinEdge {
    pub from_left: bool,
    pub key: Option<u32>,
    pub targets: Vec<(usize, usize)>,
    pub partition: Option<Partitioning>,
    pub promote: bool,
    pub keep_peer: bool,
    pub observed_limit: Option<f64>,
    pub fallback: Option<RightBuild>,
}

/// The conventional right-build route remains available if a conditional
/// left publication is declined on the actual predecessor cardinality.
pub(super) struct RightBuild {
    pub promote: bool,
    slots: Option<(usize, usize)>,
    unfiltered_rows: Option<f64>,
}

impl RightBuild {
    pub(super) fn route(&self, probe: &mut P, env: &TcpExecEnv<'_>) -> JoinEdge {
        let Some((left, right)) = self.slots else {
            return JoinEdge::new(false, None, Vec::new(), self.promote, true);
        };
        let mut targets = probe_columns(probe, left, true, false, env.stages.catalog);
        if let Some(rows) = self.unfiltered_rows {
            join_filter::retain_selective_targets(&mut targets, rows, env.stages.catalog);
        }
        let key = u32::try_from(right).ok().filter(|_| !targets.is_empty());
        JoinEdge::new(false, key, targets, self.promote, true)
    }
}

impl JoinEdge {
    pub(super) fn new(
        from_left: bool,
        key: Option<u32>,
        targets: Vec<(&mut TableScanSpec, usize)>,
        promote: bool,
        keep_peer: bool,
    ) -> Self {
        Self {
            from_left,
            key,
            targets: targets.into_iter().map(|(s, i)| (scan_id(s), i)).collect(),
            partition: None,
            promote,
            keep_peer,
            observed_limit: None,
            fallback: None,
        }
    }
}

fn is_hash(p: &P) -> bool {
    matches!(
        p,
        P::Exchange {
            partitioning: Partitioning::Hash(..),
            ..
        }
    )
}

/// A post-aggregate `HAVING` filter (`Filter` above `HashAgg(Final)`) has selectivity
/// that static predicate heuristics cannot predict from base table histograms.
fn is_filtered_final_agg(mut plan: &P) -> bool {
    let mut saw_filter = false;
    loop {
        match plan {
            P::Filter { input, .. } => {
                saw_filter = true;
                plan = input;
            }
            P::Project { input, .. } => {
                plan = input;
            }
            P::HashAgg {
                mode: crate::HashAggMode::Final,
                ..
            } => return saw_filter,
            _ => return false,
        }
    }
}

enum Producer {
    Left { preserved: bool },
    Right { promote: bool },
}

fn selective(
    producer: &mut P,
    consumer: &mut P,
    (from, to): (usize, usize),
    side: Producer,
    incoming: &impl Fn(&TableScanSpec) -> bool,
    env: &TcpExecEnv<'_>,
) -> Option<JoinEdge> {
    let P::Exchange {
        partitioning: Partitioning::Hash(peer_keys, peer_width),
        input: peer,
    } = &*consumer
    else {
        return None;
    };
    if !peer_keys.iter().all(Expr::is_infallible) {
        return None;
    }
    let catalog = env.stages.catalog;
    let source_rows = crate::engine::estimated_filter_rows(producer, catalog)?;
    let target_rows = crate::engine::estimated_filter_rows(consumer, catalog)?;
    let existing = is_hash(producer);
    let mut observed_limit = None;
    let prior = join_filter::committed_scan_rows(producer, catalog);
    // A prior edge can install a scan membership before these stages run.
    let pending = matches!(&*producer,P::Exchange{input,..} if matches!(&**input,P::Scan{spec} if incoming(spec)));
    if matches!(side, Producer::Left { preserved: true }) || prior.is_some() || pending {
        if target_rows < 4096.
            || (!pending
                && !crate::planner::build_side::small_preserved(
                    source_rows.min(prior.unwrap_or(f64::INFINITY)),
                    target_rows,
                ))
        {
            return None;
        }
        if pending {
            observed_limit = Some(target_rows / 8.);
        }
    } else {
        let volume = target_rows * consumer.schema().nominal_row_bytes() as f64;
        let budget = env.config.aqe_target_stage_bytes_per_worker as f64;
        let insufficient =
            source_rows * 2. >= target_rows || volume < budget * env.worker_addrs.len() as f64;
        if insufficient {
            // Decide publication using the completed nested probe or a HAVING-filtered
            // final aggregate, without blocking the compiler on a worker stage.
            let filtered_final_agg = matches!(side, Producer::Right { .. })
                && volume >= budget
                && is_filtered_final_agg(producer);
            if filtered_final_agg {
                // Static selectivity on aggregate outputs (e.g. HAVING SUM(x) > C) is
                // uncalibrated, and the pre-dispatch `observed_limit` check cannot see
                // post-HAVING output rows. Always publish its key summary and let AQE
                // promote to broadcast when the surviving group count is small.
            } else if existing
                && volume >= budget
                && matches!(&**peer, P::Scan { spec } if spec.filters.is_empty() && spec.limit.is_none())
                && crate::engine::plan_base_rows(producer, catalog)
                    .is_some_and(|r| r as f64 <= target_rows * 8.)
                && matches!(&*producer, P::Exchange { input, .. } if matches!(&**input, P::HashJoin { left, right, join_type: JoinType::Inner, .. } if is_hash(left) && crate::engine::plan_has_filter_or_reduction(right)))
            {
                observed_limit = Some(target_rows / 2.);
            } else {
                return None;
            }
        }
        if !crate::engine::plan_has_filter_or_reduction(producer) {
            return None;
        }
    }
    let partition = if existing {
        None
    } else {
        let part = crate::planner::hash_partitioning(producer)?;
        if !matches!(&part,Partitioning::Hash(keys,width) if keys.len()==peer_keys.len() && width==peer_width && keys.iter().all(Expr::is_infallible))
        {
            return None;
        }
        Some(part)
    };
    let targets = probe_columns(consumer, to, true, false, catalog);
    if targets.is_empty() {
        return None;
    }
    let mut edge = JoinEdge::new(
        matches!(side, Producer::Left { .. }),
        Some(u32::try_from(from).ok()?),
        targets,
        matches!(side, Producer::Right { promote: true }),
        true,
    );
    edge.partition = partition;
    edge.observed_limit = observed_limit;
    Some(edge)
}

pub(super) fn join_edge(
    plan: &mut P,
    keep: bool,
    incoming: &impl Fn(&TableScanSpec) -> bool,
    env: &TcpExecEnv<'_>,
) -> Option<JoinEdge> {
    let P::HashJoin {
        left,
        right,
        join_type,
        on,
        null_equals_null,
        ..
    } = plan
    else {
        return None;
    };
    let (lh, rh) = (is_hash(left), is_hash(right));
    let preserved = matches!(
        join_type,
        JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
    );
    let can_broadcast = env.config.aqe_enabled && env.worker_addrs.len() > 1 && !keep;
    if lh && !rh && (preserved || *join_type == JoinType::Inner) {
        if let Some(edge) =
            join_filter::grouped_target(left, right, on, null_equals_null, env.stages.catalog)
        {
            return Some(edge);
        }
    }
    let slots = join_filter::slots(left, right, on, null_equals_null);
    let right_build = |right: &P| RightBuild {
        promote: can_broadcast && (preserved || *join_type == JoinType::Inner),
        slots: slots.filter(|_| {
            matches!(
                join_type,
                JoinType::Inner | JoinType::LeftSemi | JoinType::Right
            )
        }),
        unfiltered_rows: if crate::engine::plan_has_filter_or_reduction(right) {
            None
        } else {
            crate::engine::estimated_filter_rows(right, env.stages.catalog)
        },
    };
    if let Some((l, r)) = slots {
        if rh && (preserved || *join_type == JoinType::Inner) {
            if let Some(mut edge) = selective(
                left,
                right,
                (l, r),
                Producer::Left { preserved },
                incoming,
                env,
            ) {
                if lh && edge.observed_limit.is_some() {
                    edge.fallback = Some(right_build(right));
                }
                return Some(edge);
            }
        }
        if lh
            && !rh
            && matches!(
                join_type,
                JoinType::Inner | JoinType::LeftSemi | JoinType::Right
            )
        {
            if let Some(edge) = selective(
                right,
                left,
                (r, l),
                Producer::Right {
                    promote: can_broadcast && *join_type != JoinType::Right,
                },
                incoming,
                env,
            ) {
                return Some(edge);
            }
        }
    }
    if lh && rh {
        let edge = right_build(right).route(left, env);
        return (edge.promote || edge.key.is_some()).then_some(edge);
    }
    if !matches!(
        right.as_ref(),
        P::Exchange {
            partitioning: Partitioning::Broadcast,
            ..
        }
    ) {
        return None;
    }
    if !keep && env.worker_addrs.len() > 1 && (preserved || *join_type == JoinType::Inner) {
        let threshold = env
            .config
            .aqe_target_stage_bytes_per_worker
            .saturating_mul(env.worker_addrs.len() as u64);
        if let Some((slot, targets)) = join_filter::reversed_broadcast_targets(
            left,
            right,
            on,
            null_equals_null,
            env.stages.catalog,
            threshold,
        ) {
            let key = goose_ir::col_ref(left.schema().field(slot as usize));
            let mut edge = JoinEdge::new(true, Some(slot), targets, false, false);
            edge.partition = Some(Partitioning::Hash(vec![key], env.worker_addrs.len()));
            return Some(edge);
        }
    }
    if matches!(
        join_type,
        JoinType::Inner | JoinType::LeftSemi | JoinType::Right
    ) {
        if let Some((slot, targets)) =
            join_filter::broadcast_targets(left, right, on, null_equals_null, env.stages.catalog)
        {
            return Some(JoinEdge::new(false, Some(slot), targets, false, keep));
        }
    }
    None
}
