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

use super::*;
use crate::planning::PlanCapture;
use crate::planning::PreparedSql;
use crate::planning::PreparedStatement;

/// Compare parallel work saved against the scheduling/exchange overhead of each barrier.
/// Both sides of the inequality are expressed in equivalent local scan bytes.
fn pays_for_exchange(
    bytes: u64,
    threshold: u64,
    local_drivers: usize,
    remote_cores: usize,
    barriers: usize,
) -> bool {
    if threshold <= 1 {
        return threshold == 0 || bytes > threshold;
    }
    let remote = remote_cores as u128;
    let saved = remote.saturating_sub(local_drivers.max(1) as u128) * u128::from(bytes);
    let overhead = u128::from(threshold)
        .saturating_mul(remote)
        .saturating_mul(barriers as u128 + 1);
    saved > overhead
}

fn exchange_barriers(plan: &LogicalPlan) -> usize {
    let mut pending = vec![plan];
    let mut count = 0;
    while let Some(node) = pending.pop() {
        if matches!(
            node,
            LogicalPlan::Join { .. }
                | LogicalPlan::AsofJoin { .. }
                | LogicalPlan::Aggregate { .. }
                | LogicalPlan::Window { .. }
                | LogicalPlan::Distinct { .. }
                | LogicalPlan::Sort { .. }
                | LogicalPlan::SetOperation { .. }
        ) {
            count += 1;
        }
        pending.extend(node.children());
    }
    count
}

/// The provisioning target is stable while the execution width depends on idle
/// capacity at admission. Unknown split counts never justify borrowing workers.
#[derive(Clone, Default)]
pub(super) struct WorkerDemand {
    pub cold: usize,
    warm_limit: usize,
    pub(super) fanout: goose_exec::planner::FanoutEstimate,
    bytes: u64,
    local_drivers: usize,
    barriers: usize,
}

impl WorkerDemand {
    pub(super) fn new(
        cold: usize,
        bytes: u64,
        splits: Option<usize>,
        local_drivers: usize,
        barriers: usize,
    ) -> Self {
        Self {
            cold,
            bytes,
            local_drivers: local_drivers.max(1),
            barriers,
            fanout: Default::default(),
            warm_limit: usize::try_from(bytes / (8 << 20))
                .unwrap_or(usize::MAX)
                .min(splits.unwrap_or(0)),
        }
    }
    pub(super) fn warm_width(
        &self,
        cfg: &PoolConfig,
        workers: &[WorkerEntry],
        idle: usize,
        required: usize,
    ) -> usize {
        let base = required.min(workers.len());
        let limit = base.max(self.warm_limit.min(cfg.max_workers).min(idle));
        let base_cores = workers[..base]
            .iter()
            .map(|w| w.cpu_cores.max(1))
            .fold(0usize, usize::saturating_add);
        let mut width = base;
        let mut capacity = base_cores;
        let mut cores = base_cores;
        // Scans scale with available cores. The fanout estimate separately prices
        // network volume and parallel codec work, including on a forced remote route.
        let cost = |n, cpus: usize| {
            (u128::from(self.bytes) * base_cores as u128 / cpus.max(1) as u128)
                .saturating_add(self.fanout.transfer_cost(n, base_cores, cpus))
        };
        let mut best = cost(base, base_cores);
        for (i, worker) in workers[base..limit].iter().enumerate() {
            cores = cores.saturating_add(worker.cpu_cores.max(1));
            let n = base + i + 1;
            let candidate = cost(n, cores);
            if candidate < best {
                best = candidate;
                width = n;
                capacity = cores;
            }
        }
        // In the prewarm window, already-idle workers can take work off the
        // coordinator at equal capacity. Require a warm threshold of work per
        // exchange barrier before paying that transfer cost.
        let threshold = cfg.scale_out_threshold_bytes;
        let warm_offload = self.bytes < cfg.effective_cold_threshold_bytes()
            && self.bytes >= threshold.saturating_mul(self.barriers.max(1) as u64);
        if cfg.requires_workers(self.bytes)
            || threshold <= 1
            || (warm_offload && capacity >= self.local_drivers)
            || pays_for_exchange(
                self.bytes,
                threshold,
                self.local_drivers,
                capacity,
                self.barriers,
            )
        {
            return width;
        }
        if required > self.cold || base < required {
            base
        } else {
            0
        }
    }
}

impl ControlPlane {
    pub(super) fn scan_credit_available(&self, workers: &[String]) -> bool {
        goose_vector::ScanByteBudget::current()
            .remaining()
            .is_none()
            || self.coordinator.supports_scan_credit(workers)
    }

    pub(super) fn choose_routing(
        &self,
        plan: &LogicalPlan,
        bytes: u64,
        state: &catalog::CatalogState,
        session: &SessionContext,
        roster: Option<&[WorkerEntry]>,
    ) -> (RoutingMode, Vec<String>) {
        if state.can_distribute_with_session(plan, session) {
            let workers = roster.map_or_else(
                || self.cluster.healthy_workers(),
                |entries| {
                    entries
                        .iter()
                        .filter(|w| w.state == crate::cluster::WorkerLifecycleState::Healthy)
                        .cloned()
                        .collect()
                },
            );
            let cfg = session.config();
            let threshold = self.cluster.scale_out_threshold_bytes();
            if !workers.is_empty()
                && pays_for_exchange(
                    bytes,
                    threshold,
                    cfg.num_drivers,
                    workers
                        .iter()
                        .map(|w| w.cpu_cores.max(1))
                        .fold(0usize, usize::saturating_add),
                    exchange_barriers(plan),
                )
            {
                let addrs: Vec<_> = workers.into_iter().map(|w| w.rpc_addr).collect();
                if self.scan_credit_available(&addrs) {
                    return (RoutingMode::DistributedCluster, addrs);
                }
            }
        }
        (RoutingMode::LocalScaleUp, Vec::new())
    }

    pub(super) fn worker_demand(
        &self,
        plan: &LogicalPlan,
        bytes: u64,
        cfg: &PoolConfig,
        state: &catalog::CatalogState,
        session: &SessionContext,
        trace: Option<&std::cell::RefCell<goose_optimizer::JoinTrace>>,
    ) -> WorkerDemand {
        let effective = session.effective_catalog();
        let splits = pool::split_count(plan, &effective, session.config().morsel_size);
        let workers = self.cluster.healthy_workers();
        // With speculative provisioning disabled, EXPLAIN, admission and
        // the worker plan must agree that a cold local query needs no nodes.
        let cold_local =
            !cfg.prewarm_enabled && workers.is_empty() && cfg.runs_locally_when_cold(bytes);
        let need = cfg.needed(
            !cold_local
                && state.can_distribute_with_session(plan, session)
                && (goose_vector::ScanByteBudget::current()
                    .remaining()
                    .is_none()
                    || self.scan_credit_available(
                        &workers
                            .iter()
                            .map(|w| w.rpc_addr.clone())
                            .collect::<Vec<_>>(),
                    )),
            bytes,
            splits,
        );
        let mut demand = WorkerDemand::new(
            need,
            bytes,
            splits,
            session.config().num_drivers,
            exchange_barriers(plan),
        );
        if need > 0 && demand.warm_limit.min(cfg.max_workers).min(workers.len()) > need {
            let shaped = goose_optimizer::rules::JoinReorder::admission_shape_with_trace(
                plan, session, trace,
            );
            demand.fanout = goose_exec::planner::FanoutEstimate::new(
                shaped.as_ref().unwrap_or(plan),
                &effective,
                Some(session),
                session.config(),
            );
        }
        demand
    }

    /// Estimates the worker count the elastic pool would request for this query.
    pub fn estimate_needed_workers(
        &self,
        sql: &str,
        cfg: &PoolConfig,
    ) -> exn::Result<usize, ControlError> {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let _limits = self.enter_inspection_limits(None);
        let (control, state) = self.inspection_snapshot();
        let session = &state.session;
        let PreparedStatement::Plan(p) = control.prepare_sql(sql, &state, PlanCapture::None)?
        else {
            return Ok(0);
        };
        Ok(control
            .worker_demand(&p.optimized.plan, p.bytes, cfg, &state, session, None)
            .cold)
    }

    pub(super) fn catalog_for_plan(
        &self,
        session: &SessionContext,
        plan: &LogicalPlan,
        schema_only: bool,
    ) -> exn::Result<std::collections::HashMap<String, Arc<dyn goose_io::TableSource>>, ControlError>
    {
        let names = plan.referenced_tables();
        session
            .catalog_for_plan_tables(&names, schema_only)
            .map_err(ControlError::from_dataframe)
    }

    pub(super) fn preview_route(
        &self,
        plan: &LogicalPlan,
        bytes: u64,
        state: &catalog::CatalogState,
        session: &SessionContext,
        trace: Option<&std::cell::RefCell<goose_optimizer::JoinTrace>>,
    ) -> (RoutingMode, ExecutionMode) {
        if let Some(pool) = self.cluster.pool.get() {
            let demand = self.worker_demand(plan, bytes, &pool.cfg, state, session, trace);
            let n = pool.preview_width(&self.cluster, &demand);
            if n > 0 {
                // Physical planning only needs the partition count. EXPLAIN never provisions
                // workers.
                return (
                    RoutingMode::DistributedCluster,
                    ExecutionMode::DistributedInProcess { num_workers: n },
                );
            }
            return (RoutingMode::LocalScaleUp, ExecutionMode::Local);
        }
        let (mode, worker_addrs) = self.choose_routing(plan, bytes, state, session, None);
        match mode {
            RoutingMode::DistributedCluster => {
                (mode, ExecutionMode::DistributedTcp { worker_addrs })
            }
            RoutingMode::LocalScaleUp => (mode, ExecutionMode::Local),
        }
    }

    /// Dry-run SQL explanation returning logical, optimized, physical plans, RBO trace,
    /// estimated scan bytes, and recommended routing mode.
    pub fn explain_sql(&self, sql: &str) -> exn::Result<ExplainResponse, ControlError> {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let _limits = self.enter_inspection_limits(None);
        let (control, state) = self.inspection_snapshot();
        let (logical_plan, optimized_plan, rbo_trace, est_bytes, routing, phys_plan) = {
            let session = &state.session;
            let PreparedStatement::Plan(PreparedSql {
                logical_tree,
                optimized: opt_res,
                bytes: est_bytes,
                ..
            }) = control.prepare_sql(sql, &state, PlanCapture::Trace)?
            else {
                exn::bail!(ControlError::invalid_sql(
                    "EXPLAIN is not supported for DDL or metadata introspection statements"
                ));
            };

            let (routing, mode) =
                control.preview_route(&opt_res.plan, est_bytes, &state, session, None);
            let effective_cat = control.catalog_for_plan(session, &opt_res.plan, true)?;
            let exec_cfg = session.config().clone().with_execution_mode(mode);
            let finalized = session
                .optimizer()
                .finalize_for_topology(
                    opt_res,
                    exec_cfg.planning_workers(1),
                    exec_cfg.broadcast_threshold_bytes,
                    Some(session),
                )
                .map_err(ControlError::from)?;
            let routed = finalized.plan;
            let rbo_trace = rbo_trace_to_dtos(&finalized.trace);
            let opt_tree = goose_io::redact_uri_in_text(&routed.display_tree());
            let phys = PhysicalPlanner::new_with_stats(&exec_cfg, &effective_cat, Some(session))
                .explain_for_workers(&routed, 1)
                .map_err(ControlError::from_exec)?;
            (
                logical_tree.expect("EXPLAIN captures the bound plan"),
                opt_tree,
                rbo_trace,
                est_bytes,
                routing,
                goose_io::redact_uri_in_text(&phys),
            )
        };

        Ok(ExplainResponse {
            logical_plan,
            optimized_plan,
            physical_plan: phys_plan,
            rbo_trace,
            estimated_scan_bytes: est_bytes,
            recommended_routing: routing,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::pays_for_exchange;

    #[test]
    fn routing_requires_parallel_work_to_cover_stage_costs() {
        assert!(!pays_for_exchange(1_000, 64, 4, 4, 0));
        assert!(pays_for_exchange(256, 64, 4, 8, 0));
        assert!(!pays_for_exchange(256, 64, 4, 8, 2));
        assert!(pays_for_exchange(1024, 64, 4, 8, 2));
        assert!(pays_for_exchange(32, 1, 8, 1, 3));
    }
}
