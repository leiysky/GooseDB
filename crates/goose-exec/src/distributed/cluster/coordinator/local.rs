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

//! In-process multi-worker stage executor sharing the distributed stage graph.

use super::*;

/// Local and TCP stages consume the same graph, with local inboxes preserving
/// each shared producer's worker ownership.
pub(super) struct LocalStages<'a> {
    pub(super) execution: u64,
    pub(super) workers: usize,
    pub(super) state: &'a StageExchanges<'a>,
    pub(super) config: &'a ExecutionConfig,
    pub(super) inboxes: StageInboxes,
    pub(super) output: Option<&'a crate::engine::RootOutput>,
}

impl LocalStages<'_> {
    pub(super) fn execute(
        &self,
        plan: &PhysicalPlan,
        layouts: &super::super::stage_layout::Layouts,
        runtime: Option<&Arc<dyn SinkRuntime>>,
    ) -> Result<QueryRows, DistributedError> {
        let sink = runtime_for_sink(plan, runtime)?;
        let mut plan = match sink {
            Some(rt) => constrain_custom_sink_stage(plan, rt.as_ref(), self.workers).into_owned(),
            None => plan.clone(),
        };
        self.state
            .resolve(&mut plan, self.workers, layouts, &|child, eid, part| {
                let (_, profile, _) = self.dispatch(child, Some((eid, part)), None)?;
                self.state.record_exchange_profile(eid, profile);
                Ok(())
            })?;
        crate::planner::build_side::prepare(&mut plan, self.state.catalog);
        let Some(runtime) = sink else {
            let (rows, profile, _) = self.dispatch(&plan, None, None)?;
            return Ok((rows, profile, None));
        };
        run_staged_sink(&plan, runtime, self.state, |_, run_id| {
            let (_, profile, outcomes) = self.dispatch(&plan, None, Some((runtime, run_id)))?;
            Ok((profile, StagedOutcomes::Local(outcomes)))
        })
    }

    pub(super) fn dispatch(
        &self,
        plan: &PhysicalPlan,
        outgoing: Option<(u64, Partitioning)>,
        sink: Option<(&Arc<dyn SinkRuntime>, &str)>,
    ) -> Result<StageRows<Vec<u8>>, DistributedError> {
        let single_sink = matches!((plan,sink),(PhysicalPlan::Sink{spec,..},Some((rt,_))) if rt.is_single_file_target(spec));
        let sources = FragmentSources::inspect(plan, self.state);
        let single_reader = outgoing
            .as_ref()
            .is_some_and(|(id, _)| self.state.single_reader_outputs.lock().contains(id));
        let n = if single_sink || single_reader || sources.single {
            1
        } else {
            self.workers
        };
        let _progress = goose_vector::ScanByteBudget::current().enter_stage();
        let stage = self.state.next_stage.fetch_add(1, Ordering::Relaxed);
        let start = Instant::now();
        let cfg = self
            .config
            .clone()
            .with_execution_mode(ExecutionMode::Local);
        let run = |wid: usize| -> exn::Result<_, ExecError> {
            let started = Instant::now();
            let mut cfg = cfg.clone();
            cfg.scan_byte_budget =
                cfg.scan_byte_budget
                    .with_scan_shard(self.execution, stage, wid, n);
            // Include source planning as well as reads that run on driver threads.
            let _scan = cfg
                .scan_byte_budget
                .tracks_progress()
                .then(|| cfg.scan_byte_budget.enter());
            let mut ctx = ExecutionContext::local(&cfg, self.state.catalog);
            ctx.cancelled = Some(&self.state.cancelled);
            ctx.parent_cancelled = self.state.parent_cancelled;
            ctx.shared_cancelled = Some(self.state.cancelled.clone());
            ctx.worker_shard = Some((wid, n));
            ctx.stage_split_policy = Some(self.config.stage_split_policy(n));
            ctx.exchange_override = Some(build_in_process_exchange_override(
                &sources.exchanges,
                &self.inboxes,
                wid,
            ));
            if let Some((rt, id)) = sink {
                ctx.sink_runtime = Some(rt.clone());
                ctx.staged_sink_run_id = Some(id.to_owned());
                ctx.staged_sink_outcomes = Some(Default::default());
            }
            let (mut batches, profile) =
                match self.output.filter(|_| outgoing.is_none() && sink.is_none()) {
                    Some(output) => crate::engine::execute_to_output(plan, &ctx, output)?,
                    None => execute_physical_plan(plan, &ctx)?,
                };
            let mut root = profile
                .root
                .ok_or_else(|| ExecError::internal("Stage returned no profile"))?;
            root.metrics.fragment_reads = cfg.scan_byte_budget.fragment_reads();
            let sample = worker_stage_sample(
                format!("inproc://worker-{wid}"),
                started.elapsed().as_secs_f64() * 1000.,
                &root,
                profile.peak_memory_bytes,
            );
            if let Some((eid, part)) = &outgoing {
                if eid & SHARED_EXCHANGE != 0 && n == self.workers {
                    self.inboxes
                        .lock()
                        .entry((wid, *eid))
                        .or_default()
                        .append(&mut batches);
                } else {
                    let rr = Default::default();
                    for batch in batches.drain(..) {
                        for (target, batch) in partition_batch(batch, part, self.workers, &rr)? {
                            self.inboxes
                                .lock()
                                .entry((target, *eid))
                                .or_default()
                                .push(batch);
                        }
                    }
                }
            }
            let outcomes = ctx
                .staged_sink_outcomes
                .map(|o| std::mem::take(&mut *o.lock()))
                .unwrap_or_default();
            Ok((batches, outcomes, root, sample))
        };
        let run = |wid| {
            run(wid).map_err(|e| {
                self.state
                    .record_failure(DistributedError::from_exec_value(&e))
            })
        };
        let results = map_workers(0..n, run);
        let mut batches = BoundedBatchCollector::new(self.state.coordinator_pool.clone());
        let mut outcomes = Vec::new();
        let mut profiles = WorkerProfiles::default();
        for result in results {
            let (rows, out, profile, sample) = result?;
            if sink.is_none() {
                batches
                    .extend(rows)
                    .map_err(|e| DistributedError::from_exec_value(&e))?;
            }
            outcomes.extend(out);
            profiles.merge(profile, sample);
        }
        Ok((
            batches.into_batches(),
            profiles.finish(self.state, stage, start)?,
            outcomes,
        ))
    }
}

pub(super) fn build_in_process_exchange_override(
    needed: &[u64],
    inboxes: &StageInboxes,
    wid: usize,
) -> ExchangeOverride {
    let ex_map: HashMap<u64, Vec<RowVector>> = {
        let mut guard = inboxes.lock();
        needed
            .iter()
            .map(|&eid| (eid, read_exchange(&mut guard, (wid, eid), eid)))
            .collect()
    };
    let ex_arc = Arc::new(ex_map);
    Arc::new(move |node| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = node {
            Some(ex_arc.get(exchange_id).cloned().unwrap_or_default())
        } else {
            None
        }
    })
}
