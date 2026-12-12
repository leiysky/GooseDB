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

use std::cmp::Reverse;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::mpsc;

use goose_ir::Partitioning;

use super::Coordinator;
use super::SHARED_EXCHANGE;
use super::StageExchanges;
use super::TcpExecEnv;
use super::join_filter::FilterKind;
use super::join_filter::ScanDomain;
use super::stage_join::FilterKeySpec;
use crate::distributed::DistributedError;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::spawn_rpc;
use crate::metrics::tails::MAX_STAGES;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalCteDef;
use crate::planner::PhysicalPlan;

/// A worker fragment contains sources for its predecessor stages, never an
/// unresolved exchange. Dependencies use dense stage indexes, while wire IDs
/// continue to identify the committed output throughout retries.
struct StageSpec {
    witness: Option<(u64, crate::planner::WitnessSpec)>,
    pipeline_source: Option<usize>,
    pipeline: Option<PipelineEdge>,
    plan: PhysicalPlan,
    partitioning: Partitioning,
    exchange: u64,
    inputs: Inputs,
    key_slots: Vec<FilterKeySpec>,
    observed_limit: Option<f64>,
    promote_from: Option<usize>,
    on_decline: Option<Alternate>,
}

impl StageSpec {
    fn can_pipeline(&self) -> bool {
        !matches!(self.plan, PhysicalPlan::OrderedProducer { .. })
            && self.exchange & SHARED_EXCHANGE == 0
            && self.promote_from.is_none()
            && self.key_slots.is_empty()
            && self.observed_limit.is_none()
            && self.on_decline.is_none()
    }
}

// A single unary path consumes the entire live stream. LIMIT and multi-input
// plans are rejected by pipeline_source, including a LIMIT below this barrier.
fn drains_barrier(mut plan: &PhysicalPlan) -> bool {
    loop {
        match plan {
            PhysicalPlan::HashAgg {
                mode: HashAggMode::Final | HashAggMode::Single | HashAggMode::Rollup,
                ..
            }
            | PhysicalPlan::Sort { .. }
            | PhysicalPlan::TopN { .. }
            | PhysicalPlan::Distinct { .. } => return true,
            _ => match plan.unary_input() {
                Some(input) => plan = input,
                None => return false,
            },
        }
    }
}

struct Alternate {
    build: usize,
    promote: bool,
    keys: Vec<FilterKeySpec>,
    filters: Vec<FilterEdge>,
}

#[derive(Default)]
struct Inputs {
    data: Vec<usize>,
    filter_edges: Vec<FilterEdge>,
    scans: usize,
}
struct FilterEdge {
    producer: usize,
    producer_slot: u32,
    scan: usize,
    column: usize,
    kind: FilterKind,
}

#[derive(Default)]
enum Output {
    #[default]
    Materialized,
    Filters(Vec<(u32, ScanDomain)>),
    Inline(PhysicalPlan),
    Pipeline(PipelineEdge),
}

impl Inputs {
    /// A join cannot drain these inboxes while its producers are running.
    /// Keep the inputs pullable so that building the hash table does not
    /// compete with a full probe inbox. Unary pipelines are chosen separately.
    fn blocks_short_push(&self, plan: &PhysicalPlan) -> bool {
        if self.data.len() < 2 {
            return false;
        }
        let mut join = false;
        plan.visit(&mut |node| join |= matches!(node, PhysicalPlan::HashJoin { .. }));
        join
    }

    fn prepare(
        &self,
        plan: &mut PhysicalPlan,
        outputs: &[Output],
        candidates: &HashMap<u64, usize>,
        catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    ) {
        if self.filter_edges.is_empty() && candidates.is_empty() {
            return;
        }
        fn apply(
            p: &mut PhysicalPlan,
            ordinal: &mut usize,
            edges: &[FilterEdge],
            outputs: &[Output],
            candidates: &HashMap<u64, usize>,
            catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
        ) {
            match p {
                PhysicalPlan::Scan { spec } => {
                    for edge in edges.iter().filter(|edge| edge.scan == *ordinal) {
                        if let Output::Filters(domains) = &outputs[edge.producer]
                            && let Some((_, domain)) =
                                domains.iter().find(|(slot, _)| *slot == edge.producer_slot)
                        {
                            domain.attach_kind(spec, edge.column, edge.kind, catalog);
                        }
                    }
                    *ordinal += 1;
                }
                PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                    if let Some(Output::Inline(fragment)) =
                        candidates.get(exchange_id).map(|&i| &outputs[i])
                    {
                        *p = fragment.clone();
                    }
                }
                p => {
                    p.for_each_child_mut(|c| apply(c, ordinal, edges, outputs, candidates, catalog))
                }
            }
        }
        apply(
            plan,
            &mut 0,
            &self.filter_edges,
            outputs,
            candidates,
            catalog,
        );
    }
}

pub(super) struct PipelineEdge {
    pub plan: PhysicalPlan,
    pub partition: Partitioning,
    pub exchange: u64,
}
pub(super) struct ResolvedRoot {
    pub plan: PhysicalPlan,
    pub pipeline: Option<PipelineEdge>,
}

struct Build<'a> {
    state: &'a StageExchanges<'a>,
    workers: usize,
    tcp: Option<&'a TcpExecEnv<'a>>,
    local_ctes: bool,
}

#[derive(Default)]
pub(super) struct StageDag {
    stages: Vec<StageSpec>,
    definitions: Vec<Definition>,
    local_ctes: Vec<PhysicalCteDef>,
    scan_edges: HashMap<usize, Vec<(usize, u32, usize, FilterKind)>>,
}

enum Definition {
    Pending(PhysicalPlan),
    Resolving,
    Local,
    Shared(usize, PhysicalPlan),
}

impl StageDag {
    /// Rebind CTE references lexically before splitting the plan. Unreferenced
    /// definitions remain pending, including a failing or cyclic producer.
    #[stacksafe::stacksafe]
    fn bind(&mut self, node: &mut PhysicalPlan, scope: &HashMap<u64, u64>) -> bool {
        match node {
            PhysicalPlan::OrderedProducer { .. } => false,
            PhysicalPlan::WithCtes { .. } => {
                let PhysicalPlan::WithCtes { ctes, body } = node.take() else {
                    unreachable!()
                };
                let start = self.definitions.len();
                self.definitions
                    .resize_with(start + ctes.len(), || Definition::Resolving);
                let mut nested = scope.clone();
                for (i, c) in ctes.iter().enumerate() {
                    nested.insert(c.id, (start + i) as u64);
                }
                let mut exchanged = false;
                for (i, mut c) in ctes.into_iter().enumerate() {
                    // A nonrecursive definition may refer to its outer namesake.
                    if let Some(outer) = scope.get(&c.id) {
                        nested.insert(c.id, *outer);
                    }
                    exchanged |= self.bind(&mut c.plan, &nested);
                    nested.insert(c.id, (start + i) as u64);
                    self.definitions[start + i] = Definition::Pending(c.plan);
                }
                *node = *body;
                exchanged | self.bind(node, &nested)
            }
            PhysicalPlan::CteRef { id, .. } => {
                *id = scope.get(id).copied().unwrap_or(u64::MAX);
                false
            }
            p => {
                let mut exchanged = matches!(p, PhysicalPlan::Exchange { .. });
                p.for_each_child_mut(|c| exchanged |= self.bind(c, scope));
                crate::planner::properties::collapse_hash_exchange(p);
                exchanged
            }
        }
    }

    fn compile(
        plan: &mut PhysicalPlan,
        mut build: Build<'_>,
    ) -> Result<(Self, Inputs), DistributedError> {
        if build.workers > 1 {
            super::align_single_join_inputs(
                plan,
                &build.state.single.lock(),
                &build.state.replicated.lock(),
            );
        }
        let mut graph = Self::default();
        let exchanged = graph.bind(plan, &HashMap::new());
        build.local_ctes &= !exchanged;
        let mut inputs = Inputs::default();
        if !exchanged && graph.definitions.is_empty() {
            return Ok((graph, inputs));
        }
        graph.cut(plan, &mut inputs, false, &build)?;
        if !graph.local_ctes.is_empty() {
            // Keep a DML root in charge of its one-time commit.
            let body = match plan {
                PhysicalPlan::Sink { input, .. } => input.as_mut(),
                p => p,
            };
            *body = PhysicalPlan::WithCtes {
                ctes: std::mem::take(&mut graph.local_ctes),
                body: Box::new(body.take()),
            };
        }
        Ok((graph, inputs))
    }

    #[stacksafe::stacksafe]
    fn cut(
        &mut self,
        node: &mut PhysicalPlan,
        inputs: &mut Inputs,
        keep: bool,
        build: &Build<'_>,
    ) -> Result<(), DistributedError> {
        match node {
            PhysicalPlan::OrderedProducer { .. } => {}
            PhysicalPlan::Exchange { .. } => {
                self.emit(node, inputs, None, Vec::new(), None, None, false, build)?;
            }
            PhysicalPlan::CteRef { id, .. } => {
                let id = *id as usize;
                let mut plan = match self.definitions.get_mut(id) {
                    Some(Definition::Local) => return Ok(()),
                    Some(Definition::Shared(stage, source)) => {
                        inputs.data.push(*stage);
                        *node = source.clone();
                        return Ok(());
                    }
                    Some(Definition::Pending(p)) => p.take(),
                    _ => {
                        return Err(DistributedError::internal(
                            "Missing or cyclic CTE definition",
                        ));
                    }
                };
                self.definitions[id] = Definition::Resolving;
                if build.local_ctes {
                    self.cut(&mut plan, inputs, true, build)?;
                    self.local_ctes.push(PhysicalCteDef {
                        id: id as u64,
                        plan,
                    });
                    self.definitions[id] = Definition::Local;
                    return Ok(());
                }
                *node = plan;
                let stage = self.emit(
                    node,
                    inputs,
                    Some(Partitioning::RoundRobin(build.workers)),
                    Vec::new(),
                    None,
                    None,
                    true,
                    build,
                )?;
                self.definitions[id] = Definition::Shared(stage, node.clone());
            }
            PhysicalPlan::Scan { spec } => {
                if let Some(edges) = self.scan_edges.remove(&super::stage_join::scan_id(spec)) {
                    for (stage, producer_slot, col, kind) in edges {
                        inputs.filter_edges.push(FilterEdge {
                            producer: stage,
                            producer_slot,
                            scan: inputs.scans,
                            column: col,
                            kind,
                        });
                    }
                }
                inputs.scans += 1;
            }
            PhysicalPlan::HashJoin { .. } if build.tcp.is_some() => {
                let tcp_env = build.tcp.expect("TCP graph");
                if let Some(mut stacked) =
                    super::stacked_witness::try_match_stacked_witness(node, tcp_env)?
                {
                    let producer = self.emit(
                        &mut stacked.candidate_plan,
                        inputs,
                        stacked.candidate_partition,
                        vec![FilterKeySpec {
                            slot: stacked.candidate_key_slot,
                            want_membership: true,
                        }],
                        None,
                        None,
                        false,
                        build,
                    )?;
                    if let Some(id) =
                        super::stacked_witness::find_scan_id(&stacked.witness_exchange)
                    {
                        self.scan_edges.entry(id).or_default().push((
                            producer,
                            stacked.candidate_key_slot,
                            stacked.witness_scan_key_col,
                            FilterKind::Equality,
                        ));
                    }
                    self.emit(
                        &mut stacked.witness_exchange,
                        inputs,
                        None,
                        Vec::new(),
                        None,
                        None,
                        false,
                        build,
                    )?;
                    *node = stacked
                        .finish
                        .build(stacked.candidate_plan, stacked.witness_exchange);
                    return Ok(());
                }
                let edge = super::stage_join::join_edge(
                    node,
                    keep,
                    &|spec| {
                        self.scan_edges
                            .contains_key(&super::stage_join::scan_id(spec))
                    },
                    tcp_env,
                );
                let witness = edge
                    .as_ref()
                    .filter(|edge| {
                        edge.from_left
                            && !edge.promote
                            && edge.observed_limit.is_none()
                            && edge.fallback.is_none()
                    })
                    .and_then(|_| crate::planner::WitnessSpec::sharded(node, build.state.catalog));
                let PhysicalPlan::HashJoin { left, right, .. } = node else {
                    unreachable!()
                };
                if let Some(edge) = edge {
                    let (producer, peer) = if edge.from_left {
                        (left, right)
                    } else {
                        (right, left)
                    };
                    let stage = self.emit(
                        producer,
                        inputs,
                        edge.partition,
                        edge.keys,
                        edge.observed_limit,
                        None,
                        false,
                        build,
                    )?;
                    for target in edge.targets {
                        self.scan_edges.entry(target.scan_id).or_default().push((
                            stage,
                            target.producer_slot,
                            target.column,
                            target.kind,
                        ));
                    }
                    if edge.promote {
                        self.emit(
                            peer,
                            inputs,
                            None,
                            Vec::new(),
                            None,
                            Some(stage),
                            false,
                            build,
                        )?;
                    } else if let Some(fallback) = edge.fallback {
                        let right =
                            self.emit(peer, inputs, None, Vec::new(), None, None, false, build)?;
                        let left = &mut self.stages[stage];
                        let route =
                            fallback.route(&mut left.plan, build.tcp.expect("TCP filter edge"));
                        if route.promote || !route.keys.is_empty() {
                            let mut ordinal = 0;
                            let mut filters = Vec::new();
                            left.plan.visit(&mut |p| {
                                if let PhysicalPlan::Scan { spec } = p {
                                    let id = super::stage_join::scan_id(spec);
                                    filters.extend(
                                        route.targets.iter().filter(|t| t.scan_id == id).map(|t| {
                                            FilterEdge {
                                                producer: right,
                                                producer_slot: t.producer_slot,
                                                scan: ordinal,
                                                column: t.column,
                                                kind: t.kind,
                                            }
                                        }),
                                    );
                                    ordinal += 1;
                                }
                            });
                            left.on_decline = Some(Alternate {
                                build: right,
                                promote: route.promote,
                                keys: route.keys,
                                filters,
                            });
                        }
                    } else if let Some(witness) = witness {
                        let consumer =
                            self.emit(peer, inputs, None, Vec::new(), None, None, false, build)?;
                        self.stages[consumer].witness =
                            Some((self.stages[stage].exchange, witness));
                    } else {
                        self.cut(peer, inputs, edge.keep_peer, build)?;
                    }
                } else {
                    let broadcast = matches!(
                        right.as_ref(),
                        PhysicalPlan::Exchange {
                            partitioning: Partitioning::Broadcast,
                            ..
                        }
                    );
                    self.cut(left, inputs, !broadcast || keep, build)?;
                    self.cut(right, inputs, !broadcast, build)?;
                }
            }
            node => {
                let keep = match node {
                    // A final aggregate can rely on its partial input already owning
                    // each group. Keep that layout through the partial to the join.
                    PhysicalPlan::HashAgg {
                        mode: HashAggMode::Partial | HashAggMode::RollupPartial(_),
                        ..
                    } => keep,
                    PhysicalPlan::TopN { .. }
                    | PhysicalPlan::Sort { .. }
                    | PhysicalPlan::Limit { .. }
                    | PhysicalPlan::Sink { .. } => false,
                    PhysicalPlan::AsofJoin { .. }
                    | PhysicalPlan::SetOperation { .. }
                    | PhysicalPlan::HashAgg { .. }
                    | PhysicalPlan::Distinct { .. }
                    | PhysicalPlan::Window { .. } => true,
                    _ => keep,
                };
                let mut result = Ok(());
                node.for_each_child_mut(|child| {
                    if result.is_ok() {
                        result = self.cut(child, inputs, keep, build);
                    }
                });
                result?;
            }
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "An exchange captures its output layout, key publication and adaptive dependency"
    )]
    fn emit(
        &mut self,
        node: &mut PhysicalPlan,
        parent: &mut Inputs,
        extra: Option<Partitioning>,
        key_slots: Vec<FilterKeySpec>,
        observed_limit: Option<f64>,
        promote_from: Option<usize>,
        shared: bool,
        build: &Build<'_>,
    ) -> Result<usize, DistributedError> {
        let (input, part) = if let Some(part) = extra {
            (&mut *node, part)
        } else {
            let PhysicalPlan::Exchange {
                input,
                partitioning,
            } = node
            else {
                return Err(DistributedError::internal("Missing producer exchange"));
            };
            (input.as_mut(), partitioning.clone())
        };
        let mut exchange = build.state.next_exchange.fetch_add(1, Ordering::Relaxed);
        if shared {
            exchange |= SHARED_EXCHANGE;
        }
        if matches!(part, Partitioning::Single) {
            build.state.single.lock().insert(exchange);
        } else if matches!(part, Partitioning::Broadcast) {
            build.state.replicated.lock().insert(exchange);
        }
        let source = build.state.source(exchange, input);
        let mut inputs = Inputs::default();
        let preserve_hash = shared && crate::planner::hash_partitioning(input).is_some();
        self.cut(input, &mut inputs, preserve_hash, build)?;
        let plan = input.take();
        *node = source;
        let stage = self.stages.len();
        self.stages.push(StageSpec {
            witness: None,
            pipeline_source: None,
            pipeline: None,
            plan,
            partitioning: part,
            exchange,
            inputs,
            key_slots,
            observed_limit,
            promote_from,
            on_decline: None,
        });
        parent.data.push(stage);
        Ok(stage)
    }

    pub(super) fn resolve(
        plan: &mut PhysicalPlan,
        workers: usize,
        state: &StageExchanges<'_>,
        layouts: &super::stage_layout::Layouts,
        run: &(impl Fn(&PhysicalPlan, u64, Partitioning) -> Result<(), DistributedError> + Sync),
    ) -> Result<(), DistributedError> {
        state.check_aborted()?;
        let (graph, _) = Self::compile(
            plan,
            Build {
                state,
                workers,
                tcp: None,
                local_ctes: workers == 1,
            },
        )?;
        graph.run(
            state,
            &HashMap::new(),
            MAX_CONCURRENT_STAGES,
            &|_, _| true,
            &|mut stage, _| {
                crate::planner::build_side::prepare(&mut stage.plan, state.catalog);
                let layout = layouts.check_fragment(
                    &mut stage.plan,
                    workers,
                    state,
                    &mut |p, id, part| run(p, id, part),
                )?;
                layouts.publish(stage.exchange, &stage.partitioning, &stage.plan, layout);
                run(&stage.plan, stage.exchange, stage.partitioning)?;
                Ok(Output::Materialized)
            },
            &|| {},
        )?;
        layouts.check_fragment(plan, workers, state, &mut |p, id, part| run(p, id, part))?;
        Ok(())
    }

    // A pipelined consumer must drain its sole live edge; filter publication,
    // shared CTEs and promotion decisions all require a completed producer.
    fn pipeline_source(
        &self,
        inputs: &Inputs,
        mut plan: &PhysicalPlan,
        allow_gather_limit: bool,
    ) -> Option<usize> {
        let [source] = inputs.data.as_slice() else {
            return None;
        };
        let stage = &self.stages[*source];
        if !inputs.filter_edges.is_empty() || matches!(stage.partitioning, Partitioning::Broadcast)
        {
            return None;
        }
        let gather_limit = allow_gather_limit
            && matches!(stage.partitioning, Partitioning::Single)
            && matches!(plan, PhysicalPlan::Limit { fetch: Some(_), .. });
        while !matches!(plan, PhysicalPlan::ExchangeSource { .. }) {
            if matches!(plan, PhysicalPlan::Limit { .. }) && !gather_limit {
                return None;
            }
            plan = plan.unary_input()?;
        }
        Some(*source)
    }

    fn pipeline_candidates(&self) -> Vec<bool> {
        let mut available: Vec<_> = self.stages.iter().map(StageSpec::can_pipeline).collect();
        self.exclude_adaptive_sources(&mut available);
        available
    }

    fn exclude_adaptive_sources(&self, available: &mut [bool]) {
        // A broadcast source must survive promotion. A declined producer's
        // alternate build can also acquire a key slot and must publish a summary.
        for stage in &self.stages {
            for source in stage
                .promote_from
                .into_iter()
                .chain(stage.on_decline.as_ref().map(|a| a.build))
            {
                available[source] = false;
            }
        }
    }

    /// Price a replayable leaf or a projection/filter over a sealed predecessor.
    /// Expensive operators and sources without cardinality stay materialized.
    fn short_push(stage: &StageSpec, env: &TcpExecEnv<'_>) -> Option<(u64, u64)> {
        if !matches!(
            stage.partitioning,
            Partitioning::Hash(..) | Partitioning::RoundRobin(_)
        ) {
            return None;
        }
        let mut node = &stage.plan;
        while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = node {
            node = input;
        }
        if !matches!(
            node,
            PhysicalPlan::Scan { .. }
                | PhysicalPlan::ExchangeSource { .. }
                | PhysicalPlan::Values { .. }
        ) {
            return None;
        }
        let rows = crate::planner::cardinality::plan_base_rows(node, env.stages.catalog)?;
        let budget = env.direct_exchange_budget();
        if rows.saturating_mul(node.schema().nominal_row_bytes() as u64) > budget {
            return None;
        }
        let rows =
            crate::planner::cardinality::estimated_filter_rows(&stage.plan, env.stages.catalog)?
                .ceil() as u64;
        let output = rows.saturating_mul(stage.plan.schema().nominal_row_bytes().max(1) as u64);
        (output <= budget).then_some((rows, output))
    }

    fn data_uses(&self, root: &Inputs) -> Vec<usize> {
        let mut uses = vec![0; self.stages.len()];
        for &source in root
            .data
            .iter()
            .chain(self.stages.iter().flat_map(|s| &s.inputs.data))
        {
            uses[source] += 1;
        }
        uses
    }

    fn retirement_candidates(
        &self,
        uses: &[usize],
        pipelines: &std::collections::HashSet<u64>,
    ) -> Vec<bool> {
        let mut exclusive: Vec<_> = self
            .stages
            .iter()
            .enumerate()
            .map(|(i, stage)| {
                uses[i] == 1
                    && stage.exchange & SHARED_EXCHANGE == 0
                    && stage.witness.is_none()
                    && stage.pipeline_source.is_none()
                    && !pipelines.contains(&stage.exchange)
            })
            .collect();
        self.exclude_adaptive_sources(&mut exclusive);
        exclusive
    }

    pub(super) fn resolve_tcp(
        plan: &PhysicalPlan,
        env: &TcpExecEnv<'_>,
        overlap: bool,
    ) -> Result<ResolvedRoot, DistributedError> {
        env.stages.check_aborted()?;
        let mut root = plan.clone();
        let (mut graph, inputs) = Self::compile(
            &mut root,
            Build {
                state: env.stages,
                workers: env.worker_addrs.len(),
                tcp: Some(env),
                local_ctes: env.roster.single_worker(env.worker_addrs.len()),
            },
        )?;
        // A single root cursor can stop its producer as soon as the global
        // LIMIT is satisfied. Other shortcuts lack a stage-wide completion signal.
        let mut pipelines = std::collections::HashSet::new();
        let mut pushes = HashMap::new();
        let uses = graph.data_uses(&inputs);
        let mut read_only = true;
        plan.visit(&mut |node| read_only &= !matches!(node, PhysicalPlan::Sink { .. }));
        if overlap {
            let discover = env.roster.discovers_members();
            let auto = env.config.stage_execution_mode == goose_ir::StageExecutionMode::Auto;
            let root_allowed = !discover || (read_only && graph.stages.len() == 1);
            let mut available = graph.pipeline_candidates();
            let root_source = root_allowed
                .then(|| graph.pipeline_source(&inputs, &root, env.output.is_some()))
                .flatten()
                .filter(|&source| available[source]);
            let root_first = !auto || matches!(root, PhysicalPlan::Limit { .. });
            if let Some(source) = root_source.filter(|_| root_first) {
                available[source] = false;
                pipelines.insert(graph.stages[source].exchange);
            }
            // Reserve disjoint adjacent pairs. Auto keeps a committed output at the
            // end of each fully draining interior consumer. Its live input is never
            // replayed independently; prior to publication the query can restart.
            for offset in 0..graph.stages.len() {
                // Drain the upstream barrier first in Auto: a grouped exchange
                // can be large even when a later gather has only scalar states.
                let i = if auto {
                    offset
                } else {
                    graph.stages.len() - 1 - offset
                };
                let stage = &graph.stages[i];
                if !available[i] || (auto && (!read_only || !drains_barrier(&stage.plan))) {
                    continue;
                }
                let Some(source) = graph.pipeline_source(&stage.inputs, &stage.plan, false) else {
                    continue;
                };
                if available[source] {
                    available[i] = false;
                    available[source] = false;
                    pipelines.insert(graph.stages[source].exchange);
                    graph.stages[i].pipeline_source = Some(source);
                }
            }
            if let Some(source) = root_source.filter(|&source| available[source]) {
                pipelines.insert(graph.stages[source].exchange);
            }
            if auto && read_only {
                for (consumer, plan) in std::iter::once((&inputs, &root))
                    .chain(graph.stages.iter().map(|s| (&s.inputs, &s.plan)))
                {
                    if consumer.blocks_short_push(plan) {
                        for &source in &consumer.data {
                            available[source] = false;
                        }
                    }
                }
                for (i, stage) in graph.stages.iter().enumerate() {
                    if available[i]
                        && uses[i] == 1
                        && !pipelines.contains(&stage.exchange)
                        && let Some(bytes) = Self::short_push(stage, env)
                    {
                        pushes.insert(stage.exchange, bytes);
                    }
                }
            }
            if read_only && auto && (!pipelines.is_empty() || !pushes.is_empty()) {
                // Mark the execution before dispatching even an independent sibling.
                (env.mark_live_query)();
            }
        }
        let layouts = super::stage_layout::Layouts::new(env.config.dispatch_observer, env.job_id);
        let ids: Vec<_> = graph.stages.iter().map(|stage| stage.exchange).collect();
        let inline = graph
            .stages
            .iter()
            .enumerate()
            .filter(|(_, stage)| {
                stage.promote_from.is_some() || stage.on_decline.as_ref().is_some_and(|f| f.promote)
            })
            .map(|(i, stage)| (stage.exchange, i))
            .collect();
        let worker_cores = env
            .config
            .distributed_worker_cores
            .unwrap_or(env.config.num_drivers);
        let max_heavy = max_heavy_concurrent_stages(worker_cores);
        // Key filters are independent summaries, not frame readers. Adaptive
        // alternatives, witness probes, shared CTEs and live pairs retain their
        // inputs through the normal end-of-job cleanup.
        let exclusive = graph.retirement_candidates(&uses, &pipelines);
        let outputs = graph.run(
            env.stages,
            &inline,
            max_heavy,
            &|stage, outputs| {
                let Some(limit) = stage.observed_limit else {
                    return true;
                };
                // Both guards observe committed dependencies before dispatch. If
                // declined, a peer waiting solely for this filter is immediately ready.
                let rows = match &stage.plan {
                    PhysicalPlan::Scan { spec } => {
                        let mut scan = spec.clone();
                        let domains = stage
                            .inputs
                            .filter_edges
                            .iter()
                            .filter_map(|edge| match &outputs[edge.producer] {
                                Output::Filters(domains) => domains
                                    .iter()
                                    .find(|(slot, _)| *slot == edge.producer_slot)
                                    .map(|(_, domain)| {
                                        domain.attach_kind(
                                            &mut scan,
                                            edge.column,
                                            edge.kind,
                                            env.stages.catalog,
                                        );
                                        domain
                                    }),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        super::join_filter::applied_scan_rows(
                            &scan,
                            env.stages.catalog,
                            domains.into_iter(),
                        )
                    }
                    PhysicalPlan::HashJoin {
                        left,
                        right,
                        join_type,
                        ..
                    } => match if *join_type == goose_ir::JoinType::LeftSemi {
                        right
                    } else {
                        left
                    }
                    .as_ref()
                    {
                        PhysicalPlan::ExchangeSource { exchange_id, .. }
                            if !inline
                                .get(exchange_id)
                                .is_some_and(|&i| matches!(outputs[i], Output::Inline(_))) =>
                        {
                            env.stages
                                .completed_exchanges
                                .lock()
                                .get(exchange_id)
                                .map(|ce| ce.total_rows as f64)
                        }
                        _ => None,
                    },
                    _ => None,
                };
                rows.is_some_and(|rows| rows < limit)
            },
            &|stage, publish| {
                let can_retire = read_only && stage.pipeline.is_none() && stage.witness.is_none();
                let mut plan = stage.plan;
                if let Some((producer, witness)) = stage.witness {
                    // Retain the ordinary streaming join under a small configured
                    // pool or for a large committed candidate. Only key membership
                    // reaches each witness shard; candidate payloads stay owned.
                    let budget = env
                        .config
                        .memory_limit_bytes
                        .map_or(u64::MAX, |b| (b / 8) as u64)
                        .min(env.config.aqe_broadcast_join_threshold_bytes)
                        .min(16 << 20);
                    let admitted = env
                        .stages
                        .completed_exchanges
                        .lock()
                        .get(&producer)
                        .is_some_and(|ce| {
                            budget > 0 && ce.is_hash && !ce.is_broadcast && ce.total_bytes <= budget
                        });
                    if admitted {
                        plan = witness
                            .summarize(plan)
                            .map_err(|e| DistributedError::new(e.code, e.message.clone()))?;
                    }
                }
                let promoted = if let Some(i) = stage.promote_from {
                    let eid = ids[i];
                    let limit = env
                        .config
                        .aqe_broadcast_join_threshold_bytes
                        .min(env.replication_budget());
                    let small = limit > 0
                        && env
                            .stages
                            .completed_exchanges
                            .lock()
                            .get(&eid)
                            .is_some_and(|ce| {
                                let build_est = ce
                                    .total_bytes
                                    .saturating_add(ce.total_rows.saturating_mul(20));
                                let probe_bytes =
                                    crate::planner::cardinality::estimated_filter_rows(
                                        &plan,
                                        env.stages.catalog,
                                    )
                                    .map(|rows| {
                                        (rows * plan.schema().nominal_row_bytes() as f64).ceil()
                                            as u64
                                    });
                                build_est <= limit
                                    && aqe_broadcast_worthwhile(
                                        ce.total_bytes,
                                        build_est,
                                        limit,
                                        env.worker_addrs.len(),
                                        probe_bytes,
                                    )
                            });
                    if small {
                        super::aqe::promote_exchange_to_broadcast(eid, env)?;
                        env.stages.replicated.lock().insert(eid);
                        layouts.promoted(eid);
                        env.stages.aqe.lock().broadcast_promotions += 1;
                    } else {
                        env.stages.aqe.lock().broadcast_declines += 1;
                    }
                    small
                } else {
                    false
                };
                if promoted {
                    return Ok(Output::Inline(plan));
                }
                let mut pipeline = stage.pipeline;
                let layout = layouts.check(&mut plan, &mut pipeline, env)?;
                layouts.publish(stage.exchange, &stage.partitioning, &plan, layout);
                if pipelines.contains(&stage.exchange) {
                    return Ok(Output::Pipeline(PipelineEdge {
                        plan,
                        partition: stage.partitioning,
                        exchange: stage.exchange,
                    }));
                }
                let filter_keys: Vec<(u32, bool)> = if publish {
                    stage
                        .key_slots
                        .iter()
                        .map(|k| (k.slot, k.want_membership))
                        .collect()
                } else {
                    Vec::new()
                };
                let keys = Coordinator::run_and_record_exchange(
                    &plan,
                    stage.exchange,
                    stage.partitioning,
                    &filter_keys,
                    pipeline,
                    pushes.get(&stage.exchange).copied(),
                    env,
                )?;
                if can_retire {
                    let parents: Vec<_> = stage
                        .inputs
                        .data
                        .iter()
                        .copied()
                        .filter(|&i| exclusive[i])
                        .map(|i| ids[i])
                        .collect();
                    env.roster.retire_inputs(env, stage.exchange, &parents);
                }
                Ok(if !filter_keys.is_empty() {
                    Output::Filters(keys.into_iter().map(|(s, k)| (s, k.into())).collect())
                } else {
                    Output::Materialized
                })
            },
            &|| {
                super::broadcast_job_control(
                    &env.roster.opened(),
                    &WireMessage::CancelJob { job_id: env.job_id },
                );
            },
        )?;
        inputs.prepare(&mut root, &outputs, &inline, env.stages.catalog);
        let mut pipeline = outputs.into_iter().find_map(|out| match out {
            Output::Pipeline(edge) => Some(edge),
            _ => None,
        });
        layouts.check(&mut root, &mut pipeline, env)?;
        Ok(ResolvedRoot {
            plan: root,
            pipeline,
        })
    }
}

const MAX_CONCURRENT_STAGES: usize = 8;

/// Derives the maximum number of concurrent heavy (full-width hash/round-robin) stages from
/// per-worker CPU cores so small workers avoid pool-queue thrashing while fat nodes keep enough
/// concurrency to overlap I/O and stragglers.
fn max_heavy_concurrent_stages(worker_cores: usize) -> usize {
    worker_cores.clamp(1, MAX_CONCURRENT_STAGES)
}

#[derive(Clone, Copy, Debug)]
struct StageScheduleMeta {
    is_lightweight: bool,
    has_filter_or_observe: bool,
    downstream_depth: usize,
    est_bytes: u64,
}

impl StageScheduleMeta {
    fn for_stage(
        stage: &StageSpec,
        downstream_depth: usize,
        catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    ) -> Self {
        let has_filter_or_observe = !stage.key_slots.is_empty() || stage.observed_limit.is_some();
        let is_lightweight = has_filter_or_observe
            || matches!(
                stage.partitioning,
                Partitioning::Broadcast | Partitioning::Single
            );
        let mut est_bytes = 0u64;
        stage.plan.visit(&mut |node| {
            if let PhysicalPlan::Scan { spec } = node
                && let Some(source) = catalog.get(&spec.table_name)
            {
                let bytes = source
                    .estimated_scan_input_bytes(spec.projection.as_deref(), &spec.filters)
                    .or_else(|| source.estimated_size_bytes())
                    .unwrap_or(0);
                est_bytes = est_bytes.saturating_add(bytes);
            }
        });
        Self {
            is_lightweight,
            has_filter_or_observe,
            downstream_depth,
            est_bytes,
        }
    }

    fn priority_key(self, stage_idx: usize) -> (bool, bool, usize, Reverse<u64>, Reverse<usize>) {
        (
            self.is_lightweight,
            self.has_filter_or_observe,
            self.downstream_depth,
            Reverse(self.est_bytes),
            Reverse(stage_idx),
        )
    }
}

fn select_next_ready(
    ready: &mut VecDeque<usize>,
    running_heavy: usize,
    max_heavy: usize,
    meta: &[StageScheduleMeta],
) -> Option<usize> {
    let best_pos = ready
        .iter()
        .enumerate()
        .filter(|&(_, &idx)| running_heavy < max_heavy || meta[idx].is_lightweight)
        .max_by_key(|&(_, &idx)| meta[idx].priority_key(idx))
        .map(|(pos, _)| pos)?;
    ready.remove(best_pos)
}

// ReleaseTrace uses one bit per stage in each dependency mask.
const _: () = assert!(MAX_STAGES <= u64::BITS as usize);

/// Record the edges actually released, including a reversed build decision.
/// An inlined or declined producer passes its prerequisites through to its
/// dependents. A deferred pipeline still has a physical dispatch of its own.
struct ReleaseTrace {
    exchanges: Vec<u64>,
    incoming: [u64; MAX_STAGES],
    dispatched: u64,
}

impl ReleaseTrace {
    fn finish(self, state: &StageExchanges<'_>) {
        let Some(tails) = &state.task_tails else {
            return;
        };
        let mut tails = tails.lock();
        for (i, &id) in self.exchanges.iter().enumerate() {
            if self.dispatched & (1 << i) != 0 {
                let parents = self
                    .exchanges
                    .iter()
                    .enumerate()
                    .filter_map(|(j, &parent)| (self.incoming[i] & (1 << j) != 0).then_some(parent))
                    .collect();
                tails.dependencies.insert(id, parents);
            }
        }
    }
}

impl StageDag {
    fn run(
        self,
        state: &StageExchanges<'_>,
        inline: &HashMap<u64, usize>,
        max_heavy: usize,
        observe: &impl Fn(&StageSpec, &[Output]) -> bool,
        work: &(impl Fn(StageSpec, bool) -> Result<Output, DistributedError> + Sync),
        abort: &(impl Fn() + Sync),
    ) -> Result<Vec<Output>, DistributedError> {
        if self.stages.is_empty() {
            return Ok(Vec::new());
        }
        let max_heavy = max_heavy.clamp(1, MAX_CONCURRENT_STAGES);
        let mut downstream = vec![Vec::new(); self.stages.len()];
        let mut pending = Vec::with_capacity(self.stages.len());
        let mut ready = VecDeque::new();
        for (i, stage) in self.stages.iter().enumerate() {
            let mut deps = stage.inputs.data.clone();
            deps.extend(stage.inputs.filter_edges.iter().map(|edge| edge.producer));
            deps.extend(stage.promote_from);
            deps.sort_unstable();
            deps.dedup();
            for &dep in &deps {
                debug_assert!(dep < i);
                let optional = self.stages[dep].observed_limit.is_some()
                    && stage.promote_from != Some(dep)
                    && !stage.inputs.data.contains(&dep);
                downstream[dep].push((i, optional));
            }
            pending.push(deps.len());
            if deps.is_empty() {
                ready.push_back(i);
            }
        }
        let mut downstream_depth = vec![0usize; self.stages.len()];
        for i in (0..self.stages.len()).rev() {
            let mut best = 0usize;
            for &(child, _) in &downstream[i] {
                best = best.max(downstream_depth[child].saturating_add(1));
            }
            downstream_depth[i] = best;
        }
        let mut meta: Vec<StageScheduleMeta> = self
            .stages
            .iter()
            .enumerate()
            .map(|(i, stage)| {
                StageScheduleMeta::for_stage(stage, downstream_depth[i], state.catalog)
            })
            .collect();
        // One dispatcher owns all pending fragments and completed outputs.
        // Workers take their fragments by value and publish one terminal result.
        let mut trace =
            (state.task_tails.is_some() && self.stages.len() <= MAX_STAGES).then(|| ReleaseTrace {
                exchanges: self.stages.iter().map(|stage| stage.exchange).collect(),
                incoming: [0; MAX_STAGES],
                dispatched: 0,
            });
        let mut outputs = Vec::from_iter((0..self.stages.len()).map(|_| Output::Materialized));
        let mut stages: Vec<_> = self.stages.into_iter().map(Some).collect();
        // The first failure stops sibling stages on the workers at once. Without it, the
        // dispatcher would join every running stage before reporting the error, so a query
        // whose cheap stage fails would still wait for its most expensive sibling.
        let fail = |error| {
            let (recorded, first) = state.record_first_failure(error);
            if first {
                abort();
            }
            recorded
        };
        let execute = |stage, enabled| {
            state.check_aborted()?;
            work(stage, enabled).map_err(fail)
        };
        let result = std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let mut running = 0usize;
            let mut running_heavy = 0usize;
            let mut release = |i: usize,
                               output: Option<&Output>,
                               after: Option<usize>,
                               ready: &mut VecDeque<usize>| {
                let early = output.is_none();
                let released = trace.as_mut().map(|t| {
                    if matches!(output, None | Some(Output::Inline(_))) {
                        t.incoming[i]
                    } else {
                        t.dispatched |= 1 << i;
                        1 << i
                    }
                });
                downstream[i].retain(|&(child, optional)| {
                    if early && !optional {
                        return true;
                    }
                    if let (Some(t), Some(bits)) = (&mut trace, released) {
                        t.incoming[child] |= bits;
                    }
                    pending[child] -= 1;
                    if pending[child] == 0 {
                        ready.push_back(child);
                    }
                    false
                });
                if let Some(build) = after {
                    // Forward filter edges have been released. Wait for the right
                    // build's commitment before pricing broadcast of that build.
                    pending[i] += 1;
                    downstream[build].push((i, false));
                }
            };
            while !ready.is_empty() || running > 0 {
                while running < MAX_CONCURRENT_STAGES {
                    let Some(i) = select_next_ready(&mut ready, running_heavy, max_heavy, &meta)
                    else {
                        break;
                    };
                    state.check_aborted()?;
                    let mut stage = stages[i].take().expect("one dispatch per stage");
                    let enabled = observe(&stage, &outputs);
                    if !enabled {
                        let fallback = stage.on_decline.take();
                        release(i, None, fallback.as_ref().map(|f| f.build), &mut ready);
                        if let Some(fallback) = fallback {
                            let build = stages[fallback.build]
                                .as_mut()
                                .expect("right build awaits left decision");
                            build.key_slots = fallback.keys;
                            meta[fallback.build].has_filter_or_observe =
                                !build.key_slots.is_empty() || build.observed_limit.is_some();
                            meta[fallback.build].is_lightweight = meta[fallback.build]
                                .has_filter_or_observe
                                || matches!(
                                    build.partitioning,
                                    Partitioning::Broadcast | Partitioning::Single
                                );
                            stage.observed_limit = None;
                            stage.key_slots.clear();
                            stage.promote_from = fallback.promote.then_some(fallback.build);
                            stage.inputs.filter_edges.extend(fallback.filters);
                            meta[i].has_filter_or_observe = false;
                            meta[i].is_lightweight = matches!(
                                stage.partitioning,
                                Partitioning::Broadcast | Partitioning::Single
                            );
                            stages[i] = Some(stage);
                            continue;
                        }
                    }
                    if let Some(source) = stage.pipeline_source {
                        let Output::Pipeline(edge) = std::mem::take(&mut outputs[source]) else {
                            unreachable!("exclusive pipeline source");
                        };
                        stage.pipeline = Some(edge);
                    }
                    stage
                        .inputs
                        .prepare(&mut stage.plan, &outputs, inline, state.catalog);
                    if ready.is_empty() && running == 0 {
                        outputs[i] = execute(stage, enabled)?;
                        release(i, Some(&outputs[i]), None, &mut ready);
                        continue;
                    }
                    let is_heavy = !meta[i].is_lightweight;
                    let tx = tx.clone();
                    let execute = &execute;
                    spawn_rpc(scope, move || {
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            execute(stage, enabled)
                        }))
                        .unwrap_or_else(|_| {
                            Err(fail(DistributedError::internal("Stage task panicked")))
                        });
                        let _ = tx.send((i, is_heavy, result));
                    });
                    running += 1;
                    if is_heavy {
                        running_heavy += 1;
                    }
                }
                if running > 0 {
                    let (i, was_heavy, result) = rx.recv().expect("stage completion");
                    running -= 1;
                    if was_heavy {
                        running_heavy -= 1;
                    }
                    outputs[i] = result?;
                    release(i, Some(&outputs[i]), None, &mut ready);
                }
            }
            Ok(outputs)
        });
        if let Some(trace) = trace {
            trace.finish(state);
        }
        result
    }
}

/// Checks whether replicating a completed hash exchange to all workers is
/// cheaper than hash-repartitioning the probe stage. Tiny builds (at most
/// `limit / 8`) always promote to eliminate the probe exchange barrier;
/// larger builds must not exceed the estimated probe volume in fan-out wire
/// traffic (`build_wire_bytes * (workers - 1) <= probe_bytes`).
fn aqe_broadcast_worthwhile(
    build_wire_bytes: u64,
    build_est_bytes: u64,
    limit: u64,
    workers: usize,
    probe_bytes: Option<u64>,
) -> bool {
    if workers <= 1 || build_est_bytes <= limit / 8 {
        return true;
    }
    let bcast_transfer = build_wire_bytes.saturating_mul((workers - 1) as u64);
    let Some(probe_bytes) = probe_bytes else {
        return true;
    };
    bcast_transfer <= probe_bytes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aqe_broadcast_worthwhile_guards_medium_build_fanout_against_probe() {
        let limit = 32 * 1024 * 1024;
        // Tiny builds (<= limit / 8) always promote to eliminate the probe exchange barrier.
        assert!(aqe_broadcast_worthwhile(
            512 * 1024,
            1024 * 1024,
            limit,
            8,
            Some(2 * 1024 * 1024)
        ));
        // A 13 MiB build fanned out across 8 workers (91 MiB wire) must not promote
        // over a 32 MiB probe, whereas 2 workers (13 MiB <= 32 MiB) or a 256 MiB probe does.
        let build_wire = 13 * 1024 * 1024;
        let build_est = 20 * 1024 * 1024;
        assert!(!aqe_broadcast_worthwhile(
            build_wire,
            build_est,
            limit,
            8,
            Some(32 * 1024 * 1024)
        ));
        assert!(aqe_broadcast_worthwhile(
            build_wire,
            build_est,
            limit,
            2,
            Some(32 * 1024 * 1024)
        ));
        assert!(aqe_broadcast_worthwhile(
            build_wire,
            build_est,
            limit,
            8,
            Some(256 * 1024 * 1024)
        ));
        assert!(aqe_broadcast_worthwhile(
            build_wire,
            build_est,
            limit,
            1,
            Some(1024)
        ));
        assert!(aqe_broadcast_worthwhile(
            build_wire, build_est, limit, 8, None
        ));
    }

    fn empty_stage(exchange: u64) -> StageSpec {
        StageSpec {
            witness: None,
            exchange,
            plan: PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: Default::default(),
            },
            partitioning: Partitioning::Single,
            inputs: Default::default(),
            pipeline_source: None,
            pipeline: None,
            key_slots: Vec::new(),
            observed_limit: None,
            promote_from: None,
            on_decline: None,
        }
    }

    #[test]
    fn only_multi_input_joins_block_short_push_under_a_projection() {
        let source = |exchange_id| PhysicalPlan::ExchangeSource {
            has_filter_or_reduction: false,
            estimated_base_rows: None,
            exchange_id,
            schema: Default::default(),
        };
        let plan = PhysicalPlan::Project {
            exprs: vec![],
            schema: Default::default(),
            input: Box::new(PhysicalPlan::HashJoin {
                build_side: crate::planner::BuildSide::Right,
                left: Box::new(source(1)),
                right: Box::new(source(2)),
                join_type: goose_ir::JoinType::Inner,
                on: vec![],
                null_equals_null: vec![],
                filter: None,
                schema: Default::default(),
                output_projection: None,
            }),
        };
        let mut inputs = Inputs::default();
        inputs.data.push(0);
        assert!(!inputs.blocks_short_push(&plan));
        inputs.data.push(1);
        assert!(inputs.blocks_short_push(&plan));
        assert!(!inputs.blocks_short_push(&PhysicalPlan::Union {
            inputs: vec![source(1), source(2)],
            schema: Default::default(),
        }));
    }

    #[test]
    fn retirement_needs_one_reader_and_no_alternate_or_live_dependency() {
        let mut graph = StageDag {
            stages: (1..=7).map(empty_stage).collect(),
            ..Default::default()
        };
        graph.stages[1].exchange |= SHARED_EXCHANGE;
        graph.stages[2].pipeline_source = Some(3);
        graph.stages[5].promote_from = Some(4);
        graph.stages[6].inputs.data = vec![0, 1, 2, 3, 4, 5];
        let root = Inputs {
            data: vec![0, 6],
            ..Default::default()
        };
        let uses = graph.data_uses(&root);
        assert_eq!(uses, [2, 1, 1, 1, 1, 1, 1]);
        assert_eq!(
            graph.retirement_candidates(&uses, &[4].into()),
            [false, false, false, false, false, true, true]
        );
    }

    #[test]
    fn release_trace_follows_filter_decline_and_inlined_build() {
        let mut stages: Vec<_> = (10..14).map(empty_stage).collect();
        stages[1].inputs.data.push(0);
        stages[1].observed_limit = Some(1.);
        stages[1].on_decline = Some(Alternate {
            build: 2,
            keys: vec![],
            promote: true,
            filters: vec![],
        });
        stages[2].inputs.filter_edges.push(FilterEdge {
            producer: 1,
            producer_slot: 0,
            scan: 0,
            column: 0,
            kind: FilterKind::Equality,
        });
        stages[3].inputs.data.push(1);
        let catalog = HashMap::new();
        let state = StageExchanges::new(&catalog, None);
        StageDag {
            stages,
            ..Default::default()
        }
        .run(
            &state,
            &HashMap::new(),
            2,
            &|stage, _| stage.observed_limit.is_none(),
            &|stage, _| {
                Ok(if stage.exchange == 11 {
                    Output::Inline(stage.plan)
                } else {
                    Output::Materialized
                })
            },
            &|| {},
        )
        .unwrap();
        let trace = state.task_tails.unwrap().into_inner();
        assert_eq!(trace.dependencies[&12], [10]);
        assert_eq!(trace.dependencies[&13], [10, 12]);
        assert!(!trace.dependencies.contains_key(&11));
    }

    #[test]
    fn alternate_build_keeps_its_committed_filter_boundary() {
        let mut graph = StageDag {
            stages: (0..3).map(empty_stage).collect(),
            ..Default::default()
        };
        graph.stages[1].on_decline = Some(Alternate {
            build: 0,
            keys: vec![FilterKeySpec {
                slot: 2,
                want_membership: true,
            }],
            promote: true,
            filters: vec![],
        });
        assert_eq!(graph.pipeline_candidates(), [false, false, true]);
        graph.stages[1].on_decline = None;
        graph.stages[1].promote_from = Some(2);
        assert_eq!(graph.pipeline_candidates(), [true, false, false]);
    }

    #[test]
    fn max_heavy_concurrent_stages_scales_with_worker_cores_and_clamps() {
        assert_eq!(max_heavy_concurrent_stages(0), 1);
        assert_eq!(max_heavy_concurrent_stages(1), 1);
        assert_eq!(max_heavy_concurrent_stages(2), 2);
        assert_eq!(max_heavy_concurrent_stages(4), 4);
        assert_eq!(max_heavy_concurrent_stages(8), 8);
        assert_eq!(max_heavy_concurrent_stages(32), MAX_CONCURRENT_STAGES);
    }

    #[test]
    fn select_next_ready_prioritizes_lightweight_filter_then_critical_path_and_smallest_bytes() {
        let meta = vec![
            // 0: heavy, depth 1, large
            StageScheduleMeta {
                is_lightweight: false,
                has_filter_or_observe: false,
                downstream_depth: 1,
                est_bytes: 100 << 20,
            },
            // 1: heavy, depth 3, large (deeper critical path than 0)
            StageScheduleMeta {
                is_lightweight: false,
                has_filter_or_observe: false,
                downstream_depth: 3,
                est_bytes: 100 << 20,
            },
            // 2: heavy, depth 1, small (smaller than 0 at same depth)
            StageScheduleMeta {
                is_lightweight: false,
                has_filter_or_observe: false,
                downstream_depth: 1,
                est_bytes: 10 << 20,
            },
            // 3: lightweight broadcast, no filter
            StageScheduleMeta {
                is_lightweight: true,
                has_filter_or_observe: false,
                downstream_depth: 1,
                est_bytes: 2 << 20,
            },
            // 4: lightweight filter producer (highest priority)
            StageScheduleMeta {
                is_lightweight: true,
                has_filter_or_observe: true,
                downstream_depth: 0,
                est_bytes: 5 << 20,
            },
        ];
        let mut ready: VecDeque<usize> = vec![0, 1, 2, 3, 4].into();
        let mut order = Vec::new();
        while let Some(idx) = select_next_ready(&mut ready, 0, 2, &meta) {
            order.push(idx);
        }
        assert_eq!(order, vec![4, 3, 1, 2, 0]);

        // When running_heavy == max_heavy, only lightweight stages are admitted.
        let mut saturated: VecDeque<usize> = vec![0, 1, 3].into();
        assert_eq!(select_next_ready(&mut saturated, 2, 2, &meta), Some(3));
        assert_eq!(select_next_ready(&mut saturated, 2, 2, &meta), None);
        assert_eq!(saturated.len(), 2);
    }

    #[test]
    fn stage_dag_enforces_heavy_cap_allows_lightweight_overlap_and_never_deadlocks() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;
        use std::time::Duration;

        let make_stage = |exchange, partitioning, data: Vec<usize>| StageSpec {
            witness: None,
            exchange,
            plan: PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: Default::default(),
            },
            partitioning,
            inputs: Inputs {
                data,
                ..Default::default()
            },
            pipeline_source: None,
            pipeline: None,
            key_slots: Vec::new(),
            observed_limit: None,
            promote_from: None,
            on_decline: None,
        };

        for max_heavy in [1usize, 2usize] {
            // 5 independent heavy Hash stages + 2 lightweight Broadcast stages -> 1 terminal join.
            let stages = vec![
                make_stage(1, Partitioning::RoundRobin(8), vec![]),
                make_stage(2, Partitioning::RoundRobin(8), vec![]),
                make_stage(3, Partitioning::RoundRobin(8), vec![]),
                make_stage(4, Partitioning::RoundRobin(8), vec![]),
                make_stage(5, Partitioning::RoundRobin(8), vec![]),
                make_stage(6, Partitioning::Broadcast, vec![]),
                make_stage(7, Partitioning::Broadcast, vec![]),
                make_stage(8, Partitioning::Single, vec![0, 1, 2, 3, 4, 5, 6]),
            ];
            let graph = StageDag {
                stages,
                ..Default::default()
            };
            let catalog = HashMap::new();
            let state = StageExchanges::new(&catalog, None);
            let cur_heavy = Arc::new(AtomicUsize::new(0));
            let peak_heavy = Arc::new(AtomicUsize::new(0));
            let completed = Arc::new(AtomicUsize::new(0));

            let outputs = graph
                .run(
                    &state,
                    &HashMap::new(),
                    max_heavy,
                    &|_, _| true,
                    &|stage, _| {
                        let is_heavy = !matches!(
                            stage.partitioning,
                            Partitioning::Broadcast | Partitioning::Single
                        );
                        if is_heavy {
                            let active = cur_heavy.fetch_add(1, Ordering::SeqCst) + 1;
                            peak_heavy.fetch_max(active, Ordering::SeqCst);
                            std::thread::sleep(Duration::from_millis(15));
                            cur_heavy.fetch_sub(1, Ordering::SeqCst);
                        } else {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        completed.fetch_add(1, Ordering::SeqCst);
                        Ok(Output::Materialized)
                    },
                    &|| {},
                )
                .unwrap();

            assert_eq!(outputs.len(), 8);
            assert_eq!(completed.load(Ordering::SeqCst), 8);
            assert!(
                peak_heavy.load(Ordering::SeqCst) <= max_heavy,
                "peak concurrent heavy stages {} exceeded max_heavy={max_heavy}",
                peak_heavy.load(Ordering::SeqCst)
            );
            assert_eq!(cur_heavy.load(Ordering::SeqCst), 0);
        }
    }
}
