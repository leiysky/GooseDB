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

//! Fuse a rank-compatible grouped extremum and its TopN at the pipeline sink.
//! A discarded group can re-enter on any later row that beats the cutoff.
//! The same invariant allows independent driver prefixes to merge exactly.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::hash::TableMap;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::bare_column_index;
use super::run_streaming_pipeline;
use super::ExecutionContext;
use super::GlobalSinkResult;
use super::PipelineSinkKind;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::ProfileOperatorKind;

#[derive(Clone, Copy)]
pub(super) struct Spec {
    group: usize,
    value: usize,
    minimum: bool,
    fetch: usize,
}

pub(super) struct GroupedTopK<'a> {
    plan: &'a PhysicalPlan,
    source: &'a PhysicalPlan,
    spec: Spec,
    output: Schema,
    projection: Vec<usize>,
}

impl<'a> GroupedTopK<'a> {
    pub(super) fn plan(
        plan: &'a PhysicalPlan,
        input: &'a PhysicalPlan,
        sorts: &[SortExpr],
        fetch: usize,
        ctx: &ExecutionContext<'_>,
    ) -> Option<Self> {
        let [sort] = sorts else { return None };
        let (agg, project) = match input {
            PhysicalPlan::Project {
                input,
                exprs,
                schema,
            } => (input.as_ref(), Some((exprs, schema))),
            other => (other, None),
        };
        let PhysicalPlan::HashAgg {
            input: source,
            group_exprs,
            aggr_exprs,
            mode: HashAggMode::Single,
            default_groups,
            schema,
            ..
        } = agg
        else {
            return None;
        };
        let output = project.map_or(schema, |(_, schema)| schema);
        let sort_index = bare_column_index(&sort.expr, output)?;
        let projection = match project {
            Some((exprs, _)) => exprs
                .iter()
                .map(|e| bare_column_index(e, schema))
                .collect::<Option<Vec<_>>>()?,
            None => (0..output.len()).collect(),
        };
        let ([group], [aggregate]) = (group_exprs.as_slice(), aggr_exprs.as_slice()) else {
            return None;
        };
        let aggregate = match aggregate {
            Expr::Alias { expr, .. } => expr.as_ref(),
            other => other,
        };
        let Expr::Aggregate {
            func,
            args,
            distinct: false,
            filter: None,
            order_by,
            ..
        } = aggregate
        else {
            return None;
        };
        let [value] = args.as_slice() else {
            return None;
        };
        if !matches!(
            (func, sort.asc),
            (AggFunc::Max, false) | (AggFunc::Min, true)
        ) || fetch == 0
            || !order_by.is_empty()
            || !default_groups.is_empty()
            || schema.len() != 2
            || projection.get(sort_index) != Some(&1)
            || !schema.fields.iter().all(|f| {
                f.data_type.is_integer()
                    || matches!(f.data_type, DataType::Date32 | DataType::TimestampMicros)
            })
        {
            return None;
        }
        let source_schema = source.schema();
        let group = bare_column_index(group, &source_schema)?;
        let value = bare_column_index(value, &source_schema)?;
        if sort.nulls_first && source_schema.fields[value].nullable {
            return None;
        }
        // Keep ordinary aggregation/spill when the full prefix could crowd out the scan
        // or when source statistics already prove the group count fits in the prefix.
        if let PhysicalPlan::Scan { spec } = source.as_ref() {
            let source = ctx.catalog.get(&spec.table_name)?;
            if source
                .estimated_distinct_count(&source_schema.fields[group].name)
                .is_some_and(|groups| groups <= fetch as u64)
            {
                return None;
            }
        }
        let state_bytes =
            capacity_bytes(fetch.checked_mul(2)?).checked_mul(ctx.config.num_drivers.max(1))?;
        if ctx
            .memory_pool
            .as_ref()
            .is_some_and(|p| state_bytes > p.available_bytes() / 2)
        {
            return None;
        }
        Some(Self {
            plan,
            source,
            output: output.clone(),
            projection,
            spec: Spec {
                group,
                value,
                minimum: sort.asc,
                fetch,
            },
        })
    }

    pub(super) fn execute(
        self,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
        let start = Instant::now();
        let pipe =
            run_streaming_pipeline(self.source, PipelineSinkKind::GroupedTopK(self.spec), ctx)?;
        let GlobalSinkResult::GroupedTopK(mut states) = pipe.sink_result else {
            unreachable!()
        };
        let mut merged = states
            .pop()
            .unwrap_or_else(|| Candidates::new(self.spec, ctx));
        for state in states {
            for (i, (key, rank)) in state.groups.into_iter().enumerate() {
                if i.is_multiple_of(ctx.config.batch_size.max(1)) {
                    ctx.check_cancelled()?;
                }
                merged.offer(key, rank)?;
            }
        }
        ctx.check_cancelled()?;
        merged.prune();
        merged.ranked.sort_unstable_by(|a, b| b.cmp(a));
        let count = merged.ranked.len();
        let source = self.source.schema();
        let types = [self.spec.group, self.spec.value].map(|i| &source.fields[i].data_type);
        let output = Arc::new(self.output);
        let metrics = OperatorMetrics::new_arc();
        ctx.register_flow_plan(self.plan, &metrics);
        metrics.add_rows_in(pipe.profile.metrics.rows_out);
        metrics.add_batches_in(pipe.profile.metrics.batches_out);
        let mut buffer = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            Arc::clone(&metrics),
            "GroupedTopKExec output",
        );
        for rows in merged.ranked.chunks(ctx.config.batch_size.max(1)) {
            ctx.check_cancelled()?;
            let mut cols = Vec::with_capacity(2);
            for (position, ty) in types.iter().enumerate() {
                let scalars = rows
                    .iter()
                    .map(|&(rank, key)| {
                        decode(
                            if position == 0 {
                                key
                            } else {
                                orient(rank, self.spec.minimum)
                            },
                            ty,
                        )
                    })
                    .collect::<exn::Result<Vec<_>, ExecError>>()?;
                cols.push(Arc::new(
                    Vector::from_scalars(ty, &scalars).map_err(ExecError::from_vector)?,
                ));
            }
            let columns = self
                .projection
                .iter()
                .map(|&i| Arc::clone(&cols[i]))
                .collect();
            buffer.push(
                RowVector::new_with_rows(Arc::clone(&output), columns, rows.len())
                    .map_err(ExecError::from_vector)?,
            )?;
            metrics.add_batches_out(1);
        }
        metrics.add_rows_out(count as u64);
        let stream = buffer.finish()?;
        metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        Ok((
            stream,
            ExecutionProfileNode {
                kind: ProfileOperatorKind::TopN,
                operator: format!("GroupedTopKExec (fetch={})", self.spec.fetch),
                metrics: metrics.snapshot(),
                rf_meta: Default::default(),
                children: vec![pipe.profile],
            },
        ))
    }
}

/// Merge every contribution to a group before it competes for the result prefix.
/// Consume merged partitions a batch at a time instead of retaining their complete output.
pub(super) fn rank_complete_groups(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    sorts: &[SortExpr],
    fetch: usize,
    ctx: &ExecutionContext<'_>,
) -> Option<exn::Result<(BatchStream, ExecutionProfileNode), ExecError>> {
    if fetch == 0 {
        return None;
    }
    let (aggregate, project) = match input {
        PhysicalPlan::Project { input, exprs, .. } => (input.as_ref(), Some(exprs)),
        other => (other, None),
    };
    let PhysicalPlan::HashAgg {
        input: source,
        group_exprs,
        aggr_exprs,
        mode: HashAggMode::Single,
        default_groups,
        schema,
        ..
    } = aggregate
    else {
        return None;
    };
    let mut leaf = source.as_ref();
    while let PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } = leaf {
        leaf = input;
    }
    // Join-fed groups may recover verified build attributes after ranking.
    if group_exprs.is_empty()
        || !default_groups.is_empty()
        || !matches!(
            leaf,
            PhysicalPlan::Scan { .. } | PhysicalPlan::Values { .. }
        )
    {
        return None;
    }
    let supported = |e: &Expr| {
        let e = match e {
            Expr::Alias { expr, .. } => expr.as_ref(),
            _ => e,
        };
        matches!(e, Expr::Aggregate { func: AggFunc::Count | AggFunc::Sum, distinct: false, filter: None, order_by, .. } if order_by.is_empty())
    };
    if !aggr_exprs.iter().all(supported) {
        return None;
    }
    let projection = match project {
        Some(exprs) => exprs
            .iter()
            .map(|expr| bare_column_index(expr, schema))
            .collect::<Option<Vec<_>>>()?,
        None => (0..schema.len()).collect(),
    };
    let output = Arc::new(input.schema());
    if !sorts
        .iter()
        .all(|s| bare_column_index(&s.expr, &output).is_some())
    {
        return None;
    }
    Some((|| {
        use crate::operators::hash_agg::HashAggExec;
        let metrics = OperatorMetrics::new_arc();
        let aggregate_metrics = OperatorMetrics::new_arc();
        ctx.register_flow_plan(plan, &metrics);
        ctx.register_flow_plan(aggregate, &aggregate_metrics);
        let config = ctx.config;
        let mut exec = HashAggExec::new(
            group_exprs.clone(),
            aggr_exprs,
            &source.schema(),
            HashAggMode::Single,
            Arc::new(schema.clone()),
            config.aggregate_partitions(),
            aggregate_metrics.clone(),
        )?
        .with_memory_pool(ctx.memory_pool.as_ref());
        super::grouping::configure_parallel_groups(&mut exec, &source.schema(), ctx);
        let exec = Arc::new(exec);
        let spill = super::grouping::aggregate_spill_coordinator(&exec, ctx);
        let start = Instant::now();
        let pipe = run_streaming_pipeline(
            source,
            PipelineSinkKind::HashAgg(exec.clone(), spill.clone()),
            ctx,
        )?;
        let GlobalSinkResult::AggStates(parts) = pipe.sink_result else {
            unreachable!()
        };
        let order = Arc::new(sorts.to_vec());
        let make_heap = || super::pipeline::topn_state(fetch, &output, &order, &metrics, ctx);
        let heaps = parking_lot::Mutex::new(vec![make_heap()]);
        // Completed radix partitions are independent. The union of their
        // local prefixes contains the global K. Keep one heap under a cap.
        let parallel = config.num_drivers > 1
            && ctx
                .memory_pool
                .as_ref()
                .is_none_or(|pool| !pool.is_bounded());
        let coordinated = spill.filter(|s| s.handles_finalization(&parts));
        let consume = |batch: RowVector| {
            ctx.check_cancelled()?;
            let columns = projection
                .iter()
                .map(|&i| batch.columns[i].clone())
                .collect();
            let projected = RowVector::new_with_rows(output.clone(), columns, batch.num_rows)
                .map_err(ExecError::from_vector)?;
            metrics.add_rows_in(projected.num_rows as u64);
            metrics.add_batches_in(1);
            if coordinated.is_none() {
                aggregate_metrics.add_rows_out(projected.num_rows as u64);
                aggregate_metrics.add_batches_out(1);
            }
            if parallel {
                let mut heap = heaps.lock().pop().unwrap_or_else(make_heap);
                heap.ingest(&projected)?;
                heaps.lock().push(heap);
            } else {
                heaps.lock()[0].ingest(&projected)?;
            }
            Ok(None)
        };
        if let Some(spill) = &coordinated {
            spill.finalize(
                parts,
                Some(&consume),
                ctx.memory_pool.clone(),
                ctx.effective_cancelled(),
                ctx.parent_cancelled,
            )?;
        } else {
            let (states, reservations): (Vec<_>, Vec<_>) = parts.into_iter().unzip();
            exec.finalize_with_sink(
                states,
                config.num_drivers,
                config.batch_size,
                Some(&consume),
            )?;
            drop(reservations);
        }
        let stream = super::merge_topn_states(
            heaps.into_inner(),
            super::FinishSortParams {
                schema: output,
                sort_exprs: sorts,
                batch_size: config.batch_size,
                drivers: config.num_drivers,
                skip: 0,
                fetch: Some(fetch),
                memory_pool: ctx.memory_pool.clone(),
                spill_runtime: ctx.spill_runtime.clone(),
                cancelled: ctx.effective_cancelled(),
                parent_cancelled: ctx.parent_cancelled,
                metrics: &metrics,
            },
        )?;
        metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        Ok((
            stream,
            ExecutionProfileNode {
                kind: ProfileOperatorKind::TopN,
                operator: format!("GroupedTopKExec (complete groups, fetch={fetch})"),
                metrics: metrics.snapshot(),
                rf_meta: Default::default(),
                children: vec![ExecutionProfileNode {
                    kind: ProfileOperatorKind::HashAgg(crate::ProfileHashAggMode::Single),
                    operator: "HashAggExec (Single)".into(),
                    metrics: aggregate_metrics.snapshot(),
                    rf_meta: Default::default(),
                    children: vec![pipe.profile],
                }],
            },
        ))
    })())
}

// All supported non-null fields fit in an unsigned or signed 64-bit word.
// A widened representation leaves a distinct bottom element even after reversing MIN.
const NULL: i128 = i128::MIN;

fn orient(n: i128, minimum: bool) -> i128 {
    if minimum && n != NULL {
        !n
    } else {
        n
    }
}

fn decode(n: i128, ty: &DataType) -> exn::Result<ScalarValue, ExecError> {
    if n == NULL {
        return Ok(ScalarValue::Null(ty.clone()));
    }
    Ok(match ty {
        DataType::Date32 => ScalarValue::Date32(n as i32),
        DataType::TimestampMicros => ScalarValue::TimestampMicros(n as i64),
        _ => ScalarValue::from_integer(n, ty).map_err(ExecError::from)?,
    })
}

fn read(vector: &Vector, row: usize) -> i128 {
    match vector.get_scalar(row) {
        ScalarValue::Date32(v) => i128::from(v),
        ScalarValue::TimestampMicros(v) => i128::from(v),
        v => v.as_integer().unwrap_or(NULL),
    }
}

fn capacity_bytes(count: usize) -> usize {
    // Hash table load factor and power-of-two rounding, control bytes, ranked scratch,
    // and transient capacity during a resize.
    count
        .max(4)
        .saturating_mul(4 * (size_of::<(i128, i128)>() + 1) + size_of::<(i128, i128)>())
        .saturating_add(64)
}

pub(super) struct Candidates {
    spec: Spec,
    groups: TableMap<i128, i128>,
    ranked: Vec<(i128, i128)>,
    cutoff: Option<(i128, i128)>,
    charged_capacity: usize,
    reservation: MemoryReservation,
}

impl Candidates {
    pub(super) fn new(spec: Spec, ctx: &ExecutionContext<'_>) -> Self {
        Self {
            spec,
            groups: TableMap::default(),
            ranked: Vec::new(),
            cutoff: None,
            charged_capacity: 0,
            reservation: MemoryReservation::new(ctx.memory_pool.clone(), "GroupedTopKExec"),
        }
    }

    fn offer(&mut self, key: i128, rank: i128) -> exn::Result<(), ExecError> {
        if self.cutoff.is_some_and(|cutoff| (rank, key) <= cutoff) {
            return Ok(());
        }
        if let Some(best) = self.groups.get_mut(&key) {
            *best = (*best).max(rank);
            return Ok(());
        }
        if self.groups.len() == self.charged_capacity {
            let cap = (self.charged_capacity * 2).max(4).min(self.spec.fetch * 2);
            self.reservation.try_resize(capacity_bytes(cap))?;
            self.charged_capacity = cap;
            let additional = cap - self.groups.len();
            self.groups.reserve(additional);
        }
        self.groups.insert(key, rank);
        if self.groups.len() == self.spec.fetch * 2 {
            self.prune();
        }
        Ok(())
    }

    fn prune(&mut self) {
        self.ranked.clear();
        self.ranked
            .extend(self.groups.iter().map(|(&key, &rank)| (rank, key)));
        if self.ranked.len() > self.spec.fetch {
            let (_, cutoff, _) = self
                .ranked
                .select_nth_unstable_by(self.spec.fetch - 1, |a, b| b.cmp(a));
            let cutoff = *cutoff;
            self.ranked.truncate(self.spec.fetch);
            self.groups.retain(|&key, rank| (*rank, key) >= cutoff);
            self.cutoff = Some(cutoff);
        }
    }

    pub(super) fn ingest(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        let group = &*batch.columns[self.spec.group];
        let value = &*batch.columns[self.spec.value];
        let min = self.spec.minimum;
        if batch.num_rows == 0 {
            return Ok(());
        }
        // Read from the more promising end first. On time-ordered data this fills
        // the prefix before most rows in the batch. Both directions visit every row.
        let rank_at = |row| (orient(read(value, row), min), read(group, row));
        let reverse = batch.selection.is_none() && rank_at(0) < rank_at(batch.num_rows - 1);
        if let (
            Vector::Flat(FlatVector::Int64 {
                values: keys,
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values,
                nulls: None,
            }),
            None,
        ) = (group, value, &batch.selection)
        {
            let mut rows = keys.iter().zip(values.iter());
            let offer =
                |(&key, &v): (&i64, &i64)| self.offer(i128::from(key), orient(i128::from(v), min));
            if reverse {
                rows.rev().try_for_each(offer)
            } else {
                rows.try_for_each(offer)
            }
        } else {
            let offer = |i| {
                let rank = orient(read(value, i), min);
                if self.cutoff.is_some_and(|(cutoff, _)| rank < cutoff) {
                    return Ok(());
                }
                self.offer(read(group, i), rank)
            };
            if let Some(sel) = &batch.selection {
                sel.iter_selected().try_for_each(offer)
            } else if reverse {
                (0..batch.num_rows).rev().try_for_each(offer)
            } else {
                (0..batch.num_rows).try_for_each(offer)
            }
        }
    }
}
