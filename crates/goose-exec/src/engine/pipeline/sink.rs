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

//! Per-driver sinks and the merge of their results into one global sink result.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::SinkDriverWriter;
use parking_lot::Mutex;

use super::PipelineSinkKind;
use super::scheduling::run_driver_tasks;
use crate::engine::ExecutionContext;
use crate::engine::grouping::partial::DriverPartialAgg;
use crate::engine::grouping::sink::AggregateSink;
use crate::engine::steps::DriverSink;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::operators::sort::LocalSortState;
use crate::operators::sort::LocalTopNState;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

pub(in crate::engine) fn topn_state(
    fetch: usize,
    schema: &Arc<Schema>,
    exprs: &Arc<Vec<SortExpr>>,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> LocalTopNState {
    let fallback = ctx.spill_runtime.as_ref().map(|runtime| {
        LocalSortState::new(
            Arc::clone(schema),
            Arc::clone(exprs),
            ctx.config.batch_size,
            ctx.memory_pool.clone(),
            Some(Arc::clone(runtime)),
            Arc::clone(metrics),
        )
        .with_cancellation(ctx.shared_cancelled.clone())
    });
    LocalTopNState::new_with_pool(fetch, Arc::clone(exprs), ctx.memory_pool.clone())
        .with_fallback(fallback)
}

pub(super) fn build_driver_sink<'a>(
    sink_kind: &PipelineSinkKind<'a>,
    driver_id: usize,
    effective_drivers: usize,
    ctx: &ExecutionContext<'_>,
    source_metrics: &Arc<OperatorMetrics>,
) -> exn::Result<DriverSink<'a>, ExecError> {
    match sink_kind {
        PipelineSinkKind::Branch { push, .. } => Ok(DriverSink::Branch(*push, driver_id)),
        PipelineSinkKind::Collect | PipelineSinkKind::SpillBoundary => Ok(DriverSink::Collect(
            SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(source_metrics),
                "Result collection",
            )
            .split_budget(effective_drivers)
            .spill_output(matches!(sink_kind, PipelineSinkKind::SpillBoundary)),
        )),
        PipelineSinkKind::WindowInput(metrics, prefix) => Ok(DriverSink::WindowInput(
            SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(metrics),
                "WindowExec input",
            )
            .split_budget(effective_drivers),
            Arc::clone(metrics),
            prefix
                .as_ref()
                .map(crate::operators::window::RankPrefix::driver),
        )),
        PipelineSinkKind::Stream(stream) => Ok(DriverSink::Stream(stream.writer())),
        PipelineSinkKind::Pull(sink) => Ok(DriverSink::Pull(sink)),
        PipelineSinkKind::GracePull(sink) => {
            Ok(DriverSink::GracePull(sink, None, source_metrics.clone()))
        }
        PipelineSinkKind::Witness(index) => Ok(DriverSink::Witness(index)),
        PipelineSinkKind::HashAgg(exec, spill) => Ok(DriverSink::HashAgg(AggregateSink::new(
            exec.clone(),
            spill.clone(),
            ctx.memory_pool.clone(),
        ))),
        PipelineSinkKind::HashAggStreamingPartial(exec, target) => {
            Ok(DriverSink::HashAggStreamingPartial(Box::new(
                DriverPartialAgg::new(Arc::clone(exec), *target, effective_drivers, ctx),
            )))
        }
        PipelineSinkKind::GroupedTopK(spec) => Ok(DriverSink::GroupedTopK(
            crate::engine::grouped_topk::Candidates::new(*spec, ctx),
        )),
        PipelineSinkKind::TopN(fetch, schema, exprs, topn_metrics) => Ok(DriverSink::TopN(
            topn_state(*fetch, schema, exprs, topn_metrics, ctx),
            Arc::clone(topn_metrics),
        )),

        PipelineSinkKind::Sort(schema, exprs, sort_metrics) => Ok(DriverSink::Sort(
            LocalSortState::new(
                Arc::clone(schema),
                Arc::clone(exprs),
                ctx.config.batch_size,
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(sort_metrics),
            )
            .with_cancellation(ctx.shared_cancelled.clone()),
        )),
        PipelineSinkKind::SetInput(c, op) => Ok(DriverSink::SetInput(
            c.collector(effective_drivers),
            op.clone(),
        )),
        PipelineSinkKind::GraceBuild(collector) => {
            Ok(DriverSink::GraceBuild(Arc::clone(collector)))
        }
        PipelineSinkKind::GracePartition(writers) => {
            Ok(DriverSink::GracePartition(Arc::clone(writers)))
        }
        PipelineSinkKind::TableSink {
            runtime,
            spec,
            input_schema,
            staging_dir,
            worker_id,
            shared_writer,
            metrics,
        } => {
            if let Some(sw) = shared_writer {
                Ok(DriverSink::SharedTableSink(
                    Arc::clone(sw),
                    Arc::clone(metrics),
                ))
            } else {
                let mut writer = runtime
                    .open_driver_writer(spec, input_schema, staging_dir, *worker_id, driver_id)
                    .map_err(ExecError::from_io)?;
                crate::engine::configure_sink_writer(writer.as_mut(), ctx);
                Ok(DriverSink::TableSink(writer, Arc::clone(metrics)))
            }
        }
    }
}

pub(super) fn collect_global_sink_result(
    sink_kind: PipelineSinkKind,
    sinks: Vec<DriverSink>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<GlobalSinkResult, ExecError> {
    match sink_kind {
        PipelineSinkKind::Stream(_) => {
            for sink in sinks {
                if let DriverSink::Stream(w) = sink {
                    w.finish()?;
                }
            }
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::Pull(pull) | PipelineSinkKind::GracePull(pull) => {
            for sink in sinks {
                if let DriverSink::GracePull(_, Some(buffer), _) = sink {
                    let batches = buffer.finish()?;
                    while let Some(batch) = batches.next_batch()? {
                        ctx.check_cancelled()?;
                        pull.push(batch)?;
                    }
                }
            }
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::Witness(_) | PipelineSinkKind::Branch { .. } => {
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::Collect
        | PipelineSinkKind::SpillBoundary
        | PipelineSinkKind::WindowInput(..) => {
            let mut streams = Vec::with_capacity(sinks.len());
            for sink in sinks {
                if let DriverSink::Collect(buffer) | DriverSink::WindowInput(buffer, ..) = sink {
                    streams.push(buffer.finish()?);
                }
            }
            Ok(GlobalSinkResult::Batches(BatchStream::concat(streams)))
        }
        PipelineSinkKind::HashAgg(_, _) => {
            let mut states = Vec::with_capacity(sinks.len());
            for s in sinks {
                let DriverSink::HashAgg(agg) = s else {
                    unreachable!("hash aggregate has a dedicated driver sink")
                };
                states.push(agg.finish()?);
            }
            Ok(GlobalSinkResult::AggStates(states))
        }
        PipelineSinkKind::HashAggStreamingPartial(exec, _) => {
            let identity = exec.group_exprs.is_empty() && sinks.iter().all(|sink| {
                matches!(sink, DriverSink::HashAggStreamingPartial(agg) if agg.is_empty())
            });
            for (i, sink) in sinks.into_iter().enumerate() {
                let DriverSink::HashAggStreamingPartial(agg) = sink else {
                    unreachable!("streaming partial aggregate has a dedicated driver sink")
                };
                agg.finish(identity && i == 0, ctx)?;
            }
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::GroupedTopK(_) => {
            let states = sinks
                .into_iter()
                .map(|sink| match sink {
                    DriverSink::GroupedTopK(state) => state,
                    _ => unreachable!("grouped extrema have a dedicated driver sink"),
                })
                .collect();
            Ok(GlobalSinkResult::GroupedTopK(states))
        }
        PipelineSinkKind::TopN(..) => {
            let mut states = Vec::with_capacity(sinks.len());
            for s in sinks {
                if let DriverSink::TopN(st, _) = s {
                    states.push(st);
                }
            }
            Ok(GlobalSinkResult::TopNStates(states))
        }
        PipelineSinkKind::Sort(_, _, _) => {
            let mut states = Vec::with_capacity(sinks.len());
            for s in sinks {
                if let DriverSink::Sort(st) = s {
                    states.push(st);
                }
            }
            Ok(GlobalSinkResult::SortStates(states))
        }
        PipelineSinkKind::SetInput(..) => {
            let mut inputs = Vec::with_capacity(sinks.len());
            for sink in sinks {
                let DriverSink::SetInput(collector, _) = sink else {
                    unreachable!()
                };
                inputs.push(collector.finish()?);
            }
            Ok(GlobalSinkResult::SetInput(BatchStream::concat(inputs)))
        }
        PipelineSinkKind::GraceBuild(_) | PipelineSinkKind::GracePartition(_) => {
            Ok(GlobalSinkResult::Batches(BatchStream::default()))
        }
        PipelineSinkKind::TableSink {
            shared_writer,
            metrics,
            ..
        } => {
            let t_fin = Instant::now();
            let outcomes = if let Some(sw) = shared_writer {
                drop(sinks);
                let mutex = Arc::try_unwrap(sw).map_err(|_| {
                    ExecError::internal(
                        "Internal error: shared single-file sink writer still referenced",
                    )
                })?;
                let writer = mutex.into_inner();
                ctx.check_cancelled()?;
                vec![writer.finish().map_err(ExecError::from_io)?]
            } else {
                let writers: Vec<Box<dyn SinkDriverWriter>> = sinks
                    .into_iter()
                    .filter_map(|s| match s {
                        DriverSink::TableSink(w, _) => Some(w),
                        _ => None,
                    })
                    .collect();
                if writers.is_empty() {
                    Vec::new()
                } else {
                    let slots: Vec<Mutex<Option<Box<dyn SinkDriverWriter>>>> =
                        writers.into_iter().map(|w| Mutex::new(Some(w))).collect();
                    run_driver_tasks(slots.len(), "Missing sink finish outcome", |d| {
                        let w = slots[d].lock().take().expect("Missing sink writer");
                        ctx.check_cancelled()?;
                        w.finish().map_err(ExecError::from_io)
                    })?
                }
            };
            metrics.add_wall_ns(t_fin.elapsed().as_nanos() as u64);
            Ok(GlobalSinkResult::SinkOutcomes(outcomes))
        }
    }
}

/// Keep physical row identity when the query can observe which row received an
/// ordinal. If only the ordinals reach a permutation-invariant aggregate, every
/// assignment presents exactly the same input multiset 1..=N to that operator.
pub(super) fn needs_ordered_numbering(steps: &[StreamStep], sink: &PipelineSinkKind<'_>) -> bool {
    let Some(index) = steps
        .iter()
        .position(|step| matches!(step, StreamStep::RowNumbers { .. }))
    else {
        return false;
    };
    let [
        StreamStep::RowNumbers { schema, .. },
        StreamStep::Project { op, .. },
    ] = &steps[index..]
    else {
        return true;
    };
    let (PipelineSinkKind::HashAgg(exec, _) | PipelineSinkKind::HashAggStreamingPartial(exec, _)) =
        sink
    else {
        return true;
    };
    steps[..index]
        .iter()
        .any(|s| matches!(s, StreamStep::Limit { .. }))
        || !op.exprs.iter().all(|e| {
            crate::planner::filter_lineage::column_index(e, schema) == schema.len().checked_sub(1)
        })
        || !exec
            .agg_specs
            .iter()
            .all(|s| s.capabilities().order_insensitive_ordinal)
}
