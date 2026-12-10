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

//! Strategy selection for one grouping request.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::Schema;
use goose_ir::SortExpr;

use super::bare_column_index;
use super::deferred_keys::rank_before_recovery;
use super::deferred_keys::reconstruct_deferred_fd_batches;
use super::deferred_keys::try_defer_unique_join_group_keys;
use super::semi_filter::try_insert_group_semi_filter;
use super::standard::certified_single_int_group_domain;
use super::standard::configure_parallel_groups_with_domain;
use super::standard::execute_raw_spill_grouping;
use super::standard::execute_standard_grouping;
use super::standard::execute_streaming_distinct_grouping;
use super::standard::prepare_streaming_distinct_grouping;
use super::streaming::try_execute_streaming_child_grouping;
use super::unique_bypass::build_speculative_pruned_unique_input;
use super::unique_bypass::check_unique_final_agg_pipeline;
use super::unique_bypass::FinalAggUniqueBypass;
use super::GroupingOutput;
use super::GroupingRequest;
use crate::engine::pipeline::decompose_pipeline;
use crate::engine::pipeline::run_decomposed_pipeline;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::UnionSemiFilterSpec;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::ExecutionContext;
use crate::error::ExecError;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;

/// Trace a direct ORDER BY back through pure projections. No other expressions or
/// pipeline steps may bypass evaluation for rows removed from the prefix.
fn order_slots(steps: &[StreamStep], original: &Schema, order: &[SortExpr]) -> Option<Vec<usize>> {
    let mut source = original;
    let mut slots: Vec<_> = (0..original.len()).collect();
    for step in steps {
        let StreamStep::Project { op, .. } = step else {
            return None;
        };
        slots = op
            .exprs
            .iter()
            .map(|e| slots.get(bare_column_index(e, source)?).copied())
            .collect::<Option<_>>()?;
        source = &op.output_schema;
    }
    order
        .iter()
        .map(|s| slots.get(bare_column_index(&s.expr, source)?).copied())
        .collect()
}

fn into_owned_pipeline_source<'plan>(source: PipelineSource<'_>) -> Option<PipelineSource<'plan>> {
    match source {
        PipelineSource::Union(..) => None,
        PipelineSource::Grace { source, profile } => {
            Some(PipelineSource::Grace { source, profile })
        }
        PipelineSource::Table {
            scan_table,
            scan_pass,
            rf_meta,
            source,
            morsels,
            output_schema,
            metrics,
            name,
        } => Some(PipelineSource::Table {
            scan_table,
            scan_pass,
            rf_meta,
            source,
            morsels,
            output_schema,
            metrics,
            name,
        }),
        PipelineSource::ExchangeStream {
            exchange_id,
            stream,
            output_schema,
            metrics,
            name,
        } => Some(PipelineSource::ExchangeStream {
            exchange_id,
            stream,
            output_schema,
            metrics,
            name,
        }),
        PipelineSource::Materialized {
            profile_kind,
            rf_meta,
            batches,
            schema,
            metrics,
            preserved_metrics,
            name,
            children_profiles,
        } => Some(PipelineSource::Materialized {
            profile_kind,
            rf_meta,
            batches,
            schema,
            metrics,
            preserved_metrics,
            name,
            children_profiles,
        }),
    }
}

pub(in crate::engine) fn execute_grouping_filtered<'plan>(
    req: GroupingRequest<'plan, '_>,
    ctx: &ExecutionContext<'_>,
    filters: Vec<goose_vector::RuntimeFilter>,
    output_steps: &mut Vec<StreamStep>,
    rank: Option<(usize, &[SortExpr])>,
    semi_filter: Option<UnionSemiFilterSpec>,
) -> exn::Result<GroupingOutput<'plan>, ExecError> {
    execute_grouping_filtered_inner(
        req,
        ctx,
        filters,
        output_steps,
        rank,
        semi_filter,
        None,
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Coordinates optional dictionary retention and streaming partial bypass on the single decomposed grouping pipeline"
)]
pub(super) fn execute_grouping_filtered_inner<'plan>(
    req: GroupingRequest<'plan, '_>,
    ctx: &ExecutionContext<'_>,
    filters: Vec<goose_vector::RuntimeFilter>,
    output_steps: &mut Vec<StreamStep>,
    rank: Option<(usize, &[SortExpr])>,
    semi_filter: Option<UnionSemiFilterSpec>,
    keep_dictionaries: Option<&mut Vec<super::dictionary::GroupDictionary>>,
    shuffle_stream: Option<&crate::distributed::shuffle::StreamingShuffle<'_>>,
) -> exn::Result<GroupingOutput<'plan>, ExecError> {
    let agg_kind = Kind::HashAgg(match req.mode {
        HashAggMode::Partial
        | HashAggMode::RollupPartial(_)
        | HashAggMode::RollupPrunedPartial(_) => AggProfile::Partial,
        HashAggMode::Final => AggProfile::Final,
        HashAggMode::Rollup | HashAggMode::Single => AggProfile::Single,
    });
    let metrics = OperatorMetrics::new_arc();
    if let Some(plan) = req.plan {
        ctx.register_flow_plan(plan, &metrics);
    }
    let _flow_op = crate::flow::enter_op(&metrics);

    if let Some(streamed) = try_execute_streaming_child_grouping(
        &req,
        agg_kind.clone(),
        &metrics,
        ctx,
        &filters,
        output_steps,
        rank,
        &semi_filter,
        keep_dictionaries.is_some(),
    )? {
        return Ok(streamed);
    }

    let final_unique_eligible = req.mode == HashAggMode::Final
        && req.positional_input.is_none()
        && req.default_groups.is_empty();
    let probe_exec = if final_unique_eligible {
        let raw_input_schema = req.input.schema();
        let exec = HashAggExec::new(
            req.group_exprs.clone(),
            req.aggr_exprs,
            &raw_input_schema,
            req.mode.clone(),
            Arc::new(req.schema.clone()),
            ctx.config.aggregate_partitions(),
            Arc::clone(&metrics),
        )?
        .with_memory_pool(ctx.memory_pool.as_ref());
        if exec.can_finalize_unique_partial(&raw_input_schema) {
            if let Some((pruned_input, saved_cols)) = build_speculative_pruned_unique_input(
                &req,
                &raw_input_schema,
                exec.group_exprs.len(),
                &filters,
                ctx,
            ) {
                let (pruned_source, mut pruned_steps) =
                    decompose_pipeline(&pruned_input, ctx, filters.clone())?;
                match check_unique_final_agg_pipeline(
                    &pruned_input,
                    &pruned_source,
                    &pruned_steps,
                    exec.group_exprs.len(),
                    ctx,
                )? {
                    FinalAggUniqueBypass::Direct => {
                        if let Some(owned) = into_owned_pipeline_source(pruned_source) {
                            pruned_steps.push(StreamStep::UniqueGroup {
                                agg: Arc::new(exec),
                                project: None,
                                kind: agg_kind,
                                name: format!(
                                    "{} (unique-passthrough, pruned_cols={saved_cols})",
                                    req.operator
                                ),
                            });
                            return Ok(GroupingOutput::Pipeline(owned, pruned_steps));
                        }
                    }
                    FinalAggUniqueBypass::BuildColProved { cols, check_ms } => {
                        if let Some(owned) = into_owned_pipeline_source(pruned_source) {
                            let col_desc = cols
                                .iter()
                                .map(|(c, _)| c.as_str())
                                .collect::<Vec<_>>()
                                .join("+");
                            let build_rows = cols.first().map_or(0, |(_, n)| *n);
                            pruned_steps.push(StreamStep::UniqueGroup {
                                agg: Arc::new(exec),
                                project: None,
                                kind: agg_kind,
                                name: format!(
                                    "{} [unique_bypass=proved, col={col_desc}, build_rows={build_rows}, check_ms={check_ms:.2}, pruned_cols={saved_cols}]",
                                    req.operator
                                ),
                            });
                            return Ok(GroupingOutput::Pipeline(owned, pruned_steps));
                        }
                    }
                    FinalAggUniqueBypass::BuildColFallback { .. }
                    | FinalAggUniqueBypass::NotEligible => {
                        // Fall through cleanly to the unpruned input so all original group
                        // keys remain intact for final aggregation (or an alternative key).
                    }
                }
            }
            Some(exec)
        } else {
            None
        }
    } else {
        None
    };

    let (source, mut steps) = decompose_pipeline(req.input, ctx, filters)?;
    if let Some(semi) = semi_filter {
        try_insert_group_semi_filter(&source, &mut steps, &req, semi);
    }
    let rank = rank.and_then(|(fetch, order)| {
        (req.mode == HashAggMode::Single
            && req.group_exprs.len() >= 2
            && !steps.is_empty()
            && fetch > 0)
            .then_some(())?;
        Some((fetch, order, order_slots(output_steps, req.schema, order)?))
    });
    let mut unique_bypass_fallback: Option<String> = None;
    if let Some(probe_exec) = probe_exec {
        match check_unique_final_agg_pipeline(
            req.input,
            &source,
            &steps,
            probe_exec.group_exprs.len(),
            ctx,
        )? {
            FinalAggUniqueBypass::Direct => {
                steps.push(StreamStep::UniqueGroup {
                    agg: Arc::new(probe_exec),
                    project: None,
                    kind: agg_kind,
                    name: format!("{} (unique-passthrough)", req.operator),
                });
                return Ok(GroupingOutput::Pipeline(source, steps));
            }
            FinalAggUniqueBypass::BuildColProved { cols, check_ms } => {
                let col_desc = cols
                    .iter()
                    .map(|(c, _)| c.as_str())
                    .collect::<Vec<_>>()
                    .join("+");
                let build_rows = cols.first().map_or(0, |(_, n)| *n);
                steps.push(StreamStep::UniqueGroup {
                    agg: Arc::new(probe_exec),
                    project: None,
                    kind: agg_kind,
                    name: format!(
                        "{} [unique_bypass=proved, col={col_desc}, build_rows={build_rows}, check_ms={check_ms:.2}]",
                        req.operator
                    ),
                });
                return Ok(GroupingOutput::Pipeline(source, steps));
            }
            FinalAggUniqueBypass::BuildColFallback { reason, check_ms } => {
                unique_bypass_fallback = Some(format!(
                    "unique_bypass=fallback({reason}), check_ms={check_ms:.2}"
                ));
            }
            FinalAggUniqueBypass::NotEligible => {}
        }
    }
    let mut dictionaries = Vec::new();
    let (eff_group_exprs, eff_input_schema, eff_agg_schema, deferred_fd) = if let Some(positional) =
        req.positional_input
    {
        (
            req.group_exprs,
            positional.clone(),
            req.schema.clone(),
            None,
        )
    } else {
        match try_defer_unique_join_group_keys(
            &mut steps,
            &req,
            rank.as_ref().map_or(&[], |(_, _, slots)| slots.as_slice()),
            ctx.memory_pool
                .as_ref()
                .map_or(usize::MAX, |p| p.limit_bytes() / 3),
        ) {
            Some((g, in_s, out_s, fd)) => (g, in_s, out_s, Some(fd)),
            None => {
                let mut input = req.input.schema();
                let mut output = req.schema.clone();
                dictionaries = super::dictionary::prepare(&mut steps, &req, ctx);
                let mut groups = req.group_exprs;
                for encoded in &dictionaries {
                    input.fields[encoded.input_slot].data_type = encoded.code_type.clone();
                    output.fields[encoded.group_slot].data_type = encoded.code_type.clone();
                    groups[encoded.group_slot] = goose_ir::col_ref(input.field(encoded.input_slot));
                }
                (groups, input, output, None)
            }
        }
    };
    // A global result belongs to the Single exchange's first worker. A UNION
    // stage can also run this branch on workers with no input for that exchange.
    let nonowner_global = eff_group_exprs.is_empty()
        && req.mode != HashAggMode::Partial
        && ctx.worker_shard.is_some_and(|(id, _)| id != 0);
    let mut agg_exec_inner = HashAggExec::new(
        eff_group_exprs,
        req.aggr_exprs,
        &eff_input_schema,
        req.mode,
        Arc::new(eff_agg_schema),
        ctx.config.aggregate_partitions(),
        Arc::clone(&metrics),
    )?
    .with_memory_pool(ctx.memory_pool.as_ref());
    agg_exec_inner.positional_groups = req.positional_input.is_some();
    let candidate = if deferred_fd.is_some()
        || !dictionaries.is_empty()
        || !req.default_groups.is_empty()
        || unique_bypass_fallback.is_some()
    {
        None
    } else if req.positional_input.is_none() {
        super::unique::Candidate::new(
            req.input,
            req.aggr_exprs,
            &agg_exec_inner,
            &eff_input_schema,
            ctx,
        )
    } else {
        None
    };
    let mut source = source;
    if let Some(candidate) = candidate {
        let collected = run_decomposed_pipeline(
            source,
            std::mem::take(&mut steps),
            false,
            PipelineSinkKind::Collect,
            ctx,
        )?;
        let GlobalSinkResult::Batches(input) = collected.sink_result else {
            unreachable!()
        };
        let start = Instant::now();
        let proven = candidate.proven(&input, ctx)?;
        metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        source = PipelineSource::replay(input, eff_input_schema.clone(), collected.profile);
        if proven {
            steps.push(StreamStep::UniqueGroup {
                agg: Arc::new(agg_exec_inner),
                project: candidate.into_project(),
                kind: agg_kind,
                name: format!("{} (unique-passthrough)", req.operator),
            });
            return Ok(GroupingOutput::Pipeline(source, steps));
        }
    }
    if shuffle_stream.is_some()
        && deferred_fd.is_none()
        && req.default_groups.is_empty()
        && keep_dictionaries.is_none()
        && unique_bypass_fallback.is_none()
    {
        if let Some(passthrough) = super::partial::try_bypass_partial_for_shuffle(
            &agg_exec_inner,
            &mut dictionaries,
            req.schema,
            &source,
            &steps,
            ctx,
        )? {
            steps.push(passthrough);
            return Ok(GroupingOutput::Pipeline(source, steps));
        }
    }
    let certified_max_groups = if dictionaries.is_empty() && deferred_fd.is_none() {
        certified_single_int_group_domain(
            &source,
            &steps,
            &eff_input_schema,
            &agg_exec_inner.group_exprs,
        )
    } else {
        None
    };
    configure_parallel_groups_with_domain(
        &mut agg_exec_inner,
        &eff_input_schema,
        certified_max_groups,
        ctx,
    );
    let use_raw_spill = agg_exec_inner.needs_raw_spill()
        && ctx.spill_runtime.is_some()
        && ctx.memory_pool.as_ref().is_some_and(|p| p.is_bounded());
    let streaming_distinct = if use_raw_spill || ctx.config.num_drivers > 1 {
        prepare_streaming_distinct_grouping(
            &agg_exec_inner,
            req.aggr_exprs,
            &eff_input_schema,
            &dictionaries,
            req.default_groups,
            ctx,
        )?
    } else {
        None
    };
    // Synthetic default groups, deferred join attributes and raw DISTINCT states
    // need further processing before an expression can see the final output schema.
    let final_filter = match output_steps.first() {
        Some(StreamStep::Filter { op, .. })
            if (!use_raw_spill || streaming_distinct.is_some())
                && deferred_fd.is_none()
                && dictionaries.is_empty()
                && req.default_groups.is_empty()
                && !agg_exec_inner.group_exprs.is_empty()
                && matches!(
                    agg_exec_inner.mode,
                    HashAggMode::Single | HashAggMode::Final
                )
                && op.can_filter_final_groups(req.schema) =>
        {
            Some(op)
        }
        _ => None,
    };
    if steps.is_empty() && !agg_exec_inner.positional_groups && streaming_distinct.is_none() {
        if let Some(filter) = final_filter {
            if agg_exec_inner.mode == HashAggMode::Single {
                if let Some((out, node, filter_metrics)) = super::ranges::try_execute(
                    &source,
                    &agg_exec_inner,
                    req.aggr_exprs,
                    Some(filter),
                    &req.operator,
                    ctx,
                )? {
                    let StreamStep::Filter { mut op, name } = output_steps.remove(0) else {
                        unreachable!()
                    };
                    op.metrics = filter_metrics.expect("filter metrics");
                    let filter = StreamStep::Filter {
                        op,
                        name: format!("{name} [final groups]"),
                    };
                    return Ok(GroupingOutput::Complete(
                        out,
                        crate::engine::steps::step_profile_node(&filter, node),
                    ));
                }
            }
        } else if agg_exec_inner.mode == HashAggMode::Partial
            && ctx.worker_shard.is_some()
            && !use_raw_spill
            && req.default_groups.is_empty()
            && keep_dictionaries.is_none()
            && dictionaries.is_empty()
            && deferred_fd.is_none()
        {
            if let Some((out, node, _)) = super::ranges::try_execute(
                &source,
                &agg_exec_inner,
                req.aggr_exprs,
                None,
                &req.operator,
                ctx,
            )? {
                return Ok(GroupingOutput::Complete(out, node));
            }
        }
    }
    let (source_profile, mut out_batches, agg_exec) = if let Some(plan) = streaming_distinct {
        execute_streaming_distinct_grouping(
            plan,
            source,
            steps,
            final_filter,
            nonowner_global,
            &metrics,
            ctx,
        )?
    } else if use_raw_spill {
        execute_raw_spill_grouping(
            agg_exec_inner,
            source,
            steps,
            &metrics,
            nonowner_global,
            ctx,
        )?
    } else {
        execute_standard_grouping(
            Arc::new(agg_exec_inner),
            source,
            steps,
            final_filter,
            None,
            nonowner_global,
            ctx,
        )?
    };
    if !dictionaries.is_empty() && keep_dictionaries.is_none() {
        out_batches = super::dictionary::decode_all(
            &mut dictionaries,
            out_batches,
            req.schema,
            ctx,
            &metrics,
        )?;
    }
    let mut prefix = None;
    if let Some(fd) = &deferred_fd {
        if let Some((fetch, order, slots)) = rank.filter(|(n, _, _)| {
            *n > 0
                && *n < out_batches.num_rows()
                && ctx
                    .memory_pool
                    .as_ref()
                    .is_none_or(|p| !p.is_bounded() || ctx.spill_runtime.is_some())
        }) {
            if let Some(order) = fd.rank_order(&agg_exec.output_schema, order, &slots) {
                out_batches = rank_before_recovery(
                    out_batches,
                    agg_exec.output_schema.clone(),
                    order,
                    fetch,
                    ctx,
                )?;
                prefix = Some(fetch);
            }
        }
        out_batches = reconstruct_deferred_fd_batches(
            fd,
            req.schema,
            req.needed_output_cols,
            out_batches,
            ctx,
            &metrics,
        )?;
    }
    if !req.default_groups.is_empty() {
        let mut completed = SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            metrics.clone(),
            "HashAggDefaultGroups",
        );
        agg_exec.append_missing_groups(
            out_batches,
            &mut completed,
            req.default_groups,
            req.default_key_positions,
            ctx.worker_shard,
            ctx.virtual_bucket_assignment
                .as_ref()
                .map(|(m, assigned)| (*m, assigned.as_slice())),
        )?;
        out_batches = completed.finish()?;
    }
    let mut operator_label = match &deferred_fd {
        Some(_) if prefix.is_some() => format!(
            "{} [deferred group keys, ranked rows={}]",
            req.operator,
            out_batches.num_rows()
        ),
        Some(fd) => format!(
            "{} [deferred group keys={}]",
            req.operator,
            fd.group_slots.len() - fd.reduced_group_len
        ),
        None if !dictionaries.is_empty() => {
            let desc = dictionaries
                .iter()
                .map(|d| d.description.as_str())
                .collect::<Vec<_>>()
                .join("; ");
            format!("{} [{desc}]", req.operator)
        }
        None => req.operator,
    };
    if let Some(note) = unique_bypass_fallback {
        operator_label.push_str(&format!(" [{note}]"));
    }
    if let Some(note) = agg_exec.radix_finalize_note() {
        operator_label.push_str(&format!(" [{note}]"));
    }
    let node_prof = ExecutionProfileNode {
        kind: agg_kind,
        rf_meta: Default::default(),
        operator: operator_label,
        metrics: metrics.snapshot(),
        children: vec![source_profile],
    };
    let profile = if final_filter.is_some() {
        let mut profile =
            crate::engine::steps::step_profile_node(&output_steps.remove(0), node_prof);
        profile.operator.push_str(" [final groups]");
        profile
    } else {
        node_prof
    };
    if let Some(sink_dicts) = keep_dictionaries {
        *sink_dicts = dictionaries;
    }
    Ok(GroupingOutput::Complete(out_batches, profile))
}
