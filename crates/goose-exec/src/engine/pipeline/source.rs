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

//! Pipeline sources: table scans with pushed projections and runtime filters, unions,
//! and materialized children.

use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::ScanMorsels;
use goose_vector::Vector;

use super::join_filters::UnionSemiFilterSpec;
use crate::config::ExecutionConfig;
use crate::engine::buffer_batches;
use crate::engine::execute_node_stream;
use crate::engine::filter_lineage;
use crate::engine::grouping::compute_step_needed_cols;
use crate::engine::grouping::execute_grouping_filtered;
use crate::engine::grouping::GroupingRequest;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::engine::ExecutionContext;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;

/// Push join-key-only drops through the initial chain of probes to the scan.
fn fold_elided_join_projections(
    spec: &TableScanSpec,
    steps: &mut [StreamStep],
) -> exn::Result<Option<Vec<usize>>, ExecError> {
    let mut has_drop = false;
    let prefix = steps
        .iter()
        .take_while(|step| match step {
            StreamStep::ElidedJoinProject { left_indices, .. } => {
                has_drop |= left_indices.is_some();
                true
            }
            StreamStep::HashJoinProbe {
                table,
                residual_filter: None,
                ..
            } => !crate::operators::hash_join::emits_build_after_probe(table.join_type),
            _ => false,
        })
        .count();
    if !has_drop {
        return Ok(spec.projection.clone());
    }
    let scan = spec.try_projected_schema().map_err(ExecError::from)?;
    let schema_at = |after: usize| -> &Schema {
        if after == 0 {
            return &scan;
        }
        match &steps[after - 1] {
            StreamStep::ElidedJoinProject { output_schema, .. }
            | StreamStep::HashJoinProbe { output_schema, .. } => output_schema,
            _ => unreachable!(),
        }
    };
    let mut needed: Vec<usize> = (0..schema_at(prefix).len()).collect();
    let mut rewrites = Vec::with_capacity(prefix);
    for i in (0..prefix).rev() {
        let input = schema_at(i);
        let mut left_out = Vec::new();
        let mut right_out = Vec::new();
        let (keys, full_right) = match &steps[i] {
            StreamStep::ElidedJoinProject { left_indices, .. } => {
                left_out.extend(
                    needed
                        .iter()
                        .map(|&slot| left_indices.as_ref().map_or(slot, |l| l[slot])),
                );
                (&[][..], Some(0))
            }
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                probe_schema,
                output_projection,
                ..
            } => {
                for &slot in &needed {
                    let (left, right) = crate::planner::properties::join_input_slots(
                        slot,
                        probe_schema.len(),
                        output_projection.as_ref(),
                    );
                    left_out.extend(left);
                    right_out.extend(right);
                }
                let full_right =
                    if matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                        Some(0)
                    } else {
                        table
                            .right_col_map
                            .is_none()
                            .then_some(table.build_batch.columns.len())
                    };
                (probe_keys.as_slice(), full_right)
            }
            _ => unreachable!(),
        };
        let output = Arc::new(schema_at(i + 1).project(&needed).map_err(ExecError::from)?);
        needed.clone_from(&left_out);
        let mut refs = HashSet::new();
        for key in keys {
            key.referenced_keys_in(input, &mut refs);
        }
        for key in refs {
            let Some(slot) = input.index_of_key(&key) else {
                return Ok(spec.projection.clone());
            };
            needed.push(slot);
        }
        needed.sort_unstable();
        needed.dedup();
        let mut positions = vec![0; input.len()];
        for (position, &slot) in needed.iter().enumerate() {
            positions[slot] = position;
        }
        for slot in &mut left_out {
            *slot = positions[*slot];
        }
        let identity = left_out.iter().copied().eq(0..needed.len())
            && full_right.is_some_and(|n| right_out.iter().copied().eq(0..n));
        let projection = (!identity).then_some((left_out, right_out));
        rewrites.push((
            input.project(&needed).map_err(ExecError::from)?,
            output,
            projection,
        ));
    }
    // Commit only after every probe key resolved, so a refused fold keeps the original chain.
    for (step, (input, output, projection)) in steps.iter_mut().zip(rewrites.into_iter().rev()) {
        match step {
            StreamStep::ElidedJoinProject {
                left_indices,
                output_schema,
                ..
            } => {
                *left_indices = projection.map(|(left, _)| left);
                *output_schema = output;
            }
            StreamStep::HashJoinProbe {
                probe_schema,
                output_schema,
                output_projection,
                ..
            } => {
                *probe_schema = input;
                *output_schema = output;
                *output_projection = projection;
            }
            _ => unreachable!(),
        }
    }
    if let Some(original) = &spec.projection {
        for slot in &mut needed {
            *slot = original[*slot];
        }
    }
    Ok((!needed.iter().copied().eq(0..spec.schema.len())).then_some(needed))
}

pub(super) fn build_scan_source(
    spec: &TableScanSpec,
    steps: &mut Vec<StreamStep>,
    mut runtime_filters: Vec<RuntimeFilter>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    for set in &spec.key_sets {
        let filter = RuntimeFilter::from_exchange_keys(spec.schema.field(set.slot), set);
        // Local join IDs start at one. Zero marks a completed exchange in scan feedback.
        runtime_filters.push(filter.with_producer_join_id(0).advisory());
    }
    let _deadline = ctx.config.query_deadline.enter();
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_scan(spec, &metrics);
    let _flow_op = crate::flow::enter_op(&metrics);
    let ts = ctx.catalog.get(&spec.table_name).ok_or_else(|| {
        ExecError::table_not_found(format!("Table '{}' not found in catalog", spec.table_name))
    })?;
    let effective_proj = if ts.supports_unprojected_filters() {
        fold_elided_join_projections(spec, steps)?
    } else {
        spec.projection.clone()
    };
    // Sources may expose extra columns only when a projection is explicit.
    let visible = (ts.schema().len() != spec.schema.len())
        .then(|| (0..spec.schema.len()).collect::<Vec<_>>());
    let shared_projection = spec.projection.as_deref().or(visible.as_deref());

    let has_filters = !spec.filters.is_empty() || !runtime_filters.is_empty();
    let projection = effective_proj.as_deref().or(visible.as_deref());
    // Only the committed exchange domain and static predicates are shared
    // across shards. Keep them together for scan sizing and ownership.
    runtime_filters.sort_by_key(|rf| rf.producer_join_id != Some(0));
    let shared_count = runtime_filters.partition_point(|rf| rf.producer_join_id == Some(0));
    let shared_filters = &runtime_filters[..shared_count];
    let (morsel_size, target_drivers) = match &ctx.stage_split_policy {
        Some(policy) => (
            ExecutionConfig::morsel_size_for_policy(
                policy,
                &spec.schema,
                shared_projection,
                !spec.filters.is_empty() || !shared_filters.is_empty(),
            ),
            policy.target_drivers.max(1),
        ),
        None => (
            ctx.config
                .effective_morsel_size(&spec.schema, projection, has_filters),
            ctx.config.num_drivers.max(1),
        ),
    };
    let (mut morsels, scan_stats) =
        if ctx.worker_shard.is_none() && ctx.stage_split_policy.is_none() {
            ts.plan_local_morsels(
                projection,
                &spec.filters,
                &runtime_filters,
                morsel_size,
                target_drivers,
            )
        } else {
            ts.plan_morsels_for_drivers(
                projection,
                &spec.filters,
                &runtime_filters,
                morsel_size,
                target_drivers,
            )
            .map(|(morsels, stats)| (ScanMorsels::Fixed(morsels), stats))
        }
        .map_err(ExecError::from_io)?;
    let mut name = format!("MorselScanExec ({})", spec.table_name);
    if !runtime_filters.is_empty() {
        let routed = runtime_filters
            .iter()
            .map(|rf| {
                let kind = match &rf.kind {
                    RuntimeFilterKind::Empty => "empty",
                    RuntimeFilterKind::Int32 {
                        exact_bitset: Some(_),
                        ..
                    }
                    | RuntimeFilterKind::Int64 {
                        exact_bitset: Some(_),
                        ..
                    } => "exact",
                    RuntimeFilterKind::Int32 { bloom: Some(_), .. }
                    | RuntimeFilterKind::Int64 { bloom: Some(_), .. }
                    | RuntimeFilterKind::Utf8 { .. } => "bloom",
                    _ => "range",
                };
                format!("{} {kind}", rf.column_name)
            })
            .collect::<Vec<_>>()
            .join(", ");
        name.push_str(&format!(" [runtime filters: {routed}]"));
    }
    let rf_meta = RfMeta::applied(&runtime_filters);
    let mut tail_planned_bytes = Some(0_u64);
    if let Some((shard, width)) = ctx.worker_shard {
        let ScanMorsels::Fixed(fixed) = &mut morsels else {
            unreachable!("Distributed scans plan indexed morsels");
        };
        let ring = ctx
            .stage_split_policy
            .as_ref()
            .map(|p| p.worker_ring.as_ref())
            .unwrap_or_default();
        let shared_cache = ctx
            .stage_split_policy
            .as_ref()
            .is_some_and(|p| p.all_loopback)
            && ts.host_page_cache();
        // On one host, native file owners share the kernel page cache. Scan-only
        // stages have identical split lists and can stripe their morsels directly.
        let needs_inventory = !shared_cache || !ctx.stage_can_subdivide_scan_ranges;
        let mut placements = None;
        if needs_inventory
            && width > 1
            && !ring.is_empty()
            && !fixed.is_empty()
            && ts.prefers_cache_affinity()
        {
            if ring.len() != width {
                return Err(exn::Exn::new(ExecError::internal(
                    "Scan affinity ring does not match the stage width",
                )));
            }
            // Only a committed exchange filter is shared by every shard. A
            // worker-local build may prune a different set of row groups. Price
            // the common storage ranges, then retain each owner's surviving work.
            let row_bytes = spec.schema.nominal_row_bytes().max(1);
            let shared_inventory;
            let splits = if shared_count < runtime_filters.len() || projection != shared_projection
            {
                (shared_inventory, _) = ts
                    .plan_morsels_for_drivers(
                        shared_projection,
                        &spec.filters,
                        shared_filters,
                        morsel_size,
                        target_drivers,
                    )
                    .map_err(ExecError::from_io)?;
                &shared_inventory
            } else {
                &*fixed
            };
            placements = crate::engine::affinity::Placements::inventory(
                splits,
                row_bytes,
                width,
                ctx.stage_can_subdivide_scan_ranges,
                ctx.memory_pool.clone(),
            )?;
        }
        if let Some(placements) = placements {
            let scan_id = ctx
                .scan_tail_claimer
                .as_ref()
                .and_then(|rt| rt.claim_scan_id(std::ptr::from_ref(spec) as usize));
            let can_use_tail = scan_id.is_some()
                && !shared_cache
                && shared_count == runtime_filters.len()
                && projection == shared_projection
                && spec.limit.is_none()
                && !steps.iter().any(|s| matches!(s, StreamStep::Limit { .. }))
                && !spec
                    .schema
                    .fields
                    .iter()
                    .any(|f| f.data_type == goose_ir::DataType::Variant);
            let tail_groups =
                placements.retain_with_tail(fixed, ring, shard, shared_cache, can_use_tail)?;
            if !tail_groups.is_empty() {
                for (ord, group) in tail_groups.iter().enumerate() {
                    if ord % width == shard {
                        tail_planned_bytes = tail_planned_bytes.and_then(|acc| {
                            group.iter().try_fold(acc, |sum, range| {
                                sum.checked_add(range.planned_scan_bytes()?)
                            })
                        });
                    }
                }
                if let (Some(rt), Some(scan_id)) = (&ctx.scan_tail_claimer, scan_id) {
                    rt.register_pool(
                        Arc::as_ptr(&metrics) as usize,
                        scan_id,
                        tail_groups,
                        Arc::clone(ts),
                    );
                }
            }
        } else if width > 1 {
            let mut index = 0;
            fixed.retain(|_| {
                let keep = index % width == shard;
                index += 1;
                keep
            });
        }
    }
    let needs_stream_rf = !runtime_filters.is_empty()
        && (!ts.supports_unprojected_filters()
            || matches!(&morsels, ScanMorsels::Fixed(fixed) if matches!(fixed.first(), Some(IoMorsel::Memory(_)))));
    if needs_stream_rf {
        let rf_names: Vec<String> = runtime_filters
            .iter()
            .map(|r| r.column_name.clone())
            .collect();
        steps.insert(
            0,
            StreamStep::RuntimeFilter {
                filters: Arc::new(runtime_filters),
                metrics: OperatorMetrics::new_arc(),
                name: format!("RuntimeFilterExec ([{}])", rf_names.join(", ")),
            },
        );
    }
    if let ScanMorsels::Fixed(fixed) = &morsels {
        ts.arm_morsels(fixed);
    }
    // Weight exactly the ranges retained by file, Bloom, page, runtime and shard pruning.
    let scan_pass = ctx.scan_occurrences.as_ref().map(|scans| {
        scans.open(
            std::ptr::from_ref(spec) as usize,
            &ctx.config.scan_byte_budget,
            || match &morsels {
                ScanMorsels::Fixed(fixed) => fixed
                    .iter()
                    .try_fold(0_u64, |sum, range| {
                        sum.checked_add(range.planned_scan_bytes()?)
                    })
                    .zip(tail_planned_bytes)
                    .and_then(|(a, b)| a.checked_add(b)),
                ScanMorsels::Deferred(_) => None,
            },
        )
    });
    let report_scan_stats = ctx.worker_shard.is_none_or(|(wid, _)| wid == 0);
    if report_scan_stats {
        metrics.add_bytes_scanned(scan_stats.bytes_scanned);
        metrics.add_pruned_row_groups(scan_stats.pruned_row_groups as u64);
        metrics.add_pruned_files(scan_stats.pruned_files as u64);
    }
    let scan_output_schema = match projection {
        Some(indices) => Arc::new(spec.schema.project(indices).map_err(ExecError::from)?),
        None => Arc::new(spec.schema.clone()),
    };
    Ok(PipelineSource::Table {
        scan_table: spec.table_name.clone(),
        scan_pass,
        rf_meta,
        source: Arc::clone(ts),
        morsels,
        output_schema: scan_output_schema,
        metrics,
        name,
    })
}

pub(super) fn build_pipeline_source<'plan>(
    plan: &'plan PhysicalPlan,
    steps: &mut Vec<StreamStep>,
    runtime_filters: Vec<RuntimeFilter>,
    grouped: Option<&std::collections::HashMap<String, String>>,
    rank: Option<(usize, &[SortExpr])>,
    semi_filter: Option<UnionSemiFilterSpec>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'plan>, ExecError> {
    match plan {
        PhysicalPlan::Scan { spec } => build_scan_source(spec, steps, runtime_filters, ctx),
        PhysicalPlan::Values { schema, rows } => {
            let (worker, workers) = ctx.worker_shard.unwrap_or((0, 1));
            let rows: Vec<_> = rows.iter().skip(worker).step_by(workers.max(1)).collect();
            let mut batches = Vec::new();
            if !rows.is_empty() {
                let mut cols = Vec::with_capacity(schema.len());
                for (ci, f) in schema.fields.iter().enumerate() {
                    let scalars: Vec<_> = rows.iter().map(|r| r[ci].clone()).collect();
                    cols.push(Arc::new(
                        Vector::from_scalars(&f.data_type, &scalars)
                            .map_err(ExecError::from_vector)?,
                    ));
                }
                batches.push(
                    RowVector::new_with_rows(Arc::new(schema.clone()), cols, rows.len())
                        .map_err(ExecError::from_vector)?,
                );
            }
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            Ok(PipelineSource::Materialized {
                batches: buffer_batches(batches, ctx, &metrics, "Values")?,
                schema: schema.clone(),
                metrics,
                preserved_metrics: None,
                profile_kind: Kind::Values,
                rf_meta: Default::default(),
                name: "ValuesExec".to_string(),
                children_profiles: vec![],
            })
        }
        PhysicalPlan::EmptyRelation {
            produce_one_row,
            schema,
        } => {
            let batches = if *produce_one_row && ctx.worker_shard.is_none_or(|(id, _)| id == 0) {
                vec![
                    RowVector::new_with_rows(Arc::new(schema.clone()), vec![], 1)
                        .map_err(ExecError::from_vector)?,
                ]
            } else {
                vec![]
            };
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            Ok(PipelineSource::Materialized {
                batches: buffer_batches(batches, ctx, &metrics, "EmptyRelation")?,
                schema: schema.clone(),
                metrics,
                preserved_metrics: None,
                profile_kind: Kind::EmptyRelation,
                rf_meta: Default::default(),
                name: "EmptyRelationExec".to_string(),
                children_profiles: vec![],
            })
        }
        PhysicalPlan::ExchangeSource {
            exchange_id,
            schema,
            ..
        } => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            let stream = ctx
                .exchange_stream_override
                .as_ref()
                .map(|open| open(plan))
                .transpose()?
                .flatten();
            if let Some(stream) = stream {
                Ok(PipelineSource::ExchangeStream {
                    exchange_id: *exchange_id,
                    stream,
                    output_schema: Arc::new(schema.clone()),
                    metrics,
                    name: format!("ExchangeSourceExec ({exchange_id})"),
                })
            } else {
                let batches = ctx
                    .exchange_override
                    .as_ref()
                    .and_then(|f| f(plan))
                    .unwrap_or_default();
                Ok(PipelineSource::Materialized {
                    batches: buffer_batches(batches, ctx, &metrics, "ExchangeInput")?,
                    schema: schema.clone(),
                    metrics,
                    preserved_metrics: None,
                    profile_kind: Kind::ExchangeSource {
                        exchange_id: *exchange_id,
                    },
                    rf_meta: Default::default(),
                    name: format!("ExchangeSourceExec ({exchange_id})"),
                    children_profiles: vec![],
                })
            }
        }
        PhysicalPlan::Union { inputs, schema } if crate::engine::union_streams(plan) => Ok(
            PipelineSource::Union(inputs, Arc::new(schema.clone()), runtime_filters),
        ),
        PhysicalPlan::Union { inputs, schema } => {
            let (batches, profile) =
                filter_lineage::union(inputs, schema, &runtime_filters, ctx, &mut None)?;
            Ok(PipelineSource::replay(batches, schema.clone(), profile))
        }
        PhysicalPlan::AsofJoin { .. } => crate::engine::asof_join::build_source(plan, ctx),
        other => {
            let (batches, child_prof) = match other {
                PhysicalPlan::HashAgg {
                    default_key_positions,
                    default_groups,
                    input,
                    group_exprs,
                    aggr_exprs,
                    mode,
                    schema,
                } if default_groups.is_empty()
                    && (*mode == HashAggMode::Single
                        || (*mode == HashAggMode::Final && runtime_filters.is_empty())) =>
                {
                    let needed = compute_step_needed_cols(steps, schema);
                    let filters = runtime_filters
                        .into_iter()
                        .filter_map(|mut rf| {
                            if !rf.is_advisory() {
                                return None;
                            }
                            rf.column_name = grouped?.get(&rf.column_name)?.clone();
                            Some(rf)
                        })
                        .collect();
                    match execute_grouping_filtered(
                        GroupingRequest {
                            plan: Some(other),
                            input,
                            group_exprs: group_exprs.clone(),
                            aggr_exprs,
                            mode: mode.clone(),
                            schema,
                            default_groups,
                            default_key_positions,
                            operator: format!("HashAggExec ({mode:?})"),
                            needed_output_cols: needed.as_deref(),
                            positional_input: None,
                        },
                        ctx,
                        filters,
                        steps,
                        rank,
                        semi_filter,
                    )? {
                        crate::engine::grouping::GroupingOutput::Complete(rows, profile) => {
                            (rows, profile)
                        }
                        crate::engine::grouping::GroupingOutput::Pipeline(source, mut prefix) => {
                            prefix.append(steps);
                            *steps = prefix;
                            return Ok(source);
                        }
                    }
                }
                PhysicalPlan::Window {
                    input,
                    window_exprs,
                    partition_limit,
                    schema,
                    ..
                } if !crate::engine::steps::streams_row_numbers(other) => {
                    let post_filter = match steps.first() {
                        Some(StreamStep::Filter { op, .. })
                            if op.can_filter_final_groups(schema) =>
                        {
                            match steps.remove(0) {
                                StreamStep::Filter { op, name } => Some((op, name)),
                                _ => unreachable!(),
                            }
                        }
                        _ => None,
                    };
                    crate::engine::execute_window(
                        other,
                        input,
                        window_exprs,
                        *partition_limit,
                        schema,
                        post_filter,
                        ctx,
                    )?
                }
                _ => execute_node_stream(other, ctx, &mut None)?,
            };
            Ok(PipelineSource::replay(batches, other.schema(), child_prof))
        }
    }
}
