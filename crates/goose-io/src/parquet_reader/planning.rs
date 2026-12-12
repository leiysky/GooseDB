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

//! Split cached and lazy Parquet files into row groups and plan column prefetches.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::Schema;
use parquet::file::metadata::RowGroupMetaData;

use super::CachedParquetFile;
use super::MemoryBytesStore;
use super::ParquetAlignment;
use super::ParquetTableSource;
use super::PlannedParquetMorsel;
use super::bloom;
use super::filter::SparseRowGroups;
use super::filter::collect_early_stages;
use super::filter::collect_table_early_predicates;
use super::filter::expr_only_uses_schema;
use super::filter::select_prefetch_columns;
use super::metadata::row_group_rows;
use super::morsel;
use super::page_index::PageIndexProbeState;
use super::parallel_row_group_threshold;
use super::requested_columns;
use super::row_group_stride;
use super::wrap_planned_morsel;
use crate::error::IoError;
use crate::object_store::ObjectStore;
use crate::prefetch::MorselPrefetchHub;
use crate::prefetch::ObjectStoreScanMode;
use crate::prefetch::ObjectStoreScanOptions;
use crate::prefetch::RgPrefetchPlan;
use crate::runtime_filter::RuntimeFilter;
use crate::runtime_filter::RuntimeFilterKind;
use crate::stats::ColumnStats;
use crate::stats::can_prune_with_filters;
use crate::table_source::AdaptiveFilterFeedback;
use crate::table_source::IoMorsel;
use crate::table_source::ObjectStoreMorselContext;
use crate::table_source::ParquetMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

struct FileRowGroupPlan<'a> {
    file_schema: &'a Schema,
    projection: &'a [usize],
    morsel_projection: Option<Vec<usize>>,
    page_predicates: &'a [(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
    planned_columns: &'a [usize],
    runtime_filters: &'a Arc<Vec<RuntimeFilter>>,
    scan_filters: &'a Arc<Vec<Expr>>,
    filter_feedback: Option<&'a Arc<AdaptiveFilterFeedback>>,
    alignment: Option<&'a Arc<ParquetAlignment>>,
    m_size: usize,
    whole_groups: bool,
    file_prefetch: bool,
}

impl ParquetTableSource {
    /// Plans the scan's splits, of only the files that `owned` marks, by position across
    /// `files` or `lazy_files`, when it is given. File counts then cover only the owned
    /// files, without the files pruned before planning.
    pub(super) fn plan_files(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
        owned: Option<&[bool]>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        if self.files.is_empty() && self.lazy_files.is_empty() {
            return Ok((
                Vec::new(),
                ScanPlanStats {
                    total_files: self.pre_pruned_files,
                    pruned_files: self.pre_pruned_files,
                    ..Default::default()
                },
            ));
        }
        let physical = &self.physical_schema;
        if !self.lazy_files.is_empty()
            || self.files.iter().any(|file| !file.is_identity(physical))
            || self.schema().len() != physical.len()
            || projection.is_some_and(|cols| cols.iter().any(|&i| i >= physical.len()))
            || filters.iter().any(|e| !expr_only_uses_schema(e, physical))
            || runtime_filters
                .iter()
                .any(|f| physical.index_of(&f.column_name).is_none())
        {
            return self.plan_lazy_or_hive_morsels(
                projection,
                filters,
                runtime_filters,
                morsel_size,
                drivers,
                owned,
            );
        }
        let m_size = morsel_size.max(1);
        let proj_opt = projection.map(|p| p.to_vec());
        let mut pending = Vec::new();
        let files: Vec<&CachedParquetFile> = self
            .files
            .iter()
            .enumerate()
            .filter(|&(idx, _)| owned.is_none_or(|owned| owned[idx]))
            .map(|(_, cf)| cf)
            .collect();
        let pre_pruned = if owned.is_some() {
            0
        } else {
            self.pre_pruned_files
        };
        let mut stats = ScanPlanStats {
            total_files: files.len() + pre_pruned,
            pruned_files: pre_pruned,
            ..Default::default()
        };

        let has_empty_rf = runtime_filters
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty));
        let mut zone_filters = filters.to_vec();
        for rf in runtime_filters {
            zone_filters.push(rf.to_zone_map_expr_for_schema(&self.physical_schema));
        }

        let sparse = SparseRowGroups::new(&self.physical_schema, runtime_filters);
        let excludes = |stats: &[Option<ColumnStats>]| {
            sparse.excludes(stats)
                || can_prune_with_filters(&zone_filters, &self.physical_schema, stats)
        };
        let threshold = parallel_row_group_threshold(drivers);
        let whole_groups = !has_empty_rf
            && files.iter().map(|cf| cf.rg_stats.len()).sum::<usize>() >= threshold
            && files
                .iter()
                .flat_map(|cf| &cf.rg_stats)
                .filter(|rg| !excludes(rg))
                .take(threshold)
                .count()
                == threshold;
        let rf_arc = Arc::new(runtime_filters.to_vec());
        let sf_arc = Arc::new(filters.to_vec());
        let proj_indices: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..self.schema().len()).collect(),
        };
        if proj_indices
            .iter()
            .any(|&col| col >= self.physical_schema.len())
        {
            return Err(exn::Exn::new(IoError::internal(
                "Parquet projection index is outside the table schema",
            )));
        }
        let is_zero_col_unfiltered =
            proj_indices.is_empty() && filters.is_empty() && runtime_filters.is_empty();
        let enable_prefetch = self.object_store.is_some()
            && self.object_store_opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced
            && !is_zero_col_unfiltered;
        let mut rg_plans: Vec<RgPrefetchPlan> = Vec::new();
        let filter_feedback = (!filters.is_empty() || !runtime_filters.is_empty())
            .then(|| AdaptiveFilterFeedback::new(self.physical_schema.len()));

        let requested = requested_columns(physical, &proj_indices, filters, runtime_filters);
        let page_predicates = collect_table_early_predicates(physical, runtime_filters, filters);
        let planned_columns = scan_chunk_columns(&proj_indices, &page_predicates);
        let mut bloom_state = bloom::BloomProbeState::default();
        let mut page_state = PageIndexProbeState::default();
        for cf in files {
            cf.validate_selected(physical, &requested)?;
            self.plan_cached_file_row_groups(
                cf,
                &FileRowGroupPlan {
                    file_schema: &self.physical_schema,
                    projection: &proj_indices,
                    morsel_projection: proj_opt.clone(),
                    page_predicates: &page_predicates,
                    planned_columns: &planned_columns,
                    runtime_filters: &rf_arc,
                    scan_filters: &sf_arc,
                    filter_feedback: filter_feedback.as_ref(),
                    alignment: None,
                    m_size,
                    whole_groups,
                    file_prefetch: enable_prefetch
                        && cf.resident_object().is_none()
                        && !crate::parquet_variant::has_nested_parquet_fields(&cf.metadata),
                },
                |rg| has_empty_rf || excludes(rg),
                &mut bloom_state,
                &mut page_state,
                &mut stats,
                &mut rg_plans,
                &mut pending,
            )?;
        }

        Ok((self.finish_morsels(pending, rg_plans), stats))
    }

    fn plan_lazy_or_hive_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
        owned: Option<&[bool]>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let m_size = morsel_size.max(1);
        let num_files = if !self.lazy_files.is_empty() {
            self.lazy_files.len()
        } else {
            self.files.len()
        };
        let (listed_files, pre_pruned) = match owned {
            Some(owned) => (owned.iter().filter(|&&own| own).count(), 0),
            None => (num_files, self.pre_pruned_files),
        };
        let mut stats = ScanPlanStats {
            total_files: listed_files + pre_pruned,
            pruned_files: pre_pruned,
            ..Default::default()
        };

        let full_proj: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..self.schema().len()).collect(),
        };
        if full_proj.iter().any(|&col| col >= self.schema.len()) {
            return Err(exn::Exn::new(IoError::internal(
                "Parquet projection index is outside the table schema",
            )));
        }

        let has_empty_rf = runtime_filters
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty));
        let mut zone_filters = filters.to_vec();
        for rf in runtime_filters {
            zone_filters.push(rf.to_zone_map_expr_for_schema(&self.schema));
        }

        let phys_len = self.physical_schema.len();
        let phys_proj: Vec<usize> = full_proj
            .iter()
            .copied()
            .filter(|&index| index < phys_len)
            .collect();

        // Only push physical-only filters down to Parquet row-group decoding; Hive filters
        // prune files below before reading column data.
        let phys_filters: Vec<Expr> = filters
            .iter()
            .cloned()
            .flat_map(goose_ir::split_conjunction)
            .filter(|e| expr_only_uses_schema(e, &self.physical_schema))
            .collect();
        let phys_rfs: Vec<RuntimeFilter> = runtime_filters
            .iter()
            .filter(|rf| self.physical_schema.index_of(&rf.column_name).is_some())
            .cloned()
            .collect();
        let sparse = SparseRowGroups::new(&self.physical_schema, &phys_rfs);
        let mut phys_zone_filters = phys_filters.clone();
        for rf in &phys_rfs {
            phys_zone_filters.push(rf.to_zone_map_expr_for_schema(&self.physical_schema));
        }
        let requested =
            requested_columns(&self.physical_schema, &phys_proj, filters, runtime_filters);
        let missing_rejects =
            collect_table_early_predicates(&self.physical_schema, &phys_rfs, &phys_filters);
        let enable_prefetch = self.object_store.is_some()
            && self.object_store_opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced;

        let mut rg_plans = Vec::new();
        let mut pending = Vec::new();
        let mut surviving_indices = Vec::with_capacity(num_files);

        for file_idx in (0..num_files).filter(|&idx| owned.is_none_or(|owned| owned[idx])) {
            if has_empty_rf
                || self
                    .hive
                    .can_prune_file(file_idx, &self.schema, phys_len, &zone_filters)
            {
                stats.pruned_files += 1;
                continue;
            }
            surviving_indices.push(file_idx);
        }

        if !self.lazy_files.is_empty() {
            self.prefetch_lazy_files(&surviving_indices)?;
        }

        let mut shared_bloom_state = bloom::BloomProbeState::default();
        let mut shared_page_state = PageIndexProbeState::default();
        let shared_feedback = (!phys_filters.is_empty() || !phys_rfs.is_empty())
            .then(|| AdaptiveFilterFeedback::new(self.physical_schema.len()));
        for file_idx in surviving_indices {
            let cf = if !self.lazy_files.is_empty() {
                self.ensure_lazy_file(file_idx)?
            } else {
                &self.files[file_idx]
            };
            cf.validate_selected(&self.physical_schema, &requested)?;
            if missing_rejects.iter().any(|(col, predicates)| {
                cf.col_map[*col].is_none()
                    && predicates
                        .iter()
                        .any(|pred| !matches!(pred, crate::parquet_decoder::EarlyPredicate::IsNull))
            }) {
                stats.pruned_files += 1;
                continue;
            }
            let mut file_projection = Vec::new();
            let mut physical_to_inner = HashMap::new();
            let promoted = |col: usize| {
                cf.col_map[col].is_some_and(|i| {
                    cf.file_schema.field(i).data_type != self.physical_schema.field(col).data_type
                })
            };
            let promoted_filters = missing_rejects
                .iter()
                .filter(|(i, _)| promoted(*i))
                .cloned()
                .collect::<Vec<_>>();
            for index in phys_proj
                .iter()
                .copied()
                .chain(promoted_filters.iter().map(|(i, _)| *i))
            {
                if let Some(file_col) = cf.col_map[index] {
                    physical_to_inner.entry(index).or_insert_with(|| {
                        file_projection.push(file_col);
                        file_projection.len() - 1
                    });
                }
            }
            let file_name = |name: &str| {
                self.physical_schema
                    .index_of(name)
                    .filter(|i| !promoted(*i))
                    .and_then(|i| cf.col_map[i])
                    .map(|i| cf.file_schema.field(i).name.as_str())
            };
            let names_remapped = cf.col_map.iter().enumerate().any(|(i, file_col)| {
                file_col.is_some_and(|file_col| {
                    self.physical_schema.field(i).name != cf.file_schema.field(file_col).name
                })
            });
            let scan_filters: Arc<Vec<_>> = Arc::new(
                phys_filters
                    .iter()
                    .filter(|filter| {
                        let mut columns = HashSet::new();
                        filter.referenced_columns(&mut columns);
                        columns.iter().all(|name| file_name(name).is_some())
                    })
                    .map(|filter| {
                        if !names_remapped {
                            return filter.clone();
                        }
                        goose_ir::transform_expr_up_infallible(filter.clone(), &mut |mut expr| {
                            if let Expr::Column { name, .. } = &mut expr
                                && let Some(mapped) =
                                    file_name(name).filter(|mapped| *mapped != name)
                            {
                                *name = mapped.to_owned();
                                return goose_ir::Transformed::yes(expr);
                            }
                            goose_ir::Transformed::no(expr)
                        })
                        .data
                    })
                    .collect(),
            );
            let runtime_filters: Arc<Vec<_>> = Arc::new(
                phys_rfs
                    .iter()
                    .filter_map(|filter| {
                        let mapped = file_name(&filter.column_name)?;
                        let mut filter = filter.clone();
                        if filter.column_name != mapped {
                            filter.column_name = mapped.to_owned();
                        }
                        Some(filter)
                    })
                    .collect(),
            );
            let page_predicates =
                collect_table_early_predicates(&cf.file_schema, &runtime_filters, &scan_filters);
            let planned_columns = scan_chunk_columns(&file_projection, &page_predicates);
            let is_identity = cf.is_identity(&self.physical_schema);
            let feedback = if !scan_filters.is_empty() || !runtime_filters.is_empty() {
                if is_identity {
                    shared_feedback
                        .clone()
                        .or_else(|| Some(AdaptiveFilterFeedback::new(cf.file_schema.len())))
                } else {
                    Some(AdaptiveFilterFeedback::new(cf.file_schema.len()))
                }
            } else {
                None
            };
            let aligned = full_proj != file_projection || !is_identity;
            let alignment = aligned.then(|| {
                Arc::new(ParquetAlignment {
                    full_schema: self.schema.clone(),
                    full_projection: full_proj.clone(),
                    promoted_filters,
                    phys_col_to_inner_pos: physical_to_inner,
                    physical_col_count: phys_len,
                    hive_values: self
                        .hive
                        .per_file_values
                        .get(file_idx)
                        .cloned()
                        .unwrap_or_default(),
                })
            });
            let mut local_bloom_state = bloom::BloomProbeState::default();
            let mut local_page_state = PageIndexProbeState::default();
            let (bloom_state, page_state) = if is_identity {
                (&mut shared_bloom_state, &mut shared_page_state)
            } else {
                (&mut local_bloom_state, &mut local_page_state)
            };
            let excludes = |rg: &[Option<ColumnStats>]| {
                sparse.excludes(rg)
                    || can_prune_with_filters(&phys_zone_filters, &self.physical_schema, rg)
            };
            // Sending only some footers makes every file lazy. An owned file can still
            // use the eager reader's bounded stride if it alone supplies enough groups
            // after pruning. Never let a worker-local filter change a shared split list.
            let threshold = parallel_row_group_threshold(drivers);
            let whole_groups = owned.is_some()
                && is_identity
                && cf.rg_stats.len() >= threshold
                && cf
                    .rg_stats
                    .iter()
                    .filter(|rg| !excludes(rg))
                    .take(threshold)
                    .count()
                    == threshold;
            self.plan_cached_file_row_groups(
                cf,
                &FileRowGroupPlan {
                    file_schema: &cf.file_schema,
                    projection: &file_projection,
                    morsel_projection: Some(file_projection.clone()),
                    page_predicates: &page_predicates,
                    planned_columns: &planned_columns,
                    runtime_filters: &runtime_filters,
                    scan_filters: &scan_filters,
                    filter_feedback: feedback.as_ref(),
                    alignment: alignment.as_ref(),
                    m_size,
                    whole_groups,
                    file_prefetch: enable_prefetch
                        && cf.resident_object().is_none()
                        && !crate::parquet_variant::has_nested_parquet_fields(&cf.metadata)
                        && (!file_projection.is_empty()
                            || !scan_filters.is_empty()
                            || !runtime_filters.is_empty()),
                },
                excludes,
                bloom_state,
                page_state,
                &mut stats,
                &mut rg_plans,
                &mut pending,
            )?;
        }

        Ok((self.finish_morsels(pending, rg_plans), stats))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Row-group planning threads file metadata, shared Bloom and page-index state, stats, and prefetch accumulators"
    )]
    fn plan_cached_file_row_groups(
        &self,
        cf: &CachedParquetFile,
        plan: &FileRowGroupPlan<'_>,
        skip_rg: impl Fn(&[Option<ColumnStats>]) -> bool,
        bloom_state: &mut bloom::BloomProbeState,
        page_state: &mut PageIndexProbeState,
        stats: &mut ScanPlanStats,
        rg_plans: &mut Vec<RgPrefetchPlan>,
        pending: &mut Vec<(PlannedParquetMorsel, Option<usize>)>,
    ) -> exn::Result<(), IoError> {
        let meta = cf.metadata.as_ref();
        let file_key: Arc<str> = Arc::from(cf.key.as_str());
        let full_schema = Arc::new(plan.file_schema.clone());
        let morsel_projection: Option<Arc<[usize]>> =
            plan.morsel_projection.as_deref().map(Arc::from);
        let mut file_row_offset = 0u64;
        let mut file_had_surviving_rg = false;

        for rg_idx in 0..meta.num_row_groups() {
            stats.total_row_groups += 1;
            let rg_meta = meta.row_group(rg_idx);
            let rg_rows = row_group_rows(rg_meta)?;
            let rg_offset = file_row_offset;
            file_row_offset += rg_rows as u64;

            if skip_rg(&cf.rg_stats[rg_idx])
                || bloom::excludes(
                    cf,
                    rg_idx,
                    plan.page_predicates,
                    self.object_store.as_ref(),
                    self.object_store_opts.coalesce,
                    bloom_state,
                )?
            {
                stats.pruned_row_groups += 1;
                continue;
            }
            // Page-index reads from object storage are synchronous round trips, so a
            // column whose index stops rejecting pages is no longer probed. Local reads
            // cost a `pread` and always probe.
            let pages = cf.plan_pages(
                rg_idx,
                plan.planned_columns,
                &cf.page_predicates_for_group(rg_idx, plan.file_schema, plan.page_predicates),
                self.object_store.as_ref(),
                self.object_store_opts.coalesce,
                self.object_store.is_some().then_some(&mut *page_state),
            )?;
            if pages.as_ref().is_some_and(|p| p.rows.is_empty()) {
                stats.pruned_row_groups += 1;
                continue;
            }
            file_had_surviving_rg = true;
            let rg_planned_bytes = cf.projected_bytes(rg_meta, plan.planned_columns);
            stats.bytes_scanned += rg_planned_bytes;

            let stride = row_group_stride(rg_rows, plan.m_size, plan.whole_groups);
            let num_morsels_in_rg = if rg_rows == 0 {
                0
            } else {
                rg_rows.div_ceil(stride)
            };
            let slot_id_opt = if plan.file_prefetch && pages.is_none() && num_morsels_in_rg > 0 {
                let rg_plan = build_rg_prefetch_plan(
                    cf,
                    rg_meta,
                    rg_rows,
                    num_morsels_in_rg,
                    plan.projection,
                    plan.file_schema,
                    plan.runtime_filters,
                    plan.scan_filters,
                    plan.filter_feedback,
                    self.object_store_opts.coalesce,
                )?;
                let sid = rg_plans.len();
                rg_plans.push(rg_plan);
                Some(sid)
            } else {
                None
            };

            let mut start = 0usize;
            while start < rg_rows {
                let count = (rg_rows - start).min(stride);
                if pages
                    .as_ref()
                    .is_some_and(|p| !p.intersects(start..start + count))
                {
                    start += count;
                    continue;
                }
                let inner = ParquetMorsel {
                    file_key: Arc::clone(&file_key),
                    row_group_idx: rg_idx,
                    start_row_in_rg: start,
                    num_rows: count,
                    rg_file_row_offset: rg_offset,
                    rg_planned_bytes,
                    rg_rows,
                    projection: morsel_projection.as_ref().map(Arc::clone),
                    struct_leaf_paths: None,
                    full_schema: Arc::clone(&full_schema),
                    delete_positions: None,
                    cached_reader: cf.reader.as_ref().map(Arc::clone),
                    pread_file: cf.pread.clone(),
                    runtime_filters: Arc::clone(plan.runtime_filters),
                    scan_filters: Arc::clone(plan.scan_filters),
                    filter_feedback: plan.filter_feedback.map(Arc::clone),
                    object_store: make_os_morsel_ctx(
                        cf,
                        self.object_store.as_ref(),
                        &self.object_store_opts,
                    ),
                };
                pending.push((
                    PlannedParquetMorsel {
                        inner,
                        alignment: plan.alignment.cloned(),
                        pages: pages.clone(),
                        arrow_cache: cf.arrow_cache.clone(),
                    },
                    slot_id_opt,
                ));
                start += count;
            }
        }
        if !file_had_surviving_rg && meta.num_row_groups() > 0 {
            stats.pruned_files += 1;
        }
        Ok(())
    }

    fn finish_morsels(
        &self,
        pending: Vec<(PlannedParquetMorsel, Option<usize>)>,
        rg_plans: Vec<RgPrefetchPlan>,
    ) -> Vec<IoMorsel> {
        let hub = (!rg_plans.is_empty()).then(|| {
            let store = self
                .object_store
                .as_ref()
                .expect("prefetch requires a store");
            MorselPrefetchHub::new_deferred(
                Arc::clone(store),
                self.object_store_opts.clone(),
                rg_plans,
            )
        });
        pending
            .into_iter()
            .map(|(mut planned, slot)| {
                if let (Some(ctx), Some(hub), Some(slot)) =
                    (&mut planned.inner.object_store, &hub, slot)
                {
                    ctx.prefetch_ticket = Some(hub.new_ticket(slot));
                }
                wrap_planned_morsel(planned)
            })
            .collect()
    }
}

// Charge each planned chunk once, including a column used solely inside an exact filter.
fn scan_chunk_columns(
    projection: &[usize],
    predicates: &[(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
) -> Vec<usize> {
    let mut columns = projection.to_vec();
    columns.extend(predicates.iter().map(|(col, _)| *col));
    columns.sort_unstable();
    columns.dedup();
    columns
}

#[expect(
    clippy::too_many_arguments,
    reason = "Prefetch planning computes stage selectivity across row-group metadata and projection"
)]
fn build_rg_prefetch_plan(
    cf: &CachedParquetFile,
    rg_meta: &RowGroupMetaData,
    rg_rows: usize,
    num_morsels_in_rg: usize,
    proj_indices: &[usize],
    physical_schema: &Schema,
    runtime_filters: &[RuntimeFilter],
    scan_filters: &[Expr],
    filter_feedback: Option<&Arc<AdaptiveFilterFeedback>>,
    coalesce: crate::object_store::CoalesceOptions,
) -> exn::Result<RgPrefetchPlan, IoError> {
    let stages = collect_early_stages(
        proj_indices,
        physical_schema,
        rg_meta,
        Some(cf.metadata.file_metadata()),
        runtime_filters,
        scan_filters,
    );
    let prefetch_col_idxs = select_prefetch_columns(proj_indices, &stages, rg_rows);
    // A filter column whose dictionary is probed first is read only after that probe.
    let dict_first = |column: usize| {
        stages.iter().any(|stage| stage.col_idx == column)
            && morsel::dictionary_first_range(
                rg_meta.column(column),
                &physical_schema.field(column).data_type,
                cf.file_size,
                coalesce,
            )
            .is_some()
    };
    let mut all_cols = Vec::with_capacity(stages.len() + proj_indices.len());
    for column in stages
        .iter()
        .map(|stage| stage.col_idx)
        .chain(proj_indices.iter().copied())
    {
        if !all_cols.contains(&column) {
            all_cols.push(column);
        }
    }
    let (dict_first_cols, rest): (Vec<_>, Vec<_>) =
        all_cols.into_iter().partition(|&c| dict_first(c));
    let (cols, deferred_cols): (Vec<_>, Vec<_>) = rest
        .into_iter()
        .partition(|column| prefetch_col_idxs.contains(column));
    let mut plan = RgPrefetchPlan::from_column_indices(
        cf.key.clone(),
        cf.file_size,
        rg_meta,
        cols,
        num_morsels_in_rg,
    )?;
    if let Some(feedback) = filter_feedback {
        plan.deferred_cols = RgPrefetchPlan::column_ranges(rg_meta, deferred_cols)?;
        plan.dict_first_cols = RgPrefetchPlan::column_ranges(rg_meta, dict_first_cols)?;
        plan.stage_static_sels = stages
            .iter()
            .map(|stage| (stage.col_idx, stage.est_selectivity))
            .collect();
        plan.rg_rows = rg_rows;
        plan.filter_feedback = Some(Arc::clone(feedback));
    }
    Ok(plan)
}

fn make_os_morsel_ctx(
    cf: &CachedParquetFile,
    store: Option<&Arc<dyn ObjectStore>>,
    opts: &ObjectStoreScanOptions,
) -> Option<Box<ObjectStoreMorselContext>> {
    store.map(|store| {
        Box::new(ObjectStoreMorselContext {
            file_metadata: Arc::clone(&cf.metadata),
            file_len: cf.file_size,
            // The footer range can contain the complete object. Reuse that
            // exact snapshot for data pages without a second remote GET.
            store: cf.resident_object().map_or_else(
                || Arc::clone(store),
                |data| {
                    Arc::new(MemoryBytesStore {
                        key: cf.key.clone(),
                        data: data.clone(),
                        local_replay: store.supports_local_replay(),
                    })
                },
            ),
            opts: opts.clone(),
            prefetch_ticket: None,
        })
    })
}
