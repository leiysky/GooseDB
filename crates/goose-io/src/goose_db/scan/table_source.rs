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

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use exn::Result;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::WireGrantEntry;

use super::extract_ordered_i128_bounds;
use super::prefetch::check_coalesce_whole_col;
use super::prefetch::estimate_col_selectivity;
use super::GooseFilterStage;
use super::GooseMorsel;
use super::GooseMorselLease;
use super::GooseMorselSourceCtx;
use super::GooseStageScan;
use super::GooseTableSource;
use super::SharedStripeMeta;
use super::SortedStripeBounds;
use crate::goose_db::catalog::encode_snapshot_fb;
use crate::goose_db::catalog::MergedColumnSummary;
use crate::goose_db::catalog::OwnedCatalog;
use crate::goose_db::catalog::OwnedTableEntry;
use crate::goose_db::catalog::StripeRun;
use crate::goose_db::root::LocationReader;
use crate::goose_db::skip_index::bloom_excludes;
use crate::goose_db::stripe::DistinctCount;
use crate::goose_db::write::GooseWriteOptions;
use crate::parquet_decoder::EarlyPredicate;
use crate::prefetch::MorselPrefetchHub;
use crate::prefetch::ObjectStoreScanMode;
use crate::prefetch::RgPrefetchPlan;
use crate::stage_scan::encode_io_stage_scan;
use crate::stage_scan::IoStageScanPayload;
use crate::IoError;

impl TableSource for GooseTableSource {
    fn prefers_cache_affinity(&self) -> bool {
        true
    }

    fn host_page_cache(&self) -> bool {
        matches!(self.reader, LocationReader::Local(_))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_scan_input_bytes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        let tv = self.table_view().ok()?;
        let cols: Vec<usize> = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.len()).collect());
        if filters.is_empty() {
            let mut bytes = 0u64;
            for &idx in &cols {
                if let Some(sum) = tv.loc.column_summaries.get(idx) {
                    bytes = bytes.saturating_add(sum.storage_bytes);
                }
            }
            return Some(bytes);
        }
        let mut bytes = 0u64;
        for s_idx in 0..tv.num_stripes() {
            let sv = tv.stripe(s_idx).ok()?;
            if self.prune(sv, filters).unwrap_or(false) {
                continue;
            }
            for &idx in &cols {
                if let Ok(col) = sv.column(idx) {
                    bytes = bytes.saturating_add(col.storage_bytes());
                }
            }
        }
        Some(bytes)
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        Some(self.table_view().ok()?.loc.total_rows)
    }

    fn integer_bounds(&self, name: &str) -> Option<(i128, i128)> {
        let stats = self.column_stats(name)?;
        Some((
            stats.min_value?.as_integer()?,
            stats.max_value?.as_integer()?,
        ))
    }

    fn replayable_integer_bounds(&self, split: &IoMorsel, output: usize) -> Option<(i64, i64)> {
        if !matches!(self.reader, LocationReader::Local(_)) {
            return None;
        }
        let gm = split.downcast_custom::<GooseMorsel>()?;
        if !gm.stages.is_empty()
            || gm.page_range.is_some()
            || gm.delete_positions.is_some()
            || gm.pushed_agg.is_some()
        {
            return None;
        }
        let local_idx = *gm.projection.get(output)?;
        let field = gm.schema.fields.get(local_idx)?;
        if !matches!(
            field.data_type,
            goose_ir::DataType::Int32 | goose_ir::DataType::Int64
        ) {
            return None;
        }
        let stripe_col = *gm.needed_cols.get(local_idx)?;
        let sv = gm
            .catalog
            .stripe_by_loc(gm.stripe_run, gm.stripe_local_idx)
            .ok()?;
        let st = sv.column(stripe_col).ok()?.stats(&field.data_type).ok()?;
        if st.null_count != Some(0) {
            return None;
        }
        let lo = i64::try_from(st.min?.as_integer()?).ok()?;
        let hi = i64::try_from(st.max?.as_integer()?).ok()?;
        (lo <= hi).then_some((lo, hi))
    }

    fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
        self.schema.fields.get(index)?;
        Some(
            self.table_view()
                .ok()?
                .loc
                .column_summaries
                .get(index)?
                .logical_bytes,
        )
    }

    fn column_stats(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
        let index = self.schema.index_of(name)?;
        self.stats_cache
            .get(index)?
            .get_or_init(|| {
                let tv = self.table_view().ok()?;
                let sum = tv.loc.column_summaries.get(index)?;
                let mut stats = crate::stats::planning_stats(std::iter::once(Some((
                    tv.loc.total_rows,
                    crate::stats::ColumnStats {
                        min: sum.min.clone(),
                        max: sum.max.clone(),
                        null_count: Some(sum.null_count),
                    },
                ))))?;
                stats.distinct_count = self.cached_ndv(index).map(|n| n.including_null);
                Some(stats)
            })
            .clone()
    }

    fn distinct_estimate(&self, name: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        let index = self.schema.index_of(name)?;
        Some(self.cached_ndv(index)?.including_null)
    }

    fn equi_join_distinct_estimate(&self, name: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        let index = self.schema.index_of(name)?;
        Some(self.cached_ndv(index)?.non_null)
    }

    fn estimated_equality_rows(&self, name: &str, value: &goose_ir::ScalarValue) -> Option<f64> {
        let index = self.schema.index_of(name)?;
        if value.is_null()
            || value.data_type().is_float()
            || self.schema.field(index).data_type != value.data_type()
        {
            return None;
        }
        let tv = self.table_view().ok()?;
        let mut selected = 0.0f64;
        for s_idx in 0..tv.num_stripes() {
            let sv = tv.stripe(s_idx).ok()?;
            let col = sv.column(index).ok()?;
            let st = col.stats(&self.schema.field(index).data_type).ok()?;
            let rows = sv.num_rows().checked_sub(st.null_count?)?;
            if rows == 0 {
                continue;
            }
            let (lo, hi) = (st.min.as_ref()?, st.max.as_ref()?);
            if !value.sql_partial_cmp(lo)?.is_lt() && !value.sql_partial_cmp(hi)?.is_gt() {
                let ndv = if lo == hi {
                    1
                } else {
                    match col.distinct_count()? {
                        DistinctCount::Exact(n) | DistinctCount::Approximate(n) => n,
                    }
                };
                selected += rows as f64 / ndv.max(1) as f64;
            }
        }
        Some(selected)
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.table_view().ok()?.loc.total_storage_bytes)
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        Some(goose_ir::stats::Estimate::Exact {
            value: self.table_view().ok()?.loc.total_rows,
            source: goose_ir::stats::Provenance::NativeCatalog,
        })
    }

    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn storage_credentials_wire(&self) -> Vec<WireGrantEntry> {
        self.credentials.to_wire_entries()
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> Result<Option<Vec<u8>>, IoError> {
        let tv = self.table_view()?;
        let mut kept_stripes = Vec::new();
        let mut pre_pruned = self.pre_pruned;
        let mut total_rows = 0u64;
        let mut total_storage_bytes = 0u64;
        for s_idx in 0..tv.num_stripes() {
            let sv = tv.stripe(s_idx)?;
            if self.prune(sv, filters)? {
                pre_pruned += 1;
            } else {
                let owned = sv.to_owned_meta(&self.schema)?;
                total_rows = total_rows.saturating_add(owned.num_rows);
                for c in &owned.columns {
                    total_storage_bytes = total_storage_bytes.saturating_add(c.storage_bytes());
                }
                kept_stripes.push(owned);
            }
        }
        let mut mini = OwnedCatalog::default();
        let entry = OwnedTableEntry {
            name: self.table_name.clone(),
            schema: tv.loc.schema.clone(),
            next_stripe_id: tv.loc.next_stripe_id,
            total_rows,
            total_storage_bytes,
            stripes: kept_stripes,
            column_summaries: vec![MergedColumnSummary::default(); self.schema.len()],
            options: GooseWriteOptions::default(),
            metadata: BTreeMap::new(),
            sort_keys: Vec::new(),
        };
        mini.tables.insert(self.table_name.clone(), entry);
        let catalog_fb = encode_snapshot_fb(&mini)?;
        let scan = GooseStageScan {
            location: self.location.clone(),
            table_name: self.table_name.clone(),
            data_end: self.data_end,
            pre_pruned,
            catalog_fb,
        };
        let payload = IoStageScanPayload::Goose(scan);
        Ok(Some(encode_io_stage_scan(
            &payload,
            &[],
            self.credentials.location_policy().http,
        )?))
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_for_drivers(projection, filters, &[], morsel_size, 1)
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        crate::parquet_reader::parquet_supports_exact_filter(&self.schema, expr)
    }
    fn supports_exact_runtime_filter(&self, filter: &RuntimeFilter) -> bool {
        crate::parquet_reader::parquet_supports_exact_runtime_filter(&self.schema, filter)
    }
    fn supports_unprojected_filters(&self) -> bool {
        true
    }

    fn plan_morsels_with_runtime_filters(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_for_drivers(projection, filters, runtime_filters, morsel_size, 1)
    }

    fn plan_morsels_for_drivers(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        _morsel_size: usize,
        drivers: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let tv = self.table_view()?;
        let mut combined = filters.to_vec();
        combined.extend(
            runtime_filters
                .iter()
                .map(|rf| rf.to_zone_map_expr_for_schema(&self.schema)),
        );
        let eligible: Vec<_> = filters
            .iter()
            .filter(|expr| self.supports_exact_filter(expr))
            .cloned()
            .collect();
        let mut predicates = crate::parquet_reader::collect_table_early_predicates(
            &self.schema,
            runtime_filters,
            &eligible,
        );
        let projection = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.len()).collect());
        let fields = projection
            .iter()
            .map(|&i| {
                self.schema
                    .fields
                    .get(i)
                    .cloned()
                    .ok_or_else(|| IoError::invalid_sql("Invalid Goose scan projection"))
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let output_schema = Arc::new(Schema::new(fields));
        let mut needed = projection.clone();
        needed.extend(predicates.iter().map(|(idx, _)| *idx));
        needed.sort_unstable();
        needed.dedup();
        let local = |i: &usize| needed.binary_search(i).expect("planned column");
        let projection = projection.iter().map(local).collect::<Vec<_>>();
        for (i, _) in &mut predicates {
            *i = local(i);
        }
        let schema = Arc::new(Schema::new(
            needed
                .iter()
                .map(|&i| self.schema.field(i).clone())
                .collect(),
        ));
        let num_stripes = tv.num_stripes();
        let mut stripe_row_offsets = Vec::with_capacity(num_stripes);
        let mut row_acc = 0u64;
        for s_idx in 0..num_stripes {
            stripe_row_offsets.push(row_acc);
            row_acc = row_acc.saturating_add(tv.stripe(s_idx)?.num_rows());
        }
        let mut stats = ScanPlanStats {
            total_files: num_stripes.saturating_add(self.pre_pruned),
            pruned_files: self.pre_pruned,
            ..Default::default()
        };
        struct SurvivingStripe {
            run: StripeRun,
            local_idx: usize,
            stripe_id: u64,
            stripe_row_offset: u64,
            num_rows: usize,
            est_bytes: u64,
            /// Common page count across all needed columns when every needed column uses `Paged`
            /// layout with `>= 2` pages (eligible for sub-stripe page-range morsel splitting).
            split_pages: Option<usize>,
        }
        // Narrow the stripe scan window in O(log S) when any conjunctive predicate targets a
        // column with monotonic non-decreasing stripe bounds.
        let mut stripe_lo = 0usize;
        let mut stripe_hi = num_stripes;
        let mut bounds_for_pages: Option<&SortedStripeBounds> = None;
        if num_stripes >= 8 && !predicates.is_empty() {
            for (local_col, preds) in &predicates {
                let orig_col = needed[*local_col];
                let col_type = &self.schema.field(orig_col).data_type;
                let Some((lo_b, hi_b)) = extract_ordered_i128_bounds(preds, col_type) else {
                    continue;
                };
                if let Some(sb) = self.sorted_stripe_bounds(orig_col) {
                    bounds_for_pages = Some(sb);
                    if let (Some(l), Some(h)) = (lo_b, hi_b) {
                        if l > h {
                            stripe_lo = num_stripes;
                            stripe_hi = num_stripes;
                            break;
                        }
                    }
                    if let Some(l) = lo_b {
                        let c_lo = sb.maxs.partition_point(|&mx| mx < l);
                        stripe_lo = stripe_lo.max(c_lo);
                    }
                    if let Some(h) = hi_b {
                        let c_hi = sb.mins.partition_point(|&mn| mn <= h);
                        stripe_hi = stripe_hi.min(c_hi);
                    }
                    if stripe_lo >= stripe_hi {
                        stripe_lo = num_stripes;
                        stripe_hi = num_stripes;
                        break;
                    }
                }
            }
        }
        if let Some(sb) = bounds_for_pages {
            let skipped_stripes = stripe_lo + (num_stripes - stripe_hi);
            if skipped_stripes > 0 {
                stats.pruned_files += skipped_stripes;
                let skipped_pages = sb.prefix_pages[stripe_lo]
                    + (sb.prefix_pages[num_stripes] - sb.prefix_pages[stripe_hi]);
                if skipped_pages > 0 {
                    self.scan_metrics
                        .total_pages
                        .fetch_add(skipped_pages, Ordering::Relaxed);
                    self.scan_metrics
                        .pruned_pages
                        .fetch_add(skipped_pages, Ordering::Relaxed);
                }
            }
        }

        let mut surviving = Vec::with_capacity(stripe_hi.saturating_sub(stripe_lo));
        for (s_idx, &stripe_row_offset) in stripe_row_offsets
            .iter()
            .enumerate()
            .take(stripe_hi)
            .skip(stripe_lo)
        {
            let (run, local_idx) = tv.locate_stripe(s_idx)?;
            let sv = self.catalog.stripe_by_loc(run, local_idx)?;
            // A stripe Bloom filter proves that no row equals any probed literal.
            let bloom_pruned = || {
                predicates.iter().any(|(local_col, preds)| {
                    sv.column(needed[*local_col])
                        .ok()
                        .and_then(|c| c.bloom_filter())
                        .is_some_and(|f| {
                            bloom_excludes(f, &schema.field(*local_col).data_type, preds)
                        })
                })
            };
            if self.prune(sv, &combined)? || bloom_pruned() {
                stats.pruned_files += 1;
                for c_idx in 0..sv.num_columns() {
                    if let Ok(p) = sv.column(c_idx).and_then(|c| c.paged_meta()) {
                        let p_cnt = u64::from(p.page_count);
                        self.scan_metrics
                            .total_pages
                            .fetch_add(p_cnt, Ordering::Relaxed);
                        self.scan_metrics
                            .pruned_pages
                            .fetch_add(p_cnt, Ordering::Relaxed);
                        break;
                    }
                }
                continue;
            }
            let mut est_bytes = 0u64;
            let mut split_pages: Option<usize> = None;
            let mut all_paged_splittable = !needed.is_empty();
            for &col_i in &needed {
                let col_v = sv.column(col_i)?;
                est_bytes = est_bytes.saturating_add(col_v.storage_bytes());
                if all_paged_splittable {
                    if let Ok(p) = col_v.paged_meta() {
                        let pc = p.page_count as usize;
                        if pc == 0 {
                            all_paged_splittable = false;
                        } else if let Some(prev) = split_pages {
                            if prev != pc {
                                all_paged_splittable = false;
                            }
                        } else {
                            split_pages = Some(pc);
                        }
                    } else {
                        all_paged_splittable = false;
                    }
                }
            }
            stats.bytes_scanned = stats.bytes_scanned.saturating_add(est_bytes);
            surviving.push(SurvivingStripe {
                run,
                local_idx,
                stripe_id: sv.stripe_id(),
                stripe_row_offset,
                num_rows: sv.num_rows() as usize,
                est_bytes,
                split_pages: all_paged_splittable.then_some(split_pages).flatten(),
            });
        }

        // Mirror Parquet's `parallel_row_group_threshold(drivers) = 2 * drivers`: when fewer
        // stripes survive than needed to saturate drivers, split paged stripes along aligned
        // page boundaries into disjoint `[p_start..p_end)` morsels.
        let target_morsels = if drivers <= 1 || drivers == usize::MAX {
            0
        } else {
            drivers.saturating_mul(2)
        };
        let is_single_stripe_eq_lookup = surviving.len() == 1
            && predicates.iter().any(|(_, ps)| {
                ps.iter().any(|p| {
                    matches!(
                        p,
                        EarlyPredicate::Cmp {
                            op: goose_ir::BinaryOp::Eq,
                            ..
                        }
                    )
                })
            });
        let split_stride: Option<usize> = if target_morsels > surviving.len()
            && !surviving.is_empty()
            && !is_single_stripe_eq_lookup
            && surviving
                .iter()
                .any(|s| s.split_pages.is_some_and(|p| p >= 2))
        {
            let total_pages: usize = surviving.iter().map(|s| s.split_pages.unwrap_or(1)).sum();
            let min_grain = if matches!(self.reader, LocationReader::Local(_)) {
                1
            } else {
                4
            };
            Some(total_pages.div_ceil(target_morsels).max(min_grain))
        } else {
            None
        };

        let mut morsels = Vec::with_capacity(surviving.len().max(target_morsels));
        let remote_store = match &self.reader {
            LocationReader::Remote(store)
                if self.scan_options.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced
                    && !needed.is_empty()
                    && !(surviving.len() == 1 && is_single_stripe_eq_lookup) =>
            {
                Some(Arc::clone(store))
            }
            _ => None,
        };
        let mut prefetch_plans: Vec<RgPrefetchPlan> = if remote_store.is_some() {
            Vec::with_capacity(surviving.len())
        } else {
            Vec::new()
        };
        let mut morsel_slot_ids: Vec<Option<usize>> = if remote_store.is_some() {
            Vec::with_capacity(surviving.len().max(target_morsels))
        } else {
            Vec::new()
        };
        let mut projected_local_set = vec![false; needed.len()];
        for &p in &projection {
            projected_local_set[p] = true;
        }
        let filter_feedback = (!predicates.is_empty())
            .then(|| crate::table_source::AdaptiveFilterFeedback::new(self.schema.len()));
        let source_ctx = Arc::new(GooseMorselSourceCtx {
            reader: self.reader.clone(),
            scan_options: self.scan_options.clone(),
            scan_metrics: Arc::clone(&self.scan_metrics),
            scratch_pool: Arc::new(parking_lot::Mutex::new(Vec::new())),
        });
        let max_col_prefetch_bytes = self.scan_options.max_prefetch_bytes.max(16 << 20);
        let mut morsel_shared_metas: Vec<Option<Arc<SharedStripeMeta>>> =
            Vec::with_capacity(surviving.len().max(target_morsels));

        for s in surviving {
            let sv = self.catalog.stripe_by_loc(s.run, s.local_idx)?;
            let mut stripe_stages = Vec::with_capacity(predicates.len());
            for (local_col, preds) in &predicates {
                let orig_col = needed[*local_col];
                let col_type = &self.schema.field(orig_col).data_type;
                let is_projected = projected_local_set[*local_col];
                if !is_projected {
                    if let Ok(st) = sv.column(orig_col).and_then(|c| c.stats(col_type)) {
                        if super::packed_exec::stripe_always_true_by_predicates(
                            &st,
                            s.num_rows as u64,
                            col_type,
                            preds,
                        ) {
                            continue;
                        }
                    }
                }
                let is_unprojected_advisory = !is_projected
                    && preds
                        .iter()
                        .all(|p| matches!(p, EarlyPredicate::Runtime(rf) if rf.is_advisory()));
                let est_selectivity = estimate_col_selectivity(sv, orig_col, col_type, preds);
                stripe_stages.push(GooseFilterStage {
                    local_col: *local_col,
                    orig_col,
                    est_selectivity,
                    is_unprojected_advisory,
                    preds: preds.clone(),
                });
            }
            stripe_stages.sort_by(|a, b| {
                a.est_selectivity
                    .total_cmp(&b.est_selectivity)
                    .then_with(|| a.orig_col.cmp(&b.orig_col))
            });

            let morsel_count = if stripe_stages.is_empty() && projection.is_empty() {
                1
            } else {
                match (split_stride, s.split_pages) {
                    (Some(stride), Some(p_cnt)) if p_cnt > stride => p_cnt.div_ceil(stride),
                    _ => 1,
                }
            };
            let slot_id = if remote_store.is_some() {
                let mut active_local_cols = Vec::with_capacity(needed.len());
                for st in &stripe_stages {
                    if !active_local_cols.contains(&st.local_col) {
                        active_local_cols.push(st.local_col);
                    }
                }
                for &p in &projection {
                    if !active_local_cols.contains(&p) {
                        active_local_cols.push(p);
                    }
                }
                let expected_surviving = if stripe_stages.is_empty() {
                    s.num_rows as f64
                } else {
                    stripe_stages
                        .iter()
                        .map(|st| st.est_selectivity)
                        .product::<f64>()
                        * (s.num_rows as f64)
                };
                let mut plan_cols: Vec<(usize, u64, usize)> = Vec::new();
                let mut deferred_cols: Vec<(usize, u64, usize)> = Vec::new();
                let push_col = |local_i: usize, dst: &mut Vec<(usize, u64, usize)>| {
                    let orig_col = needed[local_i];
                    if dst.iter().any(|&(c, ..)| c == orig_col) {
                        return;
                    }
                    if let Ok(p) = sv.column(orig_col).and_then(|c| c.paged_meta()) {
                        if let Some(contiguous_len) = check_coalesce_whole_col(&p)
                            .filter(|&len| len <= max_col_prefetch_bytes)
                        {
                            dst.push((orig_col, p.data_offset, contiguous_len));
                        }
                    }
                };
                if stripe_stages.is_empty() || expected_surviving >= 1.0 {
                    for &lc in &active_local_cols {
                        push_col(lc, &mut plan_cols);
                    }
                } else {
                    let mut running = s.num_rows as f64;
                    let mut eager_cut = 0usize;
                    for (idx, st) in stripe_stages.iter().enumerate() {
                        push_col(st.local_col, &mut plan_cols);
                        running *= st.est_selectivity;
                        eager_cut = idx + 1;
                        if running < 1.0 {
                            break;
                        }
                    }
                    for st in &stripe_stages[eager_cut..] {
                        if !plan_cols.iter().any(|&(c, ..)| c == st.orig_col) {
                            push_col(st.local_col, &mut deferred_cols);
                        }
                    }
                    for &lc in &projection {
                        let orig = needed[lc];
                        if !plan_cols.iter().any(|&(c, ..)| c == orig) {
                            push_col(lc, &mut deferred_cols);
                        }
                    }
                }
                if plan_cols.is_empty() && deferred_cols.is_empty() {
                    None
                } else {
                    let stage_static_sels = stripe_stages
                        .iter()
                        .map(|st| (st.orig_col, st.est_selectivity))
                        .collect();
                    let id = prefetch_plans.len();
                    prefetch_plans.push(RgPrefetchPlan {
                        file_key: self.location.clone(),
                        file_len: self.data_end,
                        cols: plan_cols,
                        morsel_count,
                        deferred_cols,
                        dict_first_cols: Vec::new(),
                        stage_static_sels,
                        rg_rows: s.num_rows,
                        filter_feedback: filter_feedback.clone(),
                    });
                    Some(id)
                }
            } else {
                None
            };

            let narrow_init = vec![false; needed.len()];
            if let (Some(stride), Some(p_cnt)) = (split_stride, s.split_pages) {
                if p_cnt > stride {
                    let shared_meta = Arc::new(SharedStripeMeta {
                        cols: parking_lot::Mutex::new(vec![None; needed.len()]),
                        remaining_morsels: std::sync::atomic::AtomicUsize::new(morsel_count),
                    });
                    let mut p_start = 0usize;
                    while p_start < p_cnt {
                        let p_end = (p_start + stride).min(p_cnt);
                        let frac_pages = p_end - p_start;
                        let sub_rows = ((s.num_rows as u128 * frac_pages as u128) / p_cnt as u128)
                            .max(1) as usize;
                        let sub_bytes =
                            ((u128::from(s.est_bytes) * frac_pages as u128) / p_cnt as u128) as u64;
                        if remote_store.is_some() {
                            morsel_slot_ids.push(slot_id);
                        }
                        morsel_shared_metas.push(Some(Arc::clone(&shared_meta)));
                        let raw_preds: Vec<_> = stripe_stages
                            .iter()
                            .map(|st| (st.local_col, st.preds.clone()))
                            .collect();
                        morsels.push(GooseMorsel {
                            source_ctx: Arc::clone(&source_ctx),
                            location: self.location.clone(),
                            catalog: self.catalog.clone(),
                            stripe_run: s.run,
                            stripe_local_idx: s.local_idx,
                            stripe_id: s.stripe_id,
                            stripe_row_offset: s.stripe_row_offset,
                            delete_positions: None,
                            num_rows: s.num_rows,
                            estimated_rows: sub_rows,
                            page_range: Some((p_start, p_end)),
                            shared_meta: Some(Arc::clone(&shared_meta)),
                            lease: GooseMorselLease::new(None, None),
                            estimated_bytes: sub_bytes,
                            needed_cols: needed.clone(),
                            schema: schema.clone(),
                            predicates: raw_preds,
                            stages: stripe_stages.clone(),
                            filter_feedback: filter_feedback.clone(),
                            projection: projection.clone(),
                            output_schema: output_schema.clone(),
                            narrow_decimal_cols: narrow_init.clone(),
                            pushed_agg: None,
                        });
                        p_start = p_end;
                    }
                    continue;
                }
            }
            if remote_store.is_some() {
                morsel_slot_ids.push(slot_id);
            }
            morsel_shared_metas.push(None);
            let raw_preds: Vec<_> = stripe_stages
                .iter()
                .map(|st| (st.local_col, st.preds.clone()))
                .collect();
            morsels.push(GooseMorsel {
                source_ctx: Arc::clone(&source_ctx),
                location: self.location.clone(),
                catalog: self.catalog.clone(),
                stripe_run: s.run,
                stripe_local_idx: s.local_idx,
                stripe_id: s.stripe_id,
                stripe_row_offset: s.stripe_row_offset,
                delete_positions: None,
                num_rows: s.num_rows,
                estimated_rows: s.num_rows,
                page_range: None,
                shared_meta: None,
                lease: GooseMorselLease::new(None, None),
                estimated_bytes: s.est_bytes,
                needed_cols: needed.clone(),
                schema: schema.clone(),
                predicates: raw_preds,
                stages: stripe_stages,
                filter_feedback: filter_feedback.clone(),
                projection: projection.clone(),
                output_schema: output_schema.clone(),
                narrow_decimal_cols: narrow_init,
                pushed_agg: None,
            });
        }

        let hub = remote_store
            .filter(|_| !prefetch_plans.is_empty())
            .map(|store| {
                MorselPrefetchHub::new_deferred(store, self.scan_options.clone(), prefetch_plans)
            });
        for (idx, gm) in morsels.iter_mut().enumerate() {
            let shared = morsel_shared_metas[idx].take();
            let ticket = match (&hub, morsel_slot_ids.get(idx).copied().flatten()) {
                (Some(h), Some(slot_id)) => Some(h.new_ticket(slot_id)),
                _ => None,
            };
            gm.lease = GooseMorselLease::new(shared, ticket);
        }
        let morsels: Vec<IoMorsel> = morsels.into_iter().map(IoMorsel::custom).collect();
        stats.total_row_groups = stats.total_files;
        stats.pruned_row_groups = stats.pruned_files;
        Ok((morsels, stats))
    }

    fn arm_morsels(&self, morsels: &[IoMorsel]) {
        for morsel in morsels {
            if let Some(gm) = morsel.downcast_custom::<GooseMorsel>() {
                if let Some(ticket) = gm.prefetch() {
                    ticket.arm();
                }
            }
        }
    }

    fn release_morsel(&self, morsel: &IoMorsel) {
        if let Some(gm) = morsel.downcast_custom::<GooseMorsel>() {
            gm.release_resources();
        }
    }

    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
        super::cursor::open_goose_morsel_cursor(morsel, None, None, batch_size, max_window_bytes)
    }

    fn create_local_prefetchers(
        &self,
        num_drivers: usize,
    ) -> Vec<Box<dyn goose_vector::LocalScanPrefetcher>> {
        super::local_uring::create_goose_local_prefetchers(&self.reader, num_drivers)
    }

    fn read_morsel(&self, morsel: &IoMorsel, batch_size: usize) -> Result<Vec<RowVector>, IoError> {
        crate::table_source::collect_morsel(self, morsel, batch_size)
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
    ) -> Result<(), IoError> {
        let gm = morsel
            .downcast_custom::<GooseMorsel>()
            .ok_or_else(|| IoError::data_corruption("Expected a Goose morsel"))?;
        let columns = self.morsel_columns(gm)?;
        self.read_v2_stripe_streaming(gm, &columns, batch_size, max_window_bytes, on_batch)
    }
}
