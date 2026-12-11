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

//! Scans of `.goose` data files listed in Apache Iceberg manifests.
//!
//! A file whose columns match the scanned schema exactly and that has no deletes is scanned by
//! its own [`GooseTableSource`] morsels, keeping stripe and page pruning, remote prefetch and
//! filter evaluation. Any other file reads its stripes in row order and adapts each batch:
//! position deletes and deletion vectors, evolved, promoted, partition, default and row
//! lineage columns, then filters and equality deletes. Stripes whose rows are all deleted or
//! whose bounds exclude the filters are skipped before they are read.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::ConstantVector;
use goose_vector::CustomMorsel;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use roaring::RoaringTreemap;

use super::deletes::BoundEqualityDelete;
use super::deletes::EqKeyValue;
use super::deletes::EqualityDeleteSet;
use super::evolution::build_goose_column_mapping;
use super::evolution::planned_leaves;
use super::evolution::promote_vector;
use super::evolution::widen_scalar_stat;
use super::evolution::FileColumnSource;
use super::IcebergTableSource;
use super::TrackedFile;
use crate::error::IoError;
use crate::goose_db::GooseDb;
use crate::goose_db::GooseTableSource;
use crate::parquet_decoder::eval_early_predicates;
use crate::parquet_decoder::EarlyPredicate;
use crate::parquet_reader::collect_table_early_predicates;
use crate::prefetch::ObjectStoreScanOptions;
use crate::runtime_filter::RuntimeFilter;
use crate::runtime_filter::RuntimeFilterKind;
use crate::stats::can_prune_with_filters;
use crate::stats::ColumnStats;
use crate::table_source::IoMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

/// An opened `.goose` data file and the row layout of its stripes.
pub(super) struct GooseDataFile {
    pub(super) source: Arc<GooseTableSource>,
    /// Iceberg field IDs of the stored columns, when the writer assigned them.
    field_ids: Option<Vec<u32>>,
    /// `stripe_id -> (first_row, num_rows, stripe_idx)`, positions counted in row order.
    pub(super) stripes: HashMap<u64, (u64, u64, usize)>,
}

impl GooseDataFile {
    pub(super) fn open(db: &GooseDb, opts: &ObjectStoreScanOptions) -> exn::Result<Self, IoError> {
        let source = db
            .open_table("iceberg_goose_data_file", None)?
            .with_scan_options(opts.clone());
        let field_ids = if source.has_assigned_field_ids()? {
            Some(source.field_ids()?)
        } else {
            None
        };
        let mut stripes = HashMap::new();
        let mut first_row = 0_u64;
        for (stripe_idx, (stripe_id, rows)) in source.stripe_rows()?.into_iter().enumerate() {
            stripes.insert(stripe_id, (first_row, rows, stripe_idx));
            first_row = first_row
                .checked_add(rows)
                .ok_or_else(|| IoError::overflow("Goose data file row count overflow"))?;
        }
        Ok(Self {
            source: Arc::new(source),
            field_ids,
            stripes,
        })
    }
}

/// Per-file work that turns stored `.goose` batches into rows of the scanned schema.
pub(super) struct GooseAdaptPlan {
    full_schema: Schema,
    projection: Vec<usize>,
    output_schema: Arc<Schema>,
    column_sources: Vec<FileColumnSource>,
    /// Stored column read into position `i` of each batch.
    file_columns: Vec<usize>,
    delete_positions: Option<Arc<RoaringTreemap>>,
    eq_deletes: Vec<BoundEqualityDelete>,
    predicates: Vec<(usize, Vec<EarlyPredicate>)>,
    runtime_filters: Arc<Vec<RuntimeFilter>>,
}

/// A scan split over one `.goose` data file of an Iceberg table. `inner` is a split of the
/// file's own source; `adapt` is absent when its batches already have the scanned schema.
#[derive(Clone)]
pub(crate) struct IcebergGooseMorsel {
    pub(super) file: Arc<GooseDataFile>,
    pub(super) inner: IoMorsel,
    pub(super) adapt: Option<Arc<GooseAdaptPlan>>,
    /// Position in the file of the first row `inner` reads.
    pub(super) first_row: u64,
}

impl fmt::Debug for IcebergGooseMorsel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergGooseMorsel")
            .field("inner", &self.inner)
            .field("adapted", &self.adapt.is_some())
            .field("first_row", &self.first_row)
            .finish()
    }
}

impl IcebergGooseMorsel {
    fn inner(&self) -> Option<&dyn CustomMorsel> {
        match &self.inner {
            IoMorsel::Custom(inner) => Some(inner.as_ref()),
            IoMorsel::Memory(_) => None,
        }
    }
}

impl CustomMorsel for IcebergGooseMorsel {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn waiting_for_io(&self) -> bool {
        self.inner().is_some_and(CustomMorsel::waiting_for_io)
    }

    fn pending_io_signal(&self) -> Option<(Arc<dyn goose_vector::IoWakeSignal>, u64)> {
        self.inner()?.pending_io_signal()
    }

    fn io_state(&self) -> goose_vector::MorselIoState {
        self.inner()
            .map_or(goose_vector::MorselIoState::Ready, CustomMorsel::io_state)
    }

    fn estimated_rows(&self) -> usize {
        self.inner.estimated_rows()
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        self.inner()?.planned_scan_bytes()
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        self.inner()?.estimated_storage_bytes()
    }

    fn locality_key(&self) -> Option<&str> {
        self.inner()?.locality_key()
    }

    fn locality_offset(&self) -> u64 {
        self.inner().map_or(0, CustomMorsel::locality_offset)
    }

    fn locality_sub_id(&self) -> u64 {
        self.inner().map_or(0, CustomMorsel::locality_sub_id)
    }
}

/// The scan inputs shared by every data file of one plan.
pub(super) struct GooseScanRequest<'a> {
    pub(super) projection: Option<&'a [usize]>,
    pub(super) proj_indices: &'a [usize],
    pub(super) filters: &'a [Expr],
    pub(super) runtime_filters: &'a [RuntimeFilter],
    pub(super) zone_filters: &'a [Expr],
    pub(super) rf_arc: &'a Arc<Vec<RuntimeFilter>>,
    pub(super) morsel_size: usize,
    pub(super) drivers: usize,
}

/// Number of positions in `[start, start + len)` that `deleted` holds.
fn deleted_in_range(deleted: &RoaringTreemap, start: u64, len: u64) -> u64 {
    if len == 0 {
        return 0;
    }
    let below = |end: u64| end.checked_sub(1).map_or(0, |last| deleted.rank(last));
    below(start.saturating_add(len)) - below(start)
}

/// Stripe bounds of the scanned columns, derived through the file's column mapping.
fn adapted_stripe_stats(
    sources: &[FileColumnSource],
    schema: &Schema,
    stored: &[Option<ColumnStats>],
    rows: u64,
) -> Vec<Option<ColumnStats>> {
    sources
        .iter()
        .take(schema.len())
        .enumerate()
        .map(|(table_idx, source)| match source {
            FileColumnSource::Direct { file_col_idx } => stored.get(*file_col_idx)?.clone(),
            FileColumnSource::Promoted { file_col_idx, .. } => {
                let target = &schema.field(table_idx).data_type;
                let stats = stored.get(*file_col_idx)?.clone()?;
                Some(ColumnStats {
                    min: stats.min.and_then(|v| widen_scalar_stat(v, target)),
                    max: stats.max.and_then(|v| widen_scalar_stat(v, target)),
                    null_count: stats.null_count,
                })
            }
            FileColumnSource::Constant(value) if value.is_null() => Some(ColumnStats {
                min: None,
                max: None,
                null_count: Some(rows),
            }),
            FileColumnSource::Constant(value) => Some(ColumnStats::exact(value.clone())),
            FileColumnSource::Lineage { .. } | FileColumnSource::Nested { .. } => None,
        })
        .collect()
}

impl IcebergTableSource {
    pub(super) fn store_goose_file(
        &self,
        resolved_key: String,
        file: Arc<GooseDataFile>,
    ) -> Arc<GooseDataFile> {
        let mut guard = self.goose_cache.write();
        match guard.entry(resolved_key) {
            std::collections::hash_map::Entry::Occupied(entry) => Arc::clone(entry.get()),
            std::collections::hash_map::Entry::Vacant(slot) => {
                self.footer_reads
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Arc::clone(slot.insert(file))
            }
        }
    }

    /// Opens a `.goose` data file once per source. A manifest length opens a remote file
    /// with a single tail read and no length request.
    pub(super) fn load_goose_cached(
        &self,
        resolved_key: &str,
        known_len: Option<u64>,
    ) -> exn::Result<Arc<GooseDataFile>, IoError> {
        if let Some(file) = self.goose_cache.read().get(resolved_key) {
            return Ok(Arc::clone(file));
        }
        let db = match (&self.store, known_len) {
            (Some(store), Some(len)) => {
                GooseDb::inspect_remote_with_len(resolved_key, Arc::clone(store), len, None)?
            }
            (Some(store), None) => GooseDb::inspect_with_store(resolved_key, Arc::clone(store))?,
            (None, _) => GooseDb::inspect_location(resolved_key, self.storage_credentials.clone())?,
        };
        let file = Arc::new(GooseDataFile::open(&db, &self.object_store_opts)?);
        Ok(self.store_goose_file(resolved_key.to_owned(), file))
    }

    /// Plans the splits of one surviving `.goose` data file.
    #[expect(
        clippy::too_many_arguments,
        reason = "carries the per-file manifest, delete and lineage inputs of the scan"
    )]
    pub(super) fn plan_goose_data_file(
        &self,
        request: &GooseScanRequest<'_>,
        resolved_key: &str,
        tracked: &TrackedFile,
        lineage: (Option<i64>, i64),
        delete_positions: Option<Arc<RoaringTreemap>>,
        raw_eq_deletes: Option<&Arc<Vec<Arc<EqualityDeleteSet>>>>,
        stats: &mut ScanPlanStats,
    ) -> exn::Result<Vec<IoMorsel>, IoError> {
        let df = &tracked.file;
        let known_len = (df.file_size_in_bytes > 0).then_some(df.file_size_in_bytes as u64);
        let file = self.load_goose_cached(resolved_key, known_len)?;
        let file_schema = file.source.schema();
        let (target_schema, target_fields, eq_deletes) =
            super::deletes::bind_equality_deletes(self, raw_eq_deletes)?;
        let (column_sources, is_identity) = build_goose_column_mapping(
            file_schema,
            file.field_ids.as_deref(),
            &target_schema,
            &target_fields,
            &self.name_mapping,
            df,
            self.partition_specs.get(&tracked.spec_id),
            lineage,
        )?;
        let delete_positions = delete_positions.filter(|d| !d.is_empty());

        if is_identity && eq_deletes.is_empty() && delete_positions.is_none() {
            let (inner, inner_stats) = file.source.plan_morsels_for_drivers(
                request.projection,
                request.filters,
                request.runtime_filters,
                request.morsel_size,
                request.drivers,
            )?;
            stats.total_row_groups += inner_stats.total_row_groups;
            stats.pruned_row_groups += inner_stats.pruned_row_groups;
            stats.bytes_scanned = stats
                .bytes_scanned
                .saturating_add(inner_stats.bytes_scanned);
            return Ok(inner
                .into_iter()
                .map(|inner| {
                    IoMorsel::custom(IcebergGooseMorsel {
                        file: Arc::clone(&file),
                        inner,
                        adapt: None,
                        first_row: 0,
                    })
                })
                .collect());
        }

        let predicates = collect_table_early_predicates(
            &target_schema,
            request.runtime_filters,
            request.filters,
        );
        let mut file_columns = planned_leaves(
            &column_sources,
            request
                .proj_indices
                .iter()
                .copied()
                .chain(predicates.iter().map(|(column, _)| *column))
                .chain(
                    eq_deletes
                        .iter()
                        .flat_map(|delete| delete.table_col_indices.iter().copied()),
                ),
        );
        if file_columns.is_empty() {
            // Row positions come from the stored rows, so read the narrowest stored column.
            if file_schema.fields.is_empty() {
                exn::bail!(IoError::data_corruption(format!(
                    "Goose data file '{}' stores no columns",
                    df.file_path
                )));
            }
            file_columns.push(0);
        }
        let output_schema = Arc::new(
            target_schema
                .project(request.proj_indices)
                .map_err(IoError::from)?,
        );
        let plan = Arc::new(GooseAdaptPlan {
            full_schema: target_schema,
            projection: request.proj_indices.to_vec(),
            output_schema,
            column_sources,
            file_columns,
            delete_positions,
            eq_deletes,
            predicates,
            runtime_filters: Arc::clone(request.rf_arc),
        });

        // One split per stripe, in row order, without predicates: every stored row is read so
        // its file position is known.
        let (inner, _) = file.source.plan_morsels_for_drivers(
            Some(&plan.file_columns),
            &[],
            &[],
            request.morsel_size,
            1,
        )?;
        let mut morsels = Vec::with_capacity(inner.len());
        for inner in inner {
            let (_, stripe_id) = inner
                .locality_key()
                .ok_or_else(|| IoError::internal("Goose split has no stripe identity"))?;
            let &(first_row, rows, stripe_idx) = file.stripes.get(&stripe_id).ok_or_else(|| {
                IoError::data_corruption(format!("Unknown Goose stripe {stripe_id}"))
            })?;
            stats.total_row_groups += 1;
            let all_deleted = plan
                .delete_positions
                .as_deref()
                .is_some_and(|deleted| deleted_in_range(deleted, first_row, rows) >= rows);
            if rows == 0 || all_deleted {
                stats.pruned_row_groups += 1;
                continue;
            }
            if !request.zone_filters.is_empty() {
                let stored = file.source.stripe_column_stats(stripe_idx)?;
                let bounds =
                    adapted_stripe_stats(&plan.column_sources, &self.schema, &stored, rows);
                if can_prune_with_filters(request.zone_filters, &self.schema, &bounds) {
                    stats.pruned_row_groups += 1;
                    continue;
                }
            }
            let bytes = match &inner {
                IoMorsel::Custom(split) => split
                    .planned_scan_bytes()
                    .or_else(|| split.estimated_storage_bytes()),
                IoMorsel::Memory(_) => None,
            };
            stats.bytes_scanned = stats.bytes_scanned.saturating_add(bytes.unwrap_or(0));
            morsels.push(IoMorsel::custom(IcebergGooseMorsel {
                file: Arc::clone(&file),
                inner,
                adapt: Some(Arc::clone(&plan)),
                first_row,
            }));
        }
        Ok(morsels)
    }
}

/// Streams the rows of a `.goose` split in the scanned schema. Adapted splits read at most
/// `max_window_bytes` per stored batch and filter each batch before emitting it.
pub(super) fn stream_goose_morsel(
    morsel: &IcebergGooseMorsel,
    batch_size: usize,
    max_window_bytes: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    let source = &morsel.file.source;
    let Some(plan) = &morsel.adapt else {
        return source.read_morsel_streaming(&morsel.inner, batch_size, max_window_bytes, emit);
    };
    if plan
        .runtime_filters
        .iter()
        .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
    {
        return Ok(());
    }
    let mut position = morsel.first_row;
    source.read_morsel_streaming(&morsel.inner, batch_size, max_window_bytes, &mut |batch| {
        if batch.active_rows() != batch.num_rows {
            exn::bail!(IoError::internal(
                "Unfiltered Goose split returned a filtered batch"
            ));
        }
        let start = position;
        position = position.saturating_add(batch.num_rows as u64);
        match adapt_goose_batch(plan, &batch, start)? {
            Some(rows) => emit(rows),
            None => Ok(true),
        }
    })
}

/// Adapts one stored batch whose first row has file position `start`. Returns `None` when
/// no row survives the deletes and filters.
fn adapt_goose_batch(
    plan: &GooseAdaptPlan,
    batch: &RowVector,
    start: u64,
) -> exn::Result<Option<RowVector>, IoError> {
    let rows = batch.num_rows;
    if rows == 0 {
        return Ok(None);
    }
    // 1. Position deletes and deletion vectors.
    let mut sel = plan.delete_positions.as_deref().and_then(|deleted| {
        crate::parquet_reader::morsel::build_delete_selectivity(rows, start, deleted)
    });
    if sel.as_ref().is_some_and(|s| s.active_count() == 0) {
        return Ok(None);
    }
    let mut columns: HashMap<usize, Arc<Vector>> = HashMap::new();

    // 2. Scan and runtime filters on adapted columns.
    for (column, preds) in &plan.predicates {
        let vector = table_column(plan, batch, start, *column, &mut columns)?;
        let next = eval_early_predicates(preds, &vector, sel.as_ref())?;
        if next.active_count() == 0 {
            return Ok(None);
        }
        sel = Some(next);
    }

    // 3. Equality deletes.
    for delete in &plan.eq_deletes {
        let keys = delete
            .table_col_indices
            .iter()
            .map(|&column| table_column(plan, batch, start, column, &mut columns))
            .collect::<exn::Result<Vec<_>, IoError>>()?;
        let mut keep = MutableBitmap::with_capacity(rows);
        let mut any_deleted = false;
        let mut key = Vec::with_capacity(keys.len());
        for r in 0..rows {
            if sel.as_ref().is_some_and(|s| !s.is_selected(r)) {
                keep.push(false);
                continue;
            }
            key.clear();
            key.extend(
                keys.iter()
                    .map(|v| EqKeyValue::from_scalar(&v.get_scalar(r))),
            );
            let deleted = delete.set.deleted_keys.contains(&key);
            any_deleted |= deleted;
            keep.push(!deleted);
        }
        if any_deleted {
            let next = SelectivityVector::from_bitmap(keep.freeze());
            if next.active_count() == 0 {
                return Ok(None);
            }
            sel = Some(next);
        }
    }

    // 4. Projected output rows.
    let selected = sel.filter(|s| !s.is_all_selected()).map(|s| s.to_indices());
    let mut out = Vec::with_capacity(plan.projection.len());
    for &column in &plan.projection {
        let vector = table_column(plan, batch, start, column, &mut columns)?;
        out.push(match &selected {
            Some(indices) => Arc::new(vector.take(indices)),
            None => vector,
        });
    }
    RowVector::new_with_rows(
        Arc::clone(&plan.output_schema),
        out,
        selected.as_ref().map_or(rows, Vec::len),
    )
    .map(Some)
    .map_err(IoError::from_vector)
}

/// Column `column` of the scanned schema for every row of `batch`.
fn table_column(
    plan: &GooseAdaptPlan,
    batch: &RowVector,
    start: u64,
    column: usize,
    cache: &mut HashMap<usize, Arc<Vector>>,
) -> exn::Result<Arc<Vector>, IoError> {
    if let Some(vector) = cache.get(&column) {
        return Ok(Arc::clone(vector));
    }
    let stored = |file_col_idx: usize| -> exn::Result<&Arc<Vector>, IoError> {
        plan.file_columns
            .iter()
            .position(|&c| c == file_col_idx)
            .map(|i| &batch.columns[i])
            .ok_or_else(|| IoError::internal("Goose split omitted a planned column").into())
    };
    let rows = batch.num_rows;
    let target = &plan.full_schema.field(column).data_type;
    let vector = match &plan.column_sources[column] {
        FileColumnSource::Direct { file_col_idx } => Arc::clone(stored(*file_col_idx)?),
        FileColumnSource::Promoted { file_col_idx, .. } => {
            Arc::new(promote_vector(stored(*file_col_idx)?, target)?)
        }
        FileColumnSource::Constant(value) => Arc::new(Vector::Constant(ConstantVector {
            value: value.clone(),
            len: rows,
        })),
        FileColumnSource::Lineage {
            file_col_idx,
            fallback,
            add_position,
        } => {
            let stored = file_col_idx.map(stored).transpose()?;
            let mut values = Vec::with_capacity(rows);
            for r in 0..rows {
                let value = stored.map(|v| v.get_scalar(r)).filter(|v| !v.is_null());
                values.push(match (value, fallback) {
                    (Some(value), _) => value,
                    (None, Some(base)) => {
                        let offset = if *add_position {
                            i64::try_from(start + r as u64)
                                .map_err(|_| IoError::overflow("Iceberg row position overflow"))?
                        } else {
                            0
                        };
                        goose_ir::ScalarValue::Int64(
                            base.checked_add(offset)
                                .ok_or_else(|| IoError::overflow("Iceberg row ID overflow"))?,
                        )
                    }
                    (None, None) => goose_ir::ScalarValue::Null(DataType::Int64),
                });
            }
            Arc::new(Vector::from_scalars(&DataType::Int64, &values).map_err(IoError::from_vector)?)
        }
        FileColumnSource::Nested { .. } => {
            exn::bail!(IoError::internal(
                "Goose data files have no nested Parquet roots"
            ))
        }
    };
    cache.insert(column, Arc::clone(&vector));
    Ok(vector)
}
