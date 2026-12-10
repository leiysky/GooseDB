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

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::ConstantVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use roaring::RoaringTreemap;

use super::deletes::BoundEqualityDelete;
use super::deletes::EqKeyValue;
use super::evolution::promote_vector;
use super::evolution::FileColumnSource;
use crate::error::IoError;
use crate::parquet_decoder::eval_early_predicates;
use crate::parquet_reader::collect_table_early_predicates;
use crate::runtime_filter::RuntimeFilter;
use crate::runtime_filter::RuntimeFilterKind;

type VariantPaths = Vec<(usize, Arc<[Vec<String>]>)>;
pub(super) struct PhysicalColumns {
    pub(super) projected: std::sync::OnceLock<(
        VariantPaths,
        Option<Arc<crate::parquet_variant::ArrowScanCache>>,
    )>,

    pub(super) template: crate::table_source::ParquetMorsel,
    pub(super) metadata: Arc<parquet::file::metadata::ParquetMetaData>,
    pub(super) cache: crate::parquet_variant::ArrowScanCache,
}

impl PhysicalColumns {
    fn read(
        &self,
        morsel: &IcebergAdaptedMorsel,
        columns: &[(usize, &DataType)],
        rows: Option<&[u32]>,
    ) -> exn::Result<Vec<Arc<Vector>>, IoError> {
        if columns.is_empty() {
            return Ok(Vec::new());
        }
        let mut scan = self.template.clone();
        scan.row_group_idx = morsel.row_group_idx;
        scan.start_row_in_rg = morsel.start_row_in_rg;
        scan.rg_file_row_offset = morsel.rg_file_row_offset;
        scan.num_rows = morsel.num_rows;
        let full_schema = Arc::make_mut(&mut scan.full_schema);
        let projection: Vec<usize> = columns
            .iter()
            .map(|&(root, ty)| {
                full_schema.fields[root].data_type = ty.clone();
                root
            })
            .collect();
        scan.projection = Some(Arc::from(projection));
        let cache = morsel.projected.as_deref().unwrap_or(&self.cache);
        let mut batches = Vec::new();
        if let Some(rows) = rows {
            let projection = scan.projection.as_deref().expect("assigned above");
            let schema = Arc::new(
                scan.full_schema
                    .project(projection)
                    .map_err(IoError::from)?,
            );
            batches = crate::parquet_variant::read_arrow_rows(
                &scan,
                &self.metadata,
                Some(cache),
                projection,
                &schema,
                rows.len(),
                Some(rows),
            )?;
        } else {
            crate::parquet_reader::stream_planned_parquet_morsel(
                &scan,
                morsel.pages.as_deref(),
                Some(cache),
                scan.num_rows,
                usize::MAX,
                &mut |batch| {
                    batches.push(batch);
                    Ok(true)
                },
            )?;
        }
        if batches.len() == 1 {
            return Ok(batches.pop().unwrap().columns);
        }
        columns
            .iter()
            .enumerate()
            .map(|(i, &(_, ty))| {
                let parts = batches
                    .iter()
                    .map(|batch| batch.columns[i].as_ref())
                    .collect::<Vec<_>>();
                Vector::concat(ty, &parts)
                    .map(Arc::new)
                    .map_err(IoError::from_vector)
            })
            .collect()
    }
}

#[derive(Clone)]
pub struct IcebergAdaptedMorsel {
    pub(super) projected: Option<Arc<crate::parquet_variant::ArrowScanCache>>,
    pub(super) pages: Option<Arc<crate::parquet_reader::page_index::PageScanPlan>>,
    pub(crate) file_key: String,
    pub(crate) row_group_idx: usize,
    pub(crate) start_row_in_rg: usize,
    pub(crate) num_rows: usize,
    pub(crate) rg_file_row_offset: u64,
    pub(crate) rg_rows: usize,
    pub(crate) rg_planned_bytes: u64,
    pub(crate) projection: Option<Vec<usize>>,
    pub(crate) full_schema: Schema,
    pub(crate) column_sources: Arc<Vec<FileColumnSource>>,
    pub(crate) delete_positions: Option<Arc<RoaringTreemap>>,
    pub(crate) eq_deletes: Arc<Vec<BoundEqualityDelete>>,
    pub(super) physical: Arc<PhysicalColumns>,
    pub(crate) runtime_filters: Arc<Vec<RuntimeFilter>>,
    pub(crate) scan_filters: Arc<Vec<Expr>>,
}

impl fmt::Debug for IcebergAdaptedMorsel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergAdaptedMorsel")
            .field("file_key", &self.file_key)
            .field("row_group_idx", &self.row_group_idx)
            .field("start_row_in_rg", &self.start_row_in_rg)
            .field("num_rows", &self.num_rows)
            .field("projection", &self.projection)
            .field("num_eq_deletes", &self.eq_deletes.len())
            .finish()
    }
}

impl crate::table_source::CustomMorsel for IcebergAdaptedMorsel {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn project_variant_paths(&mut self, hints: &[(usize, Arc<[Vec<String>]>)]) {
        let mut guarded = std::collections::HashSet::new();
        for expr in self.scan_filters.iter() {
            expr.referenced_columns(&mut guarded);
        }
        let physical = &self.physical;
        let paths = hints
            .iter()
            .filter_map(|(out, paths)| {
                let ci = match &self.projection {
                    Some(cols) => *cols.get(*out)?,
                    None => *out,
                };
                let FileColumnSource::Nested { root, .. } = self.column_sources.get(ci)? else {
                    return None;
                };
                let name = &self.full_schema.field(ci).name;
                if self
                    .projection
                    .as_ref()
                    .is_some_and(|cols| cols.iter().filter(|&&col| col == ci).count() > 1)
                    || guarded
                        .iter()
                        .any(|col| self.full_schema.index_of(col) == Some(ci))
                    || self
                        .runtime_filters
                        .iter()
                        .any(|rf| rf.column_name.eq_ignore_ascii_case(name))
                    || self
                        .eq_deletes
                        .iter()
                        .any(|d| d.table_col_indices.contains(&ci))
                {
                    return None;
                }
                Some((*root, Arc::clone(paths)))
            })
            .collect::<Vec<_>>();
        self.projected = if paths.is_empty() {
            None
        } else {
            let compile = || {
                physical
                    .cache
                    .projected_iceberg(&physical.metadata, &paths)
                    .map(Arc::new)
            };
            let (key, plan) = physical
                .projected
                .get_or_init(|| (paths.clone(), compile()));
            if key == &paths {
                plan.clone()
            } else {
                compile()
            }
        };
    }

    fn estimated_rows(&self) -> usize {
        self.num_rows
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        Some(crate::table_source::ParquetMorsel::projected_range_bytes(
            self.rg_planned_bytes,
            self.rg_rows,
            self.start_row_in_rg,
            self.num_rows,
        ))
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        crate::table_source::ParquetMorsel::range_bytes(
            &self.physical.metadata,
            self.row_group_idx,
            self.num_rows,
        )
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.file_key)
    }

    fn locality_offset(&self) -> u64 {
        self.start_row_in_rg as u64
    }

    fn locality_sub_id(&self) -> u64 {
        self.row_group_idx as u64
    }
}

pub(super) fn stream_adapted_iceberg_morsel(
    morsel: &IcebergAdaptedMorsel,
    batch_size: usize,
    max_bytes: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    if morsel
        .runtime_filters
        .iter()
        .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
        || morsel.num_rows == 0
    {
        return Ok(());
    }
    let group = morsel.physical.metadata.row_group(morsel.row_group_idx);
    let width = morsel.full_schema.nominal_row_bytes().saturating_add(
        (group.total_byte_size().max(0) as usize).div_ceil(group.num_rows().max(1) as usize),
    );
    let rows = (max_bytes / width.max(1)).max(1);
    let mut window = morsel.clone();
    for offset in (0..morsel.num_rows).step_by(rows) {
        window.start_row_in_rg = morsel.start_row_in_rg + offset;
        window.num_rows = rows.min(morsel.num_rows - offset);
        if let Some(batch) = adapt_window(&window)? {
            if !crate::table_source::emit_window(batch, batch_size.max(1), emit)? {
                break;
            }
        }
    }
    Ok(())
}

fn adapt_window(morsel: &IcebergAdaptedMorsel) -> exn::Result<Option<RowVector>, IoError> {
    let proj_indices: Vec<usize> = match &morsel.projection {
        Some(idxs) => idxs.clone(),
        None => (0..morsel.full_schema.len()).collect(),
    };
    let proj_schema = Arc::new(
        morsel
            .full_schema
            .project(&proj_indices)
            .map_err(IoError::from)?,
    );

    // 1. Apply position deletes / v3 Roaring64 deletion vectors first.
    let mut sel = build_pos_delete_selection(morsel);
    if sel.as_ref().is_some_and(|s| s.active_count() == 0) {
        return Ok(None);
    }

    // 2. Collect early predicates and lazily load & adapt any needed table column once.
    let early_preds = collect_table_early_predicates(
        &morsel.full_schema,
        &morsel.runtime_filters,
        &morsel.scan_filters,
    );
    let mut loaded_cols: HashMap<usize, Arc<Vector>> =
        HashMap::with_capacity(proj_indices.len() + early_preds.len());

    // 3. Evaluate scan filters & runtime filters on adapted columns.
    for (col_idx, preds) in &early_preds {
        load_table_columns(morsel, &mut loaded_cols, &[*col_idx], None)?;
        let vec = &loaded_cols[col_idx];
        let next_sel = eval_early_predicates(preds, vec, sel.as_ref())?;
        if next_sel.active_count() == 0 {
            return Ok(None);
        }
        sel = Some(next_sel);
    }

    // 4. Evaluate equality deletes on surviving rows.
    for bound in morsel.eq_deletes.iter() {
        load_table_columns(morsel, &mut loaded_cols, &bound.table_col_indices, None)?;
        let eq_vecs: Vec<_> = bound
            .table_col_indices
            .iter()
            .map(|ci| &loaded_cols[ci])
            .collect();
        let mut mb = MutableBitmap::with_capacity(morsel.num_rows);
        let mut any_eq_deleted = false;
        let mut key_buf = Vec::with_capacity(eq_vecs.len());
        for r in 0..morsel.num_rows {
            if sel.as_ref().is_some_and(|s| !s.is_selected(r)) {
                mb.push(false);
                continue;
            }
            key_buf.clear();
            for v in &eq_vecs {
                key_buf.push(EqKeyValue::from_scalar(&v.get_scalar(r)));
            }
            if bound.set.deleted_keys.contains(&key_buf) {
                any_eq_deleted = true;
                mb.push(false);
            } else {
                mb.push(true);
            }
        }
        if any_eq_deleted {
            let next_sel = SelectivityVector::from_bitmap(mb.freeze());
            if next_sel.active_count() == 0 {
                return Ok(None);
            }
            sel = Some(next_sel);
        }
    }

    // 5. Materialize projected output columns.
    let rows = sel.filter(|s| !s.is_all_selected()).map(|s| s.to_indices());
    if let Some(rows) = &rows {
        loaded_cols.retain(|ci, _| proj_indices.contains(ci));
        for col in loaded_cols.values_mut() {
            *col = Arc::new(col.take(rows));
        }
    }
    load_table_columns(morsel, &mut loaded_cols, &proj_indices, rows.as_deref())?;
    let out_cols = proj_indices
        .iter()
        .map(|ci| Arc::clone(&loaded_cols[ci]))
        .collect();
    RowVector::new_with_rows(
        proj_schema,
        out_cols,
        rows.as_ref().map_or(morsel.num_rows, Vec::len),
    )
    .map(Some)
    .map_err(IoError::from_vector)
}

fn build_pos_delete_selection(morsel: &IcebergAdaptedMorsel) -> Option<SelectivityVector> {
    let del_set = morsel.delete_positions.as_ref()?;
    crate::parquet_reader::morsel::build_delete_selectivity(
        morsel.num_rows,
        morsel.rg_file_row_offset + morsel.start_row_in_rg as u64,
        del_set,
    )
}

fn load_table_columns(
    morsel: &IcebergAdaptedMorsel,
    loaded: &mut HashMap<usize, Arc<Vector>>,
    indices: &[usize],
    rows: Option<&[u32]>,
) -> exn::Result<(), IoError> {
    let mut missing = indices
        .iter()
        .copied()
        .filter(|ci| !loaded.contains_key(ci))
        .collect::<Vec<_>>();
    missing.sort_unstable();
    missing.dedup();
    let desc = morsel.physical.metadata.file_metadata().schema_descr();
    let mut physical = Vec::with_capacity(missing.len());
    let mut roots = HashMap::with_capacity(missing.len());
    let mut slots = Vec::with_capacity(missing.len());
    for &ci in &missing {
        let target = &morsel.full_schema.field(ci).data_type;
        let column = match &morsel.column_sources[ci] {
            FileColumnSource::Direct { file_col_idx } => {
                Some((desc.get_column_root_idx(*file_col_idx), target))
            }
            FileColumnSource::Promoted {
                file_col_idx,
                file_type,
            } => Some((desc.get_column_root_idx(*file_col_idx), file_type)),
            FileColumnSource::Nested { root, .. } => Some((*root, target)),
            FileColumnSource::Lineage { file_col_idx, .. } => {
                file_col_idx.map(|i| (desc.get_column_root_idx(i), &DataType::Int64))
            }
            FileColumnSource::Constant(_) => None,
        };
        let slot = if let Some((root, ty)) = column {
            let index = *roots.entry(root).or_insert_with(|| {
                physical.push((root, ty));
                physical.len() - 1
            });
            if physical[index].1 != ty {
                exn::bail!(IoError::data_corruption(format!(
                    "Conflicting Iceberg physical types for Parquet root {root}"
                )));
            }
            Some(index)
        } else {
            None
        };
        slots.push(slot);
    }
    let vectors = morsel.physical.read(morsel, &physical, rows)?;
    for (ci, slot) in missing.into_iter().zip(slots) {
        let stored = slot.map(|index| &vectors[index]);
        let value = match &morsel.column_sources[ci] {
            FileColumnSource::Direct { .. } | FileColumnSource::Nested { .. } => {
                Arc::clone(stored.expect("requested physical column"))
            }
            FileColumnSource::Promoted { .. } => Arc::new(promote_vector(
                stored.expect("requested promoted column"),
                &morsel.full_schema.field(ci).data_type,
            )?),
            FileColumnSource::Lineage {
                fallback,
                add_position,
                ..
            } => Arc::new(eval_lineage_column(
                morsel,
                stored.map(AsRef::as_ref),
                *fallback,
                *add_position,
                rows,
            )?),
            FileColumnSource::Constant(value) => Arc::new(Vector::Constant(ConstantVector {
                value: value.clone(),
                len: rows.map_or(morsel.num_rows, <[u32]>::len),
            })),
        };
        loaded.insert(ci, value);
    }
    Ok(())
}

fn eval_lineage_column(
    morsel: &IcebergAdaptedMorsel,
    stored: Option<&Vector>,
    fallback: Option<i64>,
    add_position: bool,
    rows: Option<&[u32]>,
) -> exn::Result<Vector, IoError> {
    let len = rows.map_or(morsel.num_rows, <[u32]>::len);
    let mut values = Vec::with_capacity(len);
    for r in 0..len {
        if let Some(value) = stored
            .as_ref()
            .map(|v| v.get_scalar(r))
            .filter(|v| !v.is_null())
        {
            values.push(value);
        } else if let Some(base) = fallback {
            let pos = if add_position {
                let row = rows.map_or(r, |rows| rows[r] as usize);
                i64::try_from(morsel.rg_file_row_offset + (morsel.start_row_in_rg + row) as u64)
                    .map_err(|_| IoError::overflow("Iceberg row position overflow"))?
            } else {
                0
            };
            values
                .push(ScalarValue::Int64(base.checked_add(pos).ok_or_else(
                    || IoError::overflow("Iceberg row ID overflow"),
                )?));
        } else {
            values.push(ScalarValue::Null(DataType::Int64));
        }
    }
    Vector::from_scalars(&DataType::Int64, &values).map_err(IoError::from_vector)
}
