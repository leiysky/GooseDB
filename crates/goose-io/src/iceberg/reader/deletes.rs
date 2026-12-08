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
use std::collections::HashSet;
use std::hash::Hash;
use std::hash::Hasher;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use goose_ir::hash::TableSet;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use roaring::RoaringTreemap;

use super::eq_delete_applies;
use super::evolution::find_parquet_col;
use super::evolution::match_parquet_column;
use super::evolution::promote_vector;
use super::evolution::validate_iceberg_type_compat;
use super::normalize_data_file_key;
use super::pos_delete_applies;
use super::IcebergTableSource;
use super::TrackedFile;
use crate::error::IoError;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector_from_store;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
use crate::iceberg::writer::POS_DELETE_POS_FIELD_ID;
use crate::parquet_reader::decode_rg_column_slice;
use crate::parquet_reader::map_parquet_type;

pub(super) type PosDeleteMap = HashMap<String, Arc<RoaringTreemap>>;
pub(super) type EqDeleteMap = HashMap<String, Arc<Vec<Arc<EqualityDeleteSet>>>>;

pub(super) struct ResolvedDeletes {
    pub(super) pos: PosDeleteMap,
    pub(super) eq: EqDeleteMap,
}

/// Canonical equality-delete key value supporting `Eq` + `Hash` across all Goose scalar
/// types, with Iceberg equality-delete semantics (`Null == Null`, canonical float bit equality).
#[derive(Debug, Clone)]
pub(super) enum EqKeyValue {
    Null,
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float32(u32),
    Float64(u64),
    Decimal((i128, i8)),
    Utf8(String),
    Binary(Vec<u8>),
    Integer(i128),
    Variant(goose_ir::VariantValue),
}

impl PartialEq for EqKeyValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Decimal(a), Self::Decimal(b)) => a == b,
            (Self::Null, Self::Null) => true,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int32(a), Self::Int32(b)) => a == b,
            (Self::Int64(a), Self::Int64(b)) => a == b,
            (Self::Float32(a), Self::Float32(b)) => a == b,
            (Self::Float64(a), Self::Float64(b)) => a == b,
            (Self::Utf8(a), Self::Utf8(b)) => a == b,
            (Self::Binary(a), Self::Binary(b)) => a == b,
            (Self::Integer(a), Self::Integer(b)) => a == b,
            (Self::Variant(a), Self::Variant(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for EqKeyValue {}

impl Hash for EqKeyValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Decimal(v) => v.hash(state),
            Self::Null => {}
            Self::Bool(v) => v.hash(state),
            Self::Int32(v) => v.hash(state),
            Self::Int64(v) => v.hash(state),
            Self::Float32(bits) => bits.hash(state),
            Self::Float64(bits) => bits.hash(state),
            Self::Utf8(s) => s.hash(state),
            Self::Binary(b) => b.hash(state),
            Self::Integer(n) => n.hash(state),
            Self::Variant(v) => v.hash(state),
        }
    }
}

impl EqKeyValue {
    pub(super) fn from_scalar(sv: &ScalarValue) -> Self {
        match sv {
            ScalarValue::Decimal128(v, _, s) => Self::Decimal(goose_ir::decimal::normalize(*v, *s)),
            ScalarValue::Null(_) => Self::Null,
            ScalarValue::Boolean(b) => Self::Bool(*b),
            ScalarValue::Int32(v) | ScalarValue::Date32(v) => Self::Int32(*v),
            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Self::Int64(*v),
            ScalarValue::Float32(v) => Self::Float32(canonical_f32_bits(*v)),
            ScalarValue::Float64(v) => Self::Float64(canonical_f64_bits(*v)),
            ScalarValue::Utf8(s) => Self::Utf8(s.clone()),
            ScalarValue::Binary(b) => Self::Binary(b.clone()),
            ScalarValue::Int8(n) => Self::Integer(i128::from(*n)),
            ScalarValue::Int16(n) => Self::Integer(i128::from(*n)),
            ScalarValue::UInt8(n) => Self::Integer(i128::from(*n)),
            ScalarValue::UInt16(n) => Self::Integer(i128::from(*n)),
            ScalarValue::UInt32(n) => Self::Integer(i128::from(*n)),
            ScalarValue::UInt64(n) => Self::Integer(i128::from(*n)),
            ScalarValue::Variant(v) => Self::Variant(v.clone()),
        }
    }
}

#[derive(Debug)]
pub(crate) struct EqualityDeleteSet {
    pub(super) equality_ids: Vec<i32>,
    pub(super) deleted_keys: TableSet<Vec<EqKeyValue>>,
}

#[derive(Debug)]
pub(crate) struct BoundEqualityDelete {
    pub(super) table_col_indices: Vec<usize>,
    pub(super) set: Arc<EqualityDeleteSet>,
}

impl EqualityDeleteSet {
    fn is_empty(&self) -> bool {
        self.deleted_keys.is_empty()
    }
}

#[derive(Default)]
pub(super) struct LazyDeleteCache {
    /// Cached Puffin DV bitmaps keyed by `(resolved_dv_key, offset, size)`.
    dv_bitmaps: HashMap<(String, i64, i64), Arc<RoaringTreemap>>,
    /// Cached positional delete Parquet files keyed by `resolved_delete_key`, mapping
    /// normalized `target_data_file_key -> RoaringTreemap`.
    pos_delete_files: HashMap<String, Arc<HashMap<String, RoaringTreemap>>>,
    /// Cached equality delete Parquet files keyed by `(resolved_delete_key, equality_ids)`.
    eq_delete_files: HashMap<(String, Vec<i32>), Arc<EqualityDeleteSet>>,
}

pub(super) fn bind_equality_deletes(
    source: &IcebergTableSource,
    raw_eq_deletes: Option<&Arc<Vec<Arc<EqualityDeleteSet>>>>,
) -> exn::Result<(Schema, Vec<IcebergField>, Vec<BoundEqualityDelete>), IoError> {
    let Some(eq_list) = raw_eq_deletes else {
        return Ok((source.schema.clone(), source.ice_fields.clone(), Vec::new()));
    };
    let mut scan_schema = source.schema.clone();
    let mut scan_fields = source.ice_fields.clone();
    let mut scan_indices = source.id_to_col_idx.clone();
    let mut bound_list = Vec::with_capacity(eq_list.len());
    for eq_set in eq_list.iter() {
        let mut col_indices = Vec::with_capacity(eq_set.equality_ids.len());
        for &eq_id in &eq_set.equality_ids {
            let idx = if let Some(&ci) = scan_indices.get(&eq_id) {
                ci
            } else {
                let (historical, dt) = source.resolve_iceberg_field_by_id(eq_id)?;
                let new_idx = scan_schema.len();
                scan_indices.insert(eq_id, new_idx);
                scan_schema.fields.push(goose_ir::Field::new(
                    format!("_iceberg_dropped_{eq_id}"),
                    dt,
                    true,
                ));
                scan_fields.push(historical);
                new_idx
            };
            col_indices.push(idx);
        }
        bound_list.push(BoundEqualityDelete {
            table_col_indices: col_indices,
            set: Arc::clone(eq_set),
        });
    }
    Ok((scan_schema, scan_fields, bound_list))
}

impl IcebergTableSource {
    pub(super) fn collect_candidate_deletes(
        &self,
        legacy_pos_deletes: &[TrackedFile],
        legacy_eq_deletes: &[TrackedFile],
        zone_filters: &[Expr],
    ) -> exn::Result<(Vec<TrackedFile>, Vec<TrackedFile>), IoError> {
        let mut candidate_pos = legacy_pos_deletes.to_vec();
        let mut candidate_eq = legacy_eq_deletes.to_vec();
        for &m_idx in &self.delete_manifest_indices {
            let manifest = &self.manifest_list[m_idx];
            if self.can_prune_manifest(manifest, zone_filters) {
                continue;
            }
            let parsed = self.load_manifest_cached(m_idx)?;
            candidate_pos.extend(parsed.pos_deletes.iter().cloned());
            candidate_eq.extend(parsed.eq_deletes.iter().cloned());
        }
        Ok((candidate_pos, candidate_eq))
    }

    /// Lazily loads only the positional deletes, Puffin DVs, and equality deletes that apply to
    /// the surviving (unpruned) `surviving_data` files.
    pub(super) fn resolve_deletes_for_surviving_files(
        &self,
        surviving_data: &[(String, &TrackedFile)],
        legacy_pos_deletes: &[TrackedFile],
        legacy_eq_deletes: &[TrackedFile],
        zone_filters: &[Expr],
    ) -> exn::Result<ResolvedDeletes, IoError> {
        if surviving_data.is_empty()
            || (self.delete_manifest_indices.is_empty()
                && legacy_pos_deletes.is_empty()
                && legacy_eq_deletes.is_empty())
        {
            return Ok(ResolvedDeletes {
                pos: HashMap::new(),
                eq: HashMap::new(),
            });
        }

        let (candidate_pos, candidate_eq) =
            self.collect_candidate_deletes(legacy_pos_deletes, legacy_eq_deletes, zone_filters)?;
        let live_by_key: HashMap<&str, &TrackedFile> = surviving_data
            .iter()
            .map(|(k, tf)| (k.as_str(), *tf))
            .collect();

        // 1. Resolve Puffin DVs and positional delete Parquet files lazily.
        let mut pos_map: HashMap<String, RoaringTreemap> = HashMap::new();
        let mut vector_files: HashSet<String> = HashSet::new();
        let is_vector = |entry: &TrackedFile| {
            entry.file.file_format.eq_ignore_ascii_case("PUFFIN")
                || entry.file.content_offset.is_some()
        };

        for delete in candidate_pos.iter().filter(|entry| is_vector(entry)) {
            let df = &delete.file;
            let target = df.referenced_data_file.as_deref().ok_or_else(|| {
                IoError::data_corruption("Deletion vector lacks a referenced data file")
            })?;
            let target_key =
                normalize_data_file_key(&self.table_dir, Some(&self.table_location), target);
            let Some(&data) = live_by_key
                .get(target_key.as_str())
                .filter(|data| pos_delete_applies(delete, data))
            else {
                continue;
            };
            let offset = df
                .content_offset
                .ok_or_else(|| IoError::data_corruption("Deletion vector lacks an offset"))?;
            let size = df
                .content_size_in_bytes
                .ok_or_else(|| IoError::data_corruption("Deletion vector lacks a size"))?;
            let dv_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &df.file_path,
            );
            let positions = self.load_puffin_dv_cached(&dv_key, offset, size)?;
            if positions.len() as i64 != df.record_count
                || positions
                    .max()
                    .is_some_and(|max_pos| max_pos >= data.file.record_count as u64)
            {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Deletion vector cardinality or row positions do not match its manifest or data file",
                )));
            }
            if !vector_files.insert(target_key.clone()) {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "More than one deletion vector applies to a data file",
                )));
            }
            pos_map.insert(target_key, (*positions).clone());
        }

        for delete in candidate_pos.iter().filter(|entry| !is_vector(entry)) {
            let df = &delete.file;
            let referenced = df
                .referenced_data_file
                .as_deref()
                .map(|fp| normalize_data_file_key(&self.table_dir, Some(&self.table_location), fp));
            if let Some(ref ref_key) = referenced {
                if vector_files.contains(ref_key)
                    || live_by_key
                        .get(ref_key.as_str())
                        .is_none_or(|data| !pos_delete_applies(delete, data))
                {
                    continue;
                }
            } else if !surviving_data
                .iter()
                .any(|(k, data)| !vector_files.contains(k) && pos_delete_applies(delete, data))
            {
                continue;
            }

            let del_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &df.file_path,
            );
            let per_file = self.load_pos_delete_parquet_cached(&del_key)?;
            for (target_key, bitmap) in per_file.iter() {
                if vector_files.contains(target_key)
                    || referenced.as_ref().is_some_and(|r| r != target_key)
                {
                    continue;
                }
                if let Some(&data) = live_by_key
                    .get(target_key.as_str())
                    .filter(|data| pos_delete_applies(delete, data))
                {
                    if bitmap
                        .max()
                        .is_some_and(|max_pos| max_pos >= data.file.record_count as u64)
                    {
                        return Err(exn::Exn::new(IoError::internal(
                            "Positional delete lies outside its data file",
                        )));
                    }
                    *pos_map.entry(target_key.clone()).or_default() |= bitmap;
                }
            }
        }

        // 2. Resolve equality delete Parquet files lazily.
        let mut eq_per_file: HashMap<String, Vec<Arc<EqualityDeleteSet>>> = HashMap::new();
        for delete in &candidate_eq {
            let df = &delete.file;
            if df.equality_ids.is_empty() {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "Iceberg equality delete file '{}' has no equality_ids",
                    df.file_path
                ))));
            }
            let matching_keys: Vec<String> = surviving_data
                .iter()
                .filter(|(_, data)| eq_delete_applies(delete, data, &self.partition_specs))
                .map(|(k, _)| k.clone())
                .collect();
            if matching_keys.is_empty() {
                continue;
            }
            let del_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &df.file_path,
            );
            let eq_set = self.load_eq_delete_parquet_cached(&del_key, &df.equality_ids)?;
            if !eq_set.is_empty() {
                for key in matching_keys {
                    eq_per_file
                        .entry(key)
                        .or_default()
                        .push(Arc::clone(&eq_set));
                }
            }
        }

        Ok(ResolvedDeletes {
            pos: pos_map.into_iter().map(|(k, v)| (k, Arc::new(v))).collect(),
            eq: eq_per_file
                .into_iter()
                .map(|(k, v)| (k, Arc::new(v)))
                .collect(),
        })
    }

    fn load_puffin_dv_cached(
        &self,
        dv_key: &str,
        offset: i64,
        size: i64,
    ) -> exn::Result<Arc<RoaringTreemap>, IoError> {
        let cache_key = (dv_key.to_owned(), offset, size);
        {
            let guard = self.delete_cache.read();
            if let Some(bm) = guard.dv_bitmaps.get(&cache_key) {
                return Ok(Arc::clone(bm));
            }
        }
        let bm = if let Some(ref store) = self.store {
            read_puffin_deletion_vector_from_store(store, dv_key, offset, size)?
        } else {
            read_puffin_deletion_vector(Path::new(dv_key), offset, size)?
        };
        self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
        let arc = Arc::new(bm);
        let mut guard = self.delete_cache.write();
        let entry = guard
            .dv_bitmaps
            .entry(cache_key)
            .or_insert_with(|| Arc::clone(&arc));
        Ok(Arc::clone(entry))
    }

    fn load_pos_delete_parquet_cached(
        &self,
        del_key: &str,
    ) -> exn::Result<Arc<HashMap<String, RoaringTreemap>>, IoError> {
        {
            let guard = self.delete_cache.read();
            if let Some(map) = guard.pos_delete_files.get(del_key) {
                return Ok(Arc::clone(map));
            }
        }
        let (meta, pq_reader) = self.open_parquet_reader(del_key)?;
        let pq_cols = meta.file_metadata().schema_descr().columns();
        let fp_idx = find_parquet_col(pq_cols, POS_DELETE_FILE_PATH_FIELD_ID, "file_path")
            .ok_or_else(|| {
                IoError::internal("Positional delete file missing 'file_path' column")
            })?;
        let pos_idx = find_parquet_col(pq_cols, POS_DELETE_POS_FIELD_ID, "pos")
            .ok_or_else(|| IoError::internal("Positional delete file missing 'pos' column"))?;

        // Hoist file_path normalization out of the per-row loop by caching the last raw string
        // run (Iceberg v2 positional delete files are sorted by `(file_path, pos)`).
        let mut per_file: HashMap<String, RoaringTreemap> = HashMap::new();
        let mut last_raw_fp: Option<(String, String)> = None;

        for rg_idx in 0..meta.num_row_groups() {
            let rg_rows = crate::parquet_reader::row_group_rows(meta.row_group(rg_idx))?;
            if rg_rows == 0 {
                continue;
            }
            let rg_reader = pq_reader.get_row_group(rg_idx)?;
            let fp_vec =
                decode_rg_column_slice(rg_reader.as_ref(), fp_idx, &DataType::Utf8, 0, rg_rows)?;
            let pos_vec =
                decode_rg_column_slice(rg_reader.as_ref(), pos_idx, &DataType::Int64, 0, rg_rows)?;
            for r in 0..rg_rows {
                if let (ScalarValue::Utf8(target_fp), ScalarValue::Int64(pos)) =
                    (fp_vec.get_scalar(r), pos_vec.get_scalar(r))
                {
                    if pos < 0 {
                        return Err(exn::Exn::new(IoError::internal(
                            "Positional delete lies outside its data file",
                        )));
                    }
                    let norm_key = match &last_raw_fp {
                        Some((prev_raw, prev_key)) if *prev_raw == target_fp => prev_key.clone(),
                        _ => {
                            let k = normalize_data_file_key(
                                &self.table_dir,
                                Some(&self.table_location),
                                &target_fp,
                            );
                            last_raw_fp = Some((target_fp, k.clone()));
                            k
                        }
                    };
                    per_file.entry(norm_key).or_default().insert(pos as u64);
                }
            }
        }
        self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
        let arc = Arc::new(per_file);
        let mut guard = self.delete_cache.write();
        let entry = guard
            .pos_delete_files
            .entry(del_key.to_owned())
            .or_insert_with(|| Arc::clone(&arc));
        Ok(Arc::clone(entry))
    }

    pub(super) fn resolve_iceberg_field_by_id(
        &self,
        field_id: i32,
    ) -> exn::Result<(IcebergField, DataType), IoError> {
        if let Some(&col_idx) = self.id_to_col_idx.get(&field_id) {
            return Ok((
                self.ice_fields[col_idx].clone(),
                self.schema.field(col_idx).data_type.clone(),
            ));
        }
        let mut historical = self
            .all_schemas
            .iter()
            .rev()
            .find_map(|s| s.fields.iter().find(|f| f.id == field_id))
            .cloned()
            .ok_or_else(|| {
                IoError::internal(format!("Unknown Iceberg equality field ID {field_id}"))
            })?;
        historical.required = false;
        let dt = crate::iceberg::metadata::iceberg_type_to_ir(&historical.field_type)?;
        Ok((historical, dt))
    }

    fn load_eq_delete_parquet_cached(
        &self,
        del_key: &str,
        equality_ids: &[i32],
    ) -> exn::Result<Arc<EqualityDeleteSet>, IoError> {
        let cache_key = (del_key.to_owned(), equality_ids.to_vec());
        {
            let guard = self.delete_cache.read();
            if let Some(eq) = guard.eq_delete_files.get(&cache_key) {
                return Ok(Arc::clone(eq));
            }
        }
        let (meta, pq_reader) = self.open_parquet_reader(del_key)?;
        let pq_cols = meta.file_metadata().schema_descr().columns();
        let any_has_id = pq_cols
            .iter()
            .any(|c| c.self_type().get_basic_info().has_id());

        let mut col_bindings: Vec<(usize, DataType, DataType)> =
            Vec::with_capacity(equality_ids.len());
        for &eq_id in equality_ids {
            let (ice_field, target_dt) = self.resolve_iceberg_field_by_id(eq_id)?;
            let file_col_idx =
                match_parquet_column(pq_cols, any_has_id, &ice_field, &self.name_mapping)
                    .ok_or_else(|| {
                        IoError::internal(format!(
                    "Equality delete file '{del_key}' missing column '{}' (field_id={eq_id})",
                    ice_field.name
                ))
                    })?;
            let file_dt = map_parquet_type(&pq_cols[file_col_idx])?;
            validate_iceberg_type_compat(&file_dt, &target_dt, &ice_field.name)?;
            col_bindings.push((file_col_idx, file_dt, target_dt));
        }

        let mut deleted_keys = TableSet::default();
        for rg_idx in 0..meta.num_row_groups() {
            let rg_rows = crate::parquet_reader::row_group_rows(meta.row_group(rg_idx))?;
            if rg_rows == 0 {
                continue;
            }
            let rg_reader = pq_reader.get_row_group(rg_idx)?;
            let mut vecs = Vec::with_capacity(col_bindings.len());
            for (file_col_idx, file_dt, target_dt) in &col_bindings {
                let raw =
                    decode_rg_column_slice(rg_reader.as_ref(), *file_col_idx, file_dt, 0, rg_rows)?;
                let adapted = if file_dt == target_dt {
                    raw
                } else {
                    promote_vector(&raw, target_dt)?
                };
                vecs.push(adapted);
            }
            for r in 0..rg_rows {
                let key: Vec<EqKeyValue> = vecs
                    .iter()
                    .map(|v| EqKeyValue::from_scalar(&v.get_scalar(r)))
                    .collect();
                deleted_keys.insert(key);
            }
        }
        self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
        let arc = Arc::new(EqualityDeleteSet {
            equality_ids: equality_ids.to_vec(),
            deleted_keys,
        });
        let mut guard = self.delete_cache.write();
        let entry = guard
            .eq_delete_files
            .entry(cache_key)
            .or_insert_with(|| Arc::clone(&arc));
        Ok(Arc::clone(entry))
    }
}
