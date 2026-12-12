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

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::Hash;
use std::hash::Hasher;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableSet;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
use roaring::RoaringTreemap;

use super::IcebergTableSource;
use super::TrackedFile;
use super::eq_delete_applies;
use super::evolution::find_parquet_col;
use super::evolution::match_parquet_column;
use super::evolution::promote_vector;
use super::evolution::validate_iceberg_type_compat;
use super::normalize_data_file_key;
use super::pos_delete_applies;
use crate::error::IoError;
use crate::iceberg::deletion_vector::decode_puffin_dv_blob;
use crate::iceberg::deletion_vector::fetch_puffin_dv_blob_async;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector_from_store;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
use crate::iceberg::writer::POS_DELETE_POS_FIELD_ID;
use crate::object_store::admitted_hot_bytes_async;
use crate::object_store::meta_pipeline::run_interleaved_fetch_decode;
use crate::parquet_reader::decode_rg_column_slice;
use crate::parquet_reader::map_parquet_type;
use crate::prefetch::ObjectStoreScanMode;

pub(super) type PosDeleteMap = HashMap<String, Arc<RoaringTreemap>>;
pub(super) type EqDeleteMap = HashMap<String, Arc<Vec<Arc<EqualityDeleteSet>>>>;

pub(super) struct ResolvedDeletes {
    pub(super) pos: PosDeleteMap,
    pub(super) eq: EqDeleteMap,
}

/// Canonical equality-delete key value supporting `Eq` + `Hash` across all Goose scalar
/// types, with Iceberg equality-delete semantics (`Null == Null`, canonical float bit equality).
#[derive(Debug, Clone)]
pub(super) enum EqKeyValue<'a> {
    Null,
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float32(u32),
    Float64(u64),
    Decimal((i128, i8)),
    Utf8(Cow<'a, str>),
    Binary(Cow<'a, [u8]>),
    Integer(i128),
    Variant(goose_ir::VariantValue),
}

impl PartialEq for EqKeyValue<'_> {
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

impl Eq for EqKeyValue<'_> {}

impl Hash for EqKeyValue<'_> {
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

#[cfg(test)]
thread_local! {
    pub(super) static ROW_KEY_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<'a> EqKeyValue<'a> {
    fn from_row(vector: &'a Vector, row: usize) -> Self {
        #[cfg(test)]
        ROW_KEY_READS.set(ROW_KEY_READS.get() + 1);
        if let Vector::Flat(flat) = vector {
            if flat.is_null(row) {
                return Self::Null;
            }
            match flat {
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                    return Self::Int32(values[row]);
                }
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                    return Self::Int64(values[row]);
                }
                FlatVector::Utf8 { views, buffers, .. } => {
                    return Self::Utf8(Cow::Borrowed(views[row].as_str(buffers)));
                }
                FlatVector::Binary { views, buffers, .. } => {
                    return Self::Binary(Cow::Borrowed(views[row].0.as_bytes(buffers)));
                }
                _ => {}
            }
        }
        Self::from_scalar(&vector.get_scalar(row))
    }

    pub(super) fn from_scalar(sv: &ScalarValue) -> Self {
        match sv {
            ScalarValue::Decimal128(v, _, s) => Self::Decimal(goose_ir::decimal::normalize(*v, *s)),
            ScalarValue::Null(_) => Self::Null,
            ScalarValue::Boolean(b) => Self::Bool(*b),
            ScalarValue::Int32(v) | ScalarValue::Date32(v) => Self::Int32(*v),
            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Self::Int64(*v),
            ScalarValue::Float32(v) => Self::Float32(canonical_f32_bits(*v)),
            ScalarValue::Float64(v) => Self::Float64(canonical_f64_bits(*v)),
            ScalarValue::Utf8(s) => Self::Utf8(Cow::Owned(s.clone())),
            ScalarValue::Binary(b) => Self::Binary(Cow::Owned(b.clone())),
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CanonicalPartitionValue {
    None,
    Int64(i64),
    Float64(u64),
    Other(EqKeyValue<'static>),
}

impl CanonicalPartitionValue {
    fn from_opt_scalar(value: &Option<ScalarValue>) -> Self {
        match value {
            None => Self::None,
            Some(ScalarValue::Int32(n)) => Self::Int64(i64::from(*n)),
            Some(ScalarValue::Int64(n)) => Self::Int64(*n),
            Some(ScalarValue::Float32(f)) => Self::Float64(canonical_f64_bits(f64::from(*f))),
            Some(ScalarValue::Float64(f)) => Self::Float64(canonical_f64_bits(*f)),
            Some(other) => Self::Other(EqKeyValue::from_scalar(other)),
        }
    }
}

type PartitionBucketKey = (i32, Vec<(String, CanonicalPartitionValue)>);

fn partition_bucket_key(
    spec_id: i32,
    partition: &HashMap<String, Option<ScalarValue>>,
) -> PartitionBucketKey {
    let mut fields: Vec<(String, CanonicalPartitionValue)> = partition
        .iter()
        .map(|(k, v)| (k.clone(), CanonicalPartitionValue::from_opt_scalar(v)))
        .collect();
    fields.sort_by(|a, b| a.0.cmp(&b.0));
    (spec_id, fields)
}

/// Partition- and sequence-number-indexed lookup over surviving data files so
/// matching `D` delete files against `F` surviving data files runs in `O(D + F)`
/// instead of `O(D * F)`.
pub(super) struct SurvivingDataIndex<'a> {
    files: &'a [(String, &'a TrackedFile)],
    by_spec_partition: HashMap<PartitionBucketKey, Vec<usize>>,
    by_spec: HashMap<i32, Vec<usize>>,
    all_by_seq: Vec<usize>,
}

impl<'a> SurvivingDataIndex<'a> {
    pub(super) fn new(files: &'a [(String, &'a TrackedFile)]) -> Self {
        let mut by_spec_partition: HashMap<PartitionBucketKey, Vec<usize>> = HashMap::new();
        let mut by_spec: HashMap<i32, Vec<usize>> = HashMap::new();
        let mut all_by_seq: Vec<usize> = (0..files.len()).collect();

        for (idx, (_, tracked)) in files.iter().enumerate() {
            by_spec_partition
                .entry(partition_bucket_key(
                    tracked.spec_id,
                    &tracked.file.partition,
                ))
                .or_default()
                .push(idx);
            by_spec.entry(tracked.spec_id).or_default().push(idx);
        }

        let sort_by_seq = |indices: &mut [usize]| {
            indices.sort_unstable_by_key(|&idx| files[idx].1.sequence_number);
        };
        sort_by_seq(&mut all_by_seq);
        for indices in by_spec_partition.values_mut() {
            sort_by_seq(indices);
        }
        for indices in by_spec.values_mut() {
            sort_by_seq(indices);
        }

        Self {
            files,
            by_spec_partition,
            by_spec,
            all_by_seq,
        }
    }

    pub(super) fn any_pos_delete_applies(
        &self,
        delete: &TrackedFile,
        excluded_keys: Option<&HashSet<String>>,
    ) -> bool {
        let candidates = if delete.legacy_mixed_manifest {
            self.by_spec.get(&delete.spec_id).map(Vec::as_slice)
        } else {
            self.by_spec_partition
                .get(&partition_bucket_key(
                    delete.spec_id,
                    &delete.file.partition,
                ))
                .map(Vec::as_slice)
        };
        let Some(candidates) = candidates else {
            return false;
        };
        let end = candidates
            .partition_point(|&idx| self.files[idx].1.sequence_number <= delete.sequence_number);
        candidates[..end].iter().any(|&idx| {
            let (ref key, data) = self.files[idx];
            excluded_keys.is_none_or(|excluded| !excluded.contains(key))
                && pos_delete_applies(delete, data)
        })
    }

    fn eq_delete_candidates(
        &self,
        delete: &TrackedFile,
        partition_specs: &HashMap<i32, PartitionSpec>,
    ) -> &[usize] {
        let delete_unpartitioned = partition_specs.get(&delete.spec_id).is_none_or(|spec| {
            spec.fields
                .iter()
                .all(|field| field.transform.eq_ignore_ascii_case("void"))
        });
        let bucket = if delete_unpartitioned {
            Some(self.all_by_seq.as_slice())
        } else {
            self.by_spec_partition
                .get(&partition_bucket_key(
                    delete.spec_id,
                    &delete.file.partition,
                ))
                .map(Vec::as_slice)
        };
        let Some(bucket) = bucket else {
            return &[];
        };
        let end = bucket
            .partition_point(|&idx| self.files[idx].1.sequence_number < delete.sequence_number);
        &bucket[..end]
    }

    pub(super) fn any_eq_delete_applies(
        &self,
        delete: &TrackedFile,
        partition_specs: &HashMap<i32, PartitionSpec>,
    ) -> bool {
        self.eq_delete_candidates(delete, partition_specs)
            .iter()
            .any(|&idx| eq_delete_applies(delete, self.files[idx].1, partition_specs))
    }

    pub(super) fn matching_eq_delete_keys(
        &self,
        delete: &TrackedFile,
        partition_specs: &HashMap<i32, PartitionSpec>,
    ) -> Vec<String> {
        self.eq_delete_candidates(delete, partition_specs)
            .iter()
            .filter(|&&idx| eq_delete_applies(delete, self.files[idx].1, partition_specs))
            .map(|&idx| self.files[idx].0.clone())
            .collect()
    }
}

#[derive(Debug)]
pub(crate) struct EqualityDeleteSet {
    pub(super) equality_ids: Vec<i32>,
    pub(super) deleted_keys: TableSet<Vec<EqKeyValue<'static>>>,
}

#[derive(Debug)]
pub(crate) struct BoundEqualityDelete {
    pub(super) table_col_indices: Vec<usize>,
    sets: Vec<Arc<EqualityDeleteSet>>,
}

impl BoundEqualityDelete {
    fn new(table_col_indices: Vec<usize>, sets: Vec<Arc<EqualityDeleteSet>>) -> Self {
        Self {
            table_col_indices,
            sets: collapse_same_id_delete_sets(sets),
        }
    }

    pub(super) fn filter(
        &self,
        columns: &[Arc<Vector>],
        rows: usize,
        selection: &mut Option<SelectivityVector>,
    ) -> bool {
        let mut keep = MutableBitmap::with_capacity(rows);
        let mut key = Vec::with_capacity(columns.len());
        let mut changed = false;
        for row in 0..rows {
            if selection.as_ref().is_some_and(|s| !s.is_selected(row)) {
                keep.push(false);
                continue;
            }
            key.clear();
            key.extend(columns.iter().map(|v| EqKeyValue::from_row(v, row)));
            let deleted = self
                .sets
                .iter()
                .any(|s| s.deleted_keys.contains(key.as_slice()));
            keep.push(!deleted);
            changed |= deleted;
        }
        if changed {
            *selection = Some(SelectivityVector::from_bitmap(keep.freeze()));
        }
        selection.as_ref().is_none_or(|s| s.active_count() != 0)
    }
}

/// Collapses multiple equality-delete sets sharing identical `equality_ids` into at most two sets:
/// if one dominant set holds more than twice the remaining keys combined, keep that `Arc`
/// zero-copy and merge only the smaller trickle sets into one union `EqualityDeleteSet`; otherwise
/// merge all sets into one union `EqualityDeleteSet`.
fn collapse_same_id_delete_sets(sets: Vec<Arc<EqualityDeleteSet>>) -> Vec<Arc<EqualityDeleteSet>> {
    if sets.len() <= 1 {
        return sets;
    }
    let total_keys: usize = sets.iter().map(|s| s.deleted_keys.len()).sum();
    let (largest_idx, largest_len) = sets
        .iter()
        .enumerate()
        .map(|(idx, s)| (idx, s.deleted_keys.len()))
        .max_by_key(|&(_, len)| len)
        .unwrap_or((0, 0));
    let rest_keys = total_keys.saturating_sub(largest_len);
    let equality_ids = sets[0].equality_ids.clone();
    if largest_len > rest_keys.saturating_mul(2) {
        if sets.len() == 2 {
            return sets;
        }
        let mut merged = TableSet::default();
        merged.reserve(rest_keys);
        for (idx, set) in sets.iter().enumerate() {
            if idx != largest_idx {
                merged.extend(set.deleted_keys.iter().cloned());
            }
        }
        let mut out = Vec::with_capacity(2);
        out.push(Arc::clone(&sets[largest_idx]));
        if !merged.is_empty() {
            out.push(Arc::new(EqualityDeleteSet {
                equality_ids,
                deleted_keys: merged,
            }));
        }
        out
    } else {
        let mut merged = TableSet::default();
        merged.reserve(total_keys);
        for set in &sets {
            merged.extend(set.deleted_keys.iter().cloned());
        }
        vec![Arc::new(EqualityDeleteSet {
            equality_ids,
            deleted_keys: merged,
        })]
    }
}

fn collapse_file_equality_deletes(
    sets: Vec<Arc<EqualityDeleteSet>>,
) -> Vec<Arc<EqualityDeleteSet>> {
    if sets.len() <= 1 {
        return sets;
    }
    let mut groups: Vec<(Vec<i32>, Vec<Arc<EqualityDeleteSet>>)> = Vec::new();
    let mut group_idx: HashMap<Vec<i32>, usize> = HashMap::new();
    for set in sets {
        let idx = *group_idx
            .entry(set.equality_ids.clone())
            .or_insert_with(|| {
                groups.push((set.equality_ids.clone(), Vec::new()));
                groups.len() - 1
            });
        groups[idx].1.push(set);
    }
    groups
        .into_iter()
        .flat_map(|(_, group)| collapse_same_id_delete_sets(group))
        .collect()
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
    let mut grouped_sets: Vec<(Vec<usize>, Vec<Arc<EqualityDeleteSet>>)> = Vec::new();
    let mut groups = HashMap::new();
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
        let index = *groups.entry(col_indices.clone()).or_insert_with(|| {
            grouped_sets.push((col_indices, Vec::new()));
            grouped_sets.len() - 1
        });
        grouped_sets[index].1.push(Arc::clone(eq_set));
    }
    let bound_list = grouped_sets
        .into_iter()
        .map(|(col_indices, sets)| BoundEqualityDelete::new(col_indices, sets))
        .collect();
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
        let data_index = SurvivingDataIndex::new(surviving_data);

        // 1. Resolve Puffin DVs and positional delete Parquet files lazily.
        let mut pos_map: HashMap<String, RoaringTreemap> = HashMap::new();
        let mut vector_files: HashSet<String> = HashSet::new();
        let is_vector = |entry: &TrackedFile| {
            entry.file.file_format.eq_ignore_ascii_case("PUFFIN")
                || entry.file.content_offset.is_some()
        };

        // Pre-validate and batch-prefetch Puffin DVs concurrently when backed by an ObjectStore.
        let mut applicable_dvs: Vec<(&TrackedFile, &TrackedFile, String, String, i64, i64)> =
            Vec::new();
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
            applicable_dvs.push((delete, data, target_key, dv_key, offset, size));
        }
        self.prefetch_puffin_dvs(&applicable_dvs)?;

        for (delete, data, target_key, dv_key, offset, size) in applicable_dvs {
            let df = &delete.file;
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

        let mut applicable_pos_files: Vec<(&TrackedFile, Option<String>, String)> = Vec::new();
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
            } else if !data_index.any_pos_delete_applies(delete, Some(&vector_files)) {
                continue;
            }

            let del_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &df.file_path,
            );
            applicable_pos_files.push((delete, referenced, del_key));
        }
        self.prefetch_pos_delete_parquets(&applicable_pos_files)?;

        for (delete, referenced, del_key) in applicable_pos_files {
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
        let mut applicable_eq_files: Vec<(&TrackedFile, Vec<String>, String)> = Vec::new();
        for delete in &candidate_eq {
            let df = &delete.file;
            if df.equality_ids.is_empty() {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "Iceberg equality delete file '{}' has no equality_ids",
                    df.file_path
                ))));
            }
            let matching_keys = data_index.matching_eq_delete_keys(delete, &self.partition_specs);
            if matching_keys.is_empty() {
                continue;
            }
            let del_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &df.file_path,
            );
            applicable_eq_files.push((delete, matching_keys, del_key));
        }
        self.prefetch_eq_delete_parquets(&applicable_eq_files)?;

        let mut eq_per_file: HashMap<String, Vec<Arc<EqualityDeleteSet>>> = HashMap::new();
        for (delete, matching_keys, del_key) in applicable_eq_files {
            let eq_set = self.load_eq_delete_parquet_cached(&del_key, &delete.file.equality_ids)?;
            if !eq_set.is_empty() {
                for key in matching_keys {
                    eq_per_file
                        .entry(key)
                        .or_default()
                        .push(Arc::clone(&eq_set));
                }
            }
        }

        let mut collapsed_cache: HashMap<Vec<usize>, Arc<Vec<Arc<EqualityDeleteSet>>>> =
            HashMap::new();
        let eq = eq_per_file
            .into_iter()
            .map(|(k, sets)| {
                let sig: Vec<usize> = sets.iter().map(|s| Arc::as_ptr(s) as usize).collect();
                let shared = collapsed_cache
                    .entry(sig)
                    .or_insert_with(|| Arc::new(collapse_file_equality_deletes(sets)));
                (k, Arc::clone(shared))
            })
            .collect();

        Ok(ResolvedDeletes {
            pos: pos_map.into_iter().map(|(k, v)| (k, Arc::new(v))).collect(),
            eq,
        })
    }

    fn delete_io_concurrency(&self) -> usize {
        match self.object_store_opts.mode {
            ObjectStoreScanMode::NaiveSerial => 1,
            _ => self.object_store_opts.io_concurrency.max(1),
        }
    }

    fn prefetch_puffin_dvs(
        &self,
        dvs: &[(&TrackedFile, &TrackedFile, String, String, i64, i64)],
    ) -> exn::Result<(), IoError> {
        let Some(ref store) = self.store else {
            return Ok(());
        };
        let width = self.delete_io_concurrency();
        if width <= 1 || dvs.len() <= 1 {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let uncached: Vec<(String, i64, i64)> = {
            let guard = self.delete_cache.read();
            dvs.iter()
                .filter_map(|(_, _, _, dv_key, offset, size)| {
                    let key = (dv_key.clone(), *offset, *size);
                    (!guard.dv_bitmaps.contains_key(&key) && seen.insert(key.clone()))
                        .then_some(key)
                })
                .collect()
        };
        if uncached.len() <= 1 {
            return Ok(());
        }
        let decoded = run_interleaved_fetch_decode(
            Arc::clone(store),
            uncached,
            width,
            |store, (dv_key, offset, size)| {
                Box::pin(fetch_puffin_dv_blob_async(store, dv_key, *offset, *size))
            },
            |key, blob| Ok((key.clone(), Arc::new(decode_puffin_dv_blob(&blob)?))),
        )?;
        let mut guard = self.delete_cache.write();
        for (key, bm) in decoded {
            if let std::collections::hash_map::Entry::Vacant(slot) = guard.dv_bitmaps.entry(key) {
                slot.insert(bm);
                self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    fn prefetch_pos_delete_parquets(
        &self,
        files: &[(&TrackedFile, Option<String>, String)],
    ) -> exn::Result<(), IoError> {
        let Some(ref store) = self.store else {
            return Ok(());
        };
        let width = self.delete_io_concurrency();
        if width <= 1 || files.len() <= 1 {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let uncached: Vec<String> = {
            let guard = self.delete_cache.read();
            files
                .iter()
                .filter(|(_, _, del_key)| {
                    !guard.pos_delete_files.contains_key(del_key) && seen.insert(del_key.clone())
                })
                .map(|(_, _, del_key)| del_key.clone())
                .collect()
        };
        if uncached.len() <= 1 {
            return Ok(());
        }
        let decoded = run_interleaved_fetch_decode(
            Arc::clone(store),
            uncached,
            width,
            |store, del_key| Box::pin(admitted_hot_bytes_async(store.as_ref(), del_key)),
            |del_key, bytes| {
                let reader = SerializedFileReader::new(bytes)
                    .map_err(crate::object_store::parquet_error_to_io)?;
                let per_file = self.decode_pos_delete_reader(&reader)?;
                Ok((del_key.clone(), Arc::new(per_file)))
            },
        )?;
        let mut guard = self.delete_cache.write();
        for (key, map) in decoded {
            if let std::collections::hash_map::Entry::Vacant(slot) =
                guard.pos_delete_files.entry(key)
            {
                slot.insert(map);
                self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    fn prefetch_eq_delete_parquets(
        &self,
        files: &[(&TrackedFile, Vec<String>, String)],
    ) -> exn::Result<(), IoError> {
        let Some(ref store) = self.store else {
            return Ok(());
        };
        let width = self.delete_io_concurrency();
        if width <= 1 || files.len() <= 1 {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let uncached: Vec<(String, Vec<i32>)> = {
            let guard = self.delete_cache.read();
            files
                .iter()
                .filter_map(|(delete, _, del_key)| {
                    let key = (del_key.clone(), delete.file.equality_ids.clone());
                    (!guard.eq_delete_files.contains_key(&key) && seen.insert(key.clone()))
                        .then_some(key)
                })
                .collect()
        };
        if uncached.len() <= 1 {
            return Ok(());
        }
        let decoded = run_interleaved_fetch_decode(
            Arc::clone(store),
            uncached,
            width,
            |store, (del_key, _)| Box::pin(admitted_hot_bytes_async(store.as_ref(), del_key)),
            |(del_key, equality_ids), bytes| {
                let reader = SerializedFileReader::new(bytes)
                    .map_err(crate::object_store::parquet_error_to_io)?;
                let eq_set = self.decode_eq_delete_reader(&reader, del_key, equality_ids)?;
                Ok(((del_key.clone(), equality_ids.clone()), Arc::new(eq_set)))
            },
        )?;
        let mut guard = self.delete_cache.write();
        for (key, eq_set) in decoded {
            if let std::collections::hash_map::Entry::Vacant(slot) =
                guard.eq_delete_files.entry(key)
            {
                slot.insert(eq_set);
                self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    fn decode_pos_delete_reader<R: FileReader>(
        &self,
        reader: &R,
    ) -> exn::Result<HashMap<String, RoaringTreemap>, IoError> {
        let meta = reader.metadata();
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
            let rg_reader = reader
                .get_row_group(rg_idx)
                .map_err(crate::object_store::parquet_error_to_io)?;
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
        Ok(per_file)
    }

    fn decode_eq_delete_reader<R: FileReader>(
        &self,
        reader: &R,
        del_key: &str,
        equality_ids: &[i32],
    ) -> exn::Result<EqualityDeleteSet, IoError> {
        let meta = reader.metadata();
        let pq_cols = meta.file_metadata().schema_descr().columns();
        let any_has_id = pq_cols
            .iter()
            .any(|c| c.self_type().get_basic_info().has_id());

        let mut col_bindings: Vec<(usize, DataType, DataType)> =
            Vec::with_capacity(equality_ids.len());
        for &eq_id in equality_ids {
            let (ice_field, target_dt) = self.resolve_iceberg_field_by_id(eq_id)?;
            let file_col_idx = match_parquet_column(
                pq_cols,
                any_has_id,
                &ice_field,
                &self.name_mapping,
            )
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
            let rg_reader = reader
                .get_row_group(rg_idx)
                .map_err(crate::object_store::parquet_error_to_io)?;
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
        Ok(EqualityDeleteSet {
            equality_ids: equality_ids.to_vec(),
            deleted_keys,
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
            let file_col_idx = match_parquet_column(
                pq_cols,
                any_has_id,
                &ice_field,
                &self.name_mapping,
            )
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
