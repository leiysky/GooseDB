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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use goose_ir::civil_from_days;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_vector::RowVector;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;

use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::iceberg::deletion_vector::write_puffin_deletion_vectors;
use crate::iceberg::manifest::encode_iceberg_bound;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::manifest::write_manifest_file_to_bytes;
use crate::iceberg::manifest::write_manifest_file_with_version;
use crate::iceberg::manifest::write_manifest_list_to_bytes;
use crate::iceberg::manifest::write_manifest_list_with_meta;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::PartitionFieldSummary;
use crate::iceberg::manifest::LAST_UPDATED_SEQUENCE;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::metadata::discover_local_metadata;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::iceberg_type_to_ir;
use crate::iceberg::metadata::ir_type_to_iceberg;
use crate::iceberg::metadata::is_iceberg_table_dir;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionField;
use crate::iceberg::metadata::PartitionSpec;
use crate::object_store::ObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::parquet_reader::extract_rg_col_stats_with_order;
use crate::parquet_reader::map_parquet_type;
use crate::parquet_writer::write_parquet_file_with_field_ids;
use crate::pread::PreadFile;
use crate::sink::ensure_directories;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;
use crate::sink::validate_relative_file;
use crate::sink::SinkWriteMode;

/// Default Apache Iceberg table format version produced by Goose sinks.
pub const DEFAULT_ICEBERG_FORMAT_VERSION: u8 = 3;

/// Reserved Apache Iceberg field IDs for v2 positional delete Parquet files.
pub const POS_DELETE_FILE_PATH_FIELD_ID: i32 = 2_147_483_546;
pub const POS_DELETE_POS_FIELD_ID: i32 = 2_147_483_545;

#[derive(Debug, Clone)]
pub enum PartitionTransform {
    Identity,
    Year,
}

#[derive(Debug, Clone)]
pub struct PartitionConfig {
    pub source_col: String,
    pub partition_field_name: String,
    pub transform: PartitionTransform,
}

/// Pre-written Parquet file staged for atomic commit into an Apache Iceberg snapshot.
#[derive(Debug, Clone)]
pub struct IcebergStagedFile {
    pub staged_path: PathBuf,
    pub relative_name: String,
    pub partition_values: HashMap<String, Option<ScalarValue>>,
    pub rows_written: u64,
    pub bytes_written: u64,
    /// Set when a remote worker has already uploaded this file directly to object storage.
    pub remote_uri: Option<String>,
    /// Precomputed Parquet footer stats calculated on the worker before removing its local temp
    /// file, avoiding any Coordinator read from local `/tmp`.
    pub precomputed_stats: Option<ParquetFooterStats>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IcebergCommitMode {
    Overwrite,
    Append,
}

#[derive(Debug, Clone)]
pub struct IcebergCommitResult {
    pub format_version: u8,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub metadata_version: u64,
    pub first_row_id: Option<i64>,
    pub next_row_id: Option<i64>,
    pub committed_files: Vec<PathBuf>,
}

/// Maximum optimistic CAS retry attempts for concurrent remote Iceberg `Append` commits.
const MAX_REMOTE_CAS_ATTEMPTS: usize = 3;

#[derive(Default, Clone, Copy)]
struct SnapshotTotals {
    files: i64,
    records: i64,
    bytes: i64,
    delete_files: i64,
    pos_deletes: i64,
    eq_deletes: i64,
}

struct PreparedCommitState {
    metadata: IcebergTableMetadata,
    effective_format_version: u8,
    next_version: u64,
    next_snapshot_id: i64,
    next_seq: i64,
    parent_snapshot_id: Option<i64>,
    active_schema: IcebergSchema,
    active_part_spec: Option<PartitionSpec>,
    prior_manifests: Vec<ManifestListEntry>,
    prior_meta_log_entry: Option<(i64, String)>,
    prior_totals: SnapshotTotals,
}

struct PreparedStagedEntry<'a> {
    data_uri: String,
    file_len: i64,
    partition_values: &'a HashMap<String, Option<ScalarValue>>,
    footer_stats: ParquetFooterStats,
}

struct DeleteEntryParams<'a> {
    snapshot_id: i64,
    sequence_number: i64,
    data: &'a DataFileEntry,
    path: &'a str,
    format: &'a str,
    bytes: i64,
    count: i64,
    blob: Option<(i64, i64)>,
}

/// Computes the Iceberg `PARQUET:field_id` list that staged Parquet files should embed
/// before committing to `table_dir`.
///
/// - For a new table, assigns sequential IDs `1..=schema.len()`.
/// - For `Append` to an existing table, reuses the active schema's field IDs by column name.
/// - For `Overwrite` on an existing table, preserves matching `(name, type)` field IDs and assigns
///   `last_column_id + 1, ...` for any new columns.
fn resolve_field_ids_from_metadata(
    meta: &IcebergTableMetadata,
    schema: &Schema,
    write_mode: SinkWriteMode,
) -> exn::Result<Vec<i32>, IoError> {
    let prev_schema = meta.current_schema()?;
    match write_mode {
        SinkWriteMode::Append => {
            let mut ids = Vec::with_capacity(schema.len());
            for f in &schema.fields {
                let Some(prev) = prev_schema.fields.iter().find(|pf| pf.name == f.name) else {
                    return Err(exn::Exn::new(IoError::data_corruption(format!(
                        "Iceberg APPEND column '{}' not found in existing table schema",
                        f.name
                    ))));
                };
                ids.push(prev.id);
            }
            Ok(ids)
        }
        SinkWriteMode::Overwrite | SinkWriteMode::ErrorIfExists => {
            let mut next_id = meta.last_column_id;
            let mut ids = Vec::with_capacity(schema.len());
            for f in &schema.fields {
                ir_type_to_iceberg(&f.data_type)?;
                if let Some(prev) = overwrite_reusable_field(prev_schema, &f.name, &f.data_type) {
                    ids.push(prev.id);
                } else {
                    next_id = next_id
                        .checked_add(1)
                        .ok_or_else(|| IoError::overflow("Iceberg field ID overflow"))?;
                    ids.push(next_id);
                }
            }
            Ok(ids)
        }
    }
}

pub(crate) fn resolve_iceberg_write_field_ids(
    table_dir: &Path,
    schema: &Schema,
    write_mode: SinkWriteMode,
) -> exn::Result<Vec<i32>, IoError> {
    if is_iceberg_table_dir(table_dir) {
        let meta = IcebergTableMetadata::load_from_table_dir(table_dir)?;
        return resolve_field_ids_from_metadata(&meta, schema, write_mode);
    }
    Ok((1..=schema.len() as i32).collect())
}

pub(crate) fn resolve_iceberg_write_field_ids_location(
    location: &str,
    schema: &Schema,
    write_mode: SinkWriteMode,
    credentials: &StorageCredentials,
    catalog: Option<&goose_ir::plan::IcebergCatalogWrite>,
) -> exn::Result<Vec<i32>, IoError> {
    if let Some(target) = catalog {
        let Some((_, path)) = &target.base else {
            return Ok((1..=schema.len() as i32).collect());
        };
        let meta = super::directory_catalog::pinned_write_metadata(location, path, credentials)?;
        return resolve_field_ids_from_metadata(&meta, schema, write_mode);
    }
    if !is_remote_uri(location) {
        let path = local_path_from_location(location)?;
        return resolve_iceberg_write_field_ids(&path, schema, write_mode);
    }
    let store = OpenDalObjectStore::from_uri(location, credentials.clone())?;
    if let Some((_, _, meta)) = find_latest_metadata_location_in_store(&store, location)? {
        return resolve_field_ids_from_metadata(&meta, schema, write_mode);
    }
    Ok((1..=schema.len() as i32).collect())
}

/// Writes a local Apache Iceberg v2 or v3 table directory with data files,
/// Avro manifests, manifest list, TableMetadata JSON, `version-hint.text`,
/// and optional positional delete files (v2 Parquet) or Deletion Vectors (v3 Puffin/Roaring64).
pub struct IcebergTableWriter;

impl IcebergTableWriter {
    /// Writes a backward-compatible Iceberg v2 table (used by existing v2 tests).
    pub fn write_table(
        table_dir: &Path,
        schema: &Schema,
        batches: &[RowVector],
        partition: Option<PartitionConfig>,
        max_row_group_size: usize,
        positional_deletes: &[(usize, Vec<u64>)],
    ) -> exn::Result<(), IoError> {
        Self::write_table_with_version(
            table_dir,
            schema,
            batches,
            partition,
            max_row_group_size,
            positional_deletes,
            2,
        )
    }

    /// Writes a local Iceberg v3 table (`format-version: 3`) with Row Lineage
    /// (`next-row-id`, `first-row-id`, `added-rows`) and v3 Puffin Roaring64 Deletion Vectors.
    pub fn write_table_v3(
        table_dir: &Path,
        schema: &Schema,
        batches: &[RowVector],
        partition: Option<PartitionConfig>,
        max_row_group_size: usize,
        deletion_vectors: &[(usize, Vec<u64>)],
    ) -> exn::Result<(), IoError> {
        Self::write_table_with_version(
            table_dir,
            schema,
            batches,
            partition,
            max_row_group_size,
            deletion_vectors,
            3,
        )
    }

    pub fn write_table_with_version(
        table_dir: &Path,
        schema: &Schema,
        batches: &[RowVector],
        partition: Option<PartitionConfig>,
        max_row_group_size: usize,
        positional_deletes: &[(usize, Vec<u64>)],
        format_version: u8,
    ) -> exn::Result<(), IoError> {
        validate_format_version(format_version)?;
        let _lock = lock_sink_target(table_dir)?;
        if load_existing_metadata_version(table_dir)?.is_some() {
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at {}",
                table_dir.display()
            ))));
        }
        let mut artifacts = CommitArtifacts::default();
        let is_v3 = format_version >= 3;

        let meta_dir = table_dir.join("metadata");
        ensure_directories(table_dir, Path::new("data"))?;
        ensure_directories(table_dir, Path::new("metadata"))?;
        let table_uri = path_to_file_uri(table_dir)?;

        let ice_schema = ir_schema_to_iceberg(schema, 0)?;
        let field_ids: Vec<i32> = ice_schema.fields.iter().map(|f| f.id).collect();
        let part_spec = Some(build_configured_partition_spec(schema, partition.as_ref())?);

        let compact_all =
            RowVector::concat(Arc::new(schema.clone()), batches).map_err(IoError::from_vector)?;
        if compact_all.num_rows > u32::MAX as usize {
            return Err(exn::Exn::new(IoError::internal(
                "Too many rows for Iceberg writer partition indices",
            )));
        }

        let groups = group_rows_by_partition(schema, &compact_all, partition.as_ref())?;

        let snapshot_id = 1_i64;
        let mut manifest_entries = Vec::new();
        let mut total_rows = 0i64;
        let mut total_bytes = 0i64;

        for (file_idx, (part_key, row_indices)) in groups.into_iter().enumerate() {
            let sub_batch = compact_all.take(&row_indices);
            let rel_path = format!("data/part-{file_idx:05}.parquet");
            let abs_path = table_dir.join(&rel_path);
            artifacts.paths.push(abs_path.clone());
            write_parquet_file_with_field_ids(
                &abs_path,
                schema,
                &field_ids,
                std::slice::from_ref(&sub_batch),
                max_row_group_size,
            )?;
            let file_len = local_file_len(&abs_path)?;
            let file_uri = child_uri(&table_uri, &rel_path);

            let footer_stats = compute_parquet_footer_stats(&abs_path, schema, &ice_schema)?;
            let (lower_bounds, upper_bounds, null_value_counts) =
                if footer_stats.lower_bounds.is_empty() && sub_batch.num_rows > 0 {
                    compute_batch_bounds(schema, &sub_batch)
                } else {
                    (
                        footer_stats.lower_bounds,
                        footer_stats.upper_bounds,
                        footer_stats.null_value_counts,
                    )
                };

            let mut part_map = HashMap::new();
            if let Some(pc) = &partition {
                part_map.insert(pc.partition_field_name.clone(), part_key);
            }

            let rec_cnt = sub_batch.num_rows as i64;
            total_rows += rec_cnt;
            total_bytes += file_len;

            manifest_entries.push(build_data_manifest_entry(
                snapshot_id,
                1,
                file_uri,
                part_map,
                rec_cnt,
                file_len,
                footer_stats.column_sizes,
                footer_stats.value_counts,
                null_value_counts,
                lower_bounds,
                upper_bounds,
                footer_stats.split_offsets,
            ));
        }

        let deletes_by_index = normalize_positional_deletes(positional_deletes, &manifest_entries)?;
        let (delete_entries, total_pos_deletes) = write_table_deletes(
            table_dir,
            &table_uri,
            snapshot_id,
            is_v3,
            &manifest_entries,
            deletes_by_index,
            &mut artifacts,
        )?;

        let mut manifests = Vec::new();
        for (content, entries, suffix) in [
            (0, &manifest_entries, "data"),
            (1, &delete_entries, "deletes"),
        ] {
            if entries.is_empty() {
                continue;
            }
            let manifest_rel = format!("metadata/snap-{snapshot_id}-{suffix}.avro");
            let manifest_abs = table_dir.join(&manifest_rel);
            let manifest_uri = child_uri(&table_uri, &manifest_rel);
            artifacts.paths.push(manifest_abs.clone());
            write_manifest_file_with_version(
                &manifest_abs,
                &ice_schema,
                part_spec.as_ref(),
                entries,
                format_version,
            )?;
            let part_summaries = compute_partition_summaries(part_spec.as_ref(), entries);
            manifests.push(ManifestListEntry {
                manifest_path: manifest_uri,
                manifest_length: local_file_len(&manifest_abs)?,
                partition_spec_id: 0,
                content,
                sequence_number: 1,
                min_sequence_number: 1,
                added_snapshot_id: snapshot_id,
                added_files_count: entries.len() as i32,
                existing_files_count: 0,
                deleted_files_count: 0,
                added_rows_count: Some(entries.iter().map(|e| e.data_file.record_count).sum()),
                existing_rows_count: Some(0),
                deleted_rows_count: 0,
                partitions: part_summaries,
                first_row_id: (is_v3 && content == 0).then_some(0),
            });
        }

        let ml_rel = format!("metadata/snap-{snapshot_id}-manifest-list.avro");
        let ml_abs = table_dir.join(&ml_rel);
        let ml_uri = child_uri(&table_uri, &ml_rel);
        artifacts.paths.push(ml_abs.clone());
        write_manifest_list_with_meta(&ml_abs, &manifests, format_version, snapshot_id, None, 1)?;

        let ts = current_timestamp_ms();
        let mut metadata = new_empty_metadata(
            format_version,
            table_uri,
            ts,
            ice_schema,
            part_spec,
            schema.len() as i32,
        );
        let totals = SnapshotTotals {
            files: manifest_entries.len() as i64,
            records: total_rows,
            bytes: total_bytes,
            delete_files: delete_entries.len() as i64,
            pos_deletes: total_pos_deletes,
            eq_deletes: 0,
        };
        let summary = build_commit_summary(
            IcebergCommitMode::Append,
            manifest_entries.len(),
            total_rows,
            total_bytes,
            totals,
        );
        apply_snapshot_to_metadata(
            &mut metadata,
            snapshot_id,
            None,
            1,
            ts,
            ml_uri,
            0,
            summary,
            is_v3.then_some(0),
            is_v3.then_some(total_rows),
            is_v3.then_some(total_rows),
        );

        artifacts.sync(table_dir)?;
        write_metadata_and_hint(&meta_dir, 1, &metadata, None)?;
        artifacts.paths.clear();
        Ok(())
    }

    /// Atomically commits pre-written staged Parquet files into an Apache Iceberg v3 (default)
    /// or v2 table.
    pub fn commit_parquet_files(
        table_dir: &Path,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        mode: IcebergCommitMode,
        requested_format_version: u8,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let _lock = lock_sink_target(table_dir)?;
        Self::commit_parquet_files_locked(
            table_dir,
            schema,
            partition_by,
            staged_files,
            mode,
            false,
            &SinkOptions::default().with_format_version(requested_format_version),
            &StorageCredentials::default(),
        )
    }

    /// Commits staged files while the caller holds the table's sink lock.
    ///
    /// With `error_if_exists`, an existing table is checked under that lock and the
    /// commit fails with a CAS conflict before any staged file moves.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the remote commit entry point plus the create-only flag"
    )]
    pub(crate) fn commit_parquet_files_locked(
        table_dir: &Path,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        mode: IcebergCommitMode,
        error_if_exists: bool,
        options: &SinkOptions,
        credentials: &StorageCredentials,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let table_uri = path_to_file_uri(table_dir)?;
        let catalog = options
            .iceberg_catalog
            .as_ref()
            .map(|target| {
                super::directory_catalog::CatalogCommit::open(target, &table_uri, credentials)
            })
            .transpose()?;
        validate_format_version(options.effective_iceberg_format_version())?;
        crate::AdaptiveEncoderConfig::from_sink_options(options).validate_for_schema(schema)?;
        validate_distinct_staged_files(staged_files)?;

        let meta_dir = table_dir.join("metadata");
        ensure_directories(table_dir, Path::new("data"))?;
        ensure_directories(table_dir, Path::new("metadata"))?;
        let existing_uri = if let Some(catalog) = &catalog {
            catalog.existing()?
        } else {
            match load_existing_metadata_version(table_dir)? {
                Some((ver, path, meta)) => Some((ver, path_to_file_uri(&path)?, meta)),
                None => None,
            }
        };
        if catalog.is_none() && error_if_exists && existing_uri.is_some() {
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at {}",
                table_dir.display()
            ))));
        }
        if catalog.is_none()
            && existing_uri.is_none()
            && !crate::sink::discover_parquet_files(table_dir)?.is_empty()
        {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Cannot publish a new Iceberg table over an existing Parquet dataset",
            )));
        }
        let now_ms = current_timestamp_ms();
        let state = prepare_commit_state(
            existing_uri,
            None,
            table_dir,
            &table_uri,
            true,
            schema,
            partition_by,
            mode,
            options,
            now_ms,
        )?;

        let mut artifacts = CommitArtifacts::default();
        let commit_id = new_run_id();
        let base_uri = state.metadata.location.clone();
        let mut committed_files = Vec::with_capacity(staged_files.len());
        let mut prepared = Vec::with_capacity(staged_files.len());

        for sf in staged_files {
            let data_rel = format!(
                "data/snap-{}-{commit_id}/{}",
                state.next_snapshot_id, sf.relative_name
            );
            let dest_abs = table_dir.join(&data_rel);
            let data_uri = child_uri(&base_uri, &data_rel);
            if let Some(parent) = dest_abs.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    IoError::internal(format!("Failed to create {}: {e}", parent.display()))
                })?;
            }
            let footer_stats =
                compute_parquet_footer_stats(&sf.staged_path, schema, &state.active_schema)?;
            validate_claimed_row_count(sf.rows_written, footer_stats.record_count)?;
            move_file(&sf.staged_path, &dest_abs)?;
            artifacts.paths.push(dest_abs.clone());
            let file_len = local_file_len(&dest_abs)?;
            committed_files.push(dest_abs);
            prepared.push(PreparedStagedEntry {
                data_uri,
                file_len,
                partition_values: &sf.partition_values,
                footer_stats,
            });
        }

        let prior_log = state.prior_meta_log_entry.clone();
        let next_ver = state.next_version;
        let (metadata, result) = build_snapshot_artifacts(
            state,
            mode,
            now_ms,
            &commit_id,
            prepared,
            committed_files,
            |rel, bytes| {
                let abs = table_dir.join(rel);
                if let Some(parent) = abs.parent() {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        IoError::data_corruption(format!(
                            "Failed to create {}: {e}",
                            parent.display()
                        ))
                    })?;
                }
                artifacts.paths.push(abs.clone());
                let len = bytes.len() as i64;
                crate::local_io::AdmittedFile::write_file(&abs, bytes).map_err(|e| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Failed to write {}: {e}",
                        abs.display()
                    )))
                })?;
                Ok(len)
            },
        )?;

        artifacts.sync(table_dir)?;
        if let Some(catalog) = catalog {
            let bytes = serialize_iceberg_metadata_json(&metadata, prior_log)?;
            // Publication may succeed before its response is lost.
            artifacts.paths.clear();
            catalog.publish(&commit_id, bytes)?;
        } else {
            write_metadata_and_hint(&meta_dir, next_ver, &metadata, prior_log)?;
            artifacts.paths.clear();
        }
        Ok(result)
    }

    /// Creates an empty Apache Iceberg v2 or v3 table at a local path or remote object-storage URI
    /// (`s3://`, `gs://`, `az://`), writing an initial `metadata/v1.metadata.json` with zero
    /// snapshots so immediate `SELECT`, `DESCRIBE`, `INSERT INTO`, and external readers work.
    ///
    /// Returns the published metadata file URI or local path string.
    pub fn create_empty_table_location(
        location: &str,
        schema: &Schema,
        partition_by: &[String],
        format_version: u8,
        replace: bool,
        credentials: &StorageCredentials,
    ) -> exn::Result<String, IoError> {
        Self::create_empty_table_with_options(
            location,
            schema,
            partition_by,
            &SinkOptions::default().with_format_version(format_version),
            replace,
            credentials,
        )
    }

    pub fn create_empty_table_with_options(
        location: &str,
        schema: &Schema,
        partition_by: &[String],
        options: &SinkOptions,
        replace: bool,
        credentials: &StorageCredentials,
    ) -> exn::Result<String, IoError> {
        let format_version = options.effective_iceberg_format_version();
        validate_format_version(format_version)?;
        crate::AdaptiveEncoderConfig::from_sink_options(options).validate_for_schema(schema)?;
        let now_ms = current_timestamp_ms();

        if let Some(target) = &options.iceberg_catalog {
            let catalog =
                super::directory_catalog::CatalogCommit::open(target, location, credentials)?;
            let remote = is_remote_uri(location);
            let table_uri = if remote {
                location.trim_end_matches('/').to_owned()
            } else {
                path_to_file_uri(&local_path_from_location(location)?)?
            };
            let built = build_empty_table_metadata(
                catalog.existing()?,
                EmptyTableBuildSpec {
                    table_uri,
                    options,
                    force_file_uri_location: !remote,
                    schema,
                    partition_by,
                    format_version,
                    replace,
                    now_ms,
                    conflict_label: &redact_uri(location),
                },
            )?;
            return catalog.publish(
                &new_run_id(),
                serialize_iceberg_metadata_json(&built.metadata, built.prior_log)?,
            );
        }

        if !is_remote_uri(location) {
            let table_dir = local_path_from_location(location)?;
            let _lock = lock_sink_target(&table_dir)?;
            let existing = match load_existing_metadata_version(&table_dir)? {
                Some((ver, path, meta)) => Some((ver, path_to_file_uri(&path)?, meta)),
                None => None,
            };
            let table_uri = path_to_file_uri(&table_dir)?;
            let BuiltTableMetadata {
                next_ver,
                metadata,
                prior_log,
            } = build_empty_table_metadata(
                existing,
                EmptyTableBuildSpec {
                    table_uri,
                    options,
                    force_file_uri_location: true,
                    schema,
                    partition_by,
                    format_version,
                    replace,
                    now_ms,
                    conflict_label: &table_dir.display().to_string(),
                },
            )?;
            if next_ver == 1 {
                ensure_directories(&table_dir, Path::new("data"))?;
                ensure_directories(&table_dir, Path::new("metadata"))?;
            }
            write_metadata_and_hint(&table_dir.join("metadata"), next_ver, &metadata, prior_log)?;
            return Ok(table_dir
                .join("metadata")
                .join(format!("v{next_ver}.metadata.json"))
                .to_string_lossy()
                .into_owned());
        }

        let base_uri = location.trim_end_matches('/').to_owned();
        let store = OpenDalObjectStore::from_uri(&base_uri, credentials.clone())?;
        let existing = find_latest_metadata_location_in_store(&store, &base_uri)?;
        let BuiltTableMetadata {
            next_ver,
            metadata,
            prior_log,
        } = build_empty_table_metadata(
            existing,
            EmptyTableBuildSpec {
                table_uri: base_uri.clone(),
                options,
                force_file_uri_location: false,
                schema,
                partition_by,
                format_version,
                replace,
                now_ms,
                conflict_label: &redact_uri(&base_uri),
            },
        )?;
        write_remote_metadata_and_hint(&store, &base_uri, &metadata, next_ver, prior_log, None)
    }

    /// Atomically commits staged local Parquet files to a local path OR remote object-storage
    /// Iceberg location (`s3://`, `gs://`, `az://`).
    ///
    /// For remote URIs, Parquet data files, Avro manifests, and the manifest list are uploaded via
    /// `OpenDalObjectStore::write_all`, and `metadata/v{next}.metadata.json` is published
    /// atomically via `OpenDalObjectStore::write_if_not_exists`. On `Append`, bounded optimistic
    /// CAS retries (`<= 3` attempts) handle concurrent writers; uncommitted remote objects are
    /// cleaned up on failure.
    pub fn commit_parquet_files_location(
        location: &str,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        write_mode: SinkWriteMode,
        requested_format_version: u8,
        credentials: &StorageCredentials,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        Self::commit_parquet_files_location_with_options(
            location,
            schema,
            partition_by,
            staged_files,
            write_mode,
            &SinkOptions::default().with_format_version(requested_format_version),
            credentials,
        )
    }

    pub(crate) fn commit_parquet_files_location_with_options(
        location: &str,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        write_mode: SinkWriteMode,
        options: &SinkOptions,
        credentials: &StorageCredentials,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let requested_format_version = options.effective_iceberg_format_version();
        let mode = match write_mode {
            SinkWriteMode::Append => IcebergCommitMode::Append,
            SinkWriteMode::Overwrite | SinkWriteMode::ErrorIfExists => IcebergCommitMode::Overwrite,
        };
        let error_if_exists = write_mode == SinkWriteMode::ErrorIfExists;
        if !is_remote_uri(location) {
            let table_dir = local_path_from_location(location)?;
            let _lock = lock_sink_target(&table_dir)?;
            return Self::commit_parquet_files_locked(
                &table_dir,
                schema,
                partition_by,
                staged_files,
                mode,
                error_if_exists,
                options,
                credentials,
            );
        }

        validate_format_version(requested_format_version)?;
        crate::AdaptiveEncoderConfig::from_sink_options(options).validate_for_schema(schema)?;
        validate_distinct_staged_files(staged_files)?;

        if staged_files
            .iter()
            .any(|file| file.remote_uri.is_some() && file.precomputed_stats.is_none())
        {
            exn::bail!(IoError::internal(
                "Remote Iceberg worker file is missing precomputed footer statistics"
            ));
        }

        let base_uri = location.trim_end_matches('/').to_owned();
        let store = Arc::new(OpenDalObjectStore::from_uri(
            &base_uri,
            credentials.clone(),
        )?);
        let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;

        let worker_uris = || {
            staged_files
                .iter()
                .filter_map(|file| file.remote_uri.as_deref())
        };
        let catalog = options
            .iceberg_catalog
            .as_ref()
            .map(|target| {
                super::directory_catalog::CatalogCommit::open(target, &base_uri, credentials)
            })
            .transpose()?;
        if catalog.is_none()
            && error_if_exists
            && find_latest_metadata_location_in_store(&store, &base_uri)?.is_some()
        {
            // A replay can refer to worker files that the existing table already publishes.
            crate::IoGlobalContext::current().retain_uncertain_uploads(worker_uris());
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at '{}'",
                redact_uri(&base_uri)
            ))));
        }

        let mut uploaded_data_artifacts = RemoteCommitArtifacts::new(Arc::clone(&store));
        let upload_id = new_run_id();

        struct UploadedStagedFile<'a> {
            data_uri: String,
            file_len: i64,
            staged: &'a IcebergStagedFile,
        }

        // Upload Parquet data files once under a unique commit prefix (or adopt already-uploaded
        // worker URIs) so optimistic CAS retries only re-build and publish metadata/manifests.
        let mut uploaded_files = Vec::with_capacity(staged_files.len());
        let mut committed_files = Vec::with_capacity(staged_files.len());
        let prefix = format!("{base_uri}/");
        for sf in staged_files {
            if let Some(ref existing_uri) = sf.remote_uri {
                if !existing_uri.starts_with(&prefix) {
                    return Err(exn::Exn::new(IoError::internal(
                        "Worker remote Iceberg data file URI is outside the target table location",
                    )));
                }
                let file_len = i64::try_from(sf.bytes_written)
                    .map_err(|_| IoError::overflow("Iceberg data file byte size overflow"))?;
                uploaded_data_artifacts.push(existing_uri.clone());
                committed_files.push(PathBuf::from(existing_uri));
                uploaded_files.push(UploadedStagedFile {
                    data_uri: existing_uri.clone(),
                    file_len,
                    staged: sf,
                });
                continue;
            }
            let bytes = crate::local_io::AdmittedFile::read_file(&sf.staged_path).map_err(|e| {
                IoError::internal(format!(
                    "Failed to read staged Parquet file {}: {e}",
                    sf.staged_path.display()
                ))
            })?;
            let file_len = bytes.len() as i64;
            let data_rel = format!("data/commit-{upload_id}/{}", sf.relative_name);
            let data_uri = child_uri(&base_uri, &data_rel);
            crate::block_on_io(store.write_all(&data_uri, bytes))?;
            uploaded_data_artifacts.push(data_uri.clone());
            committed_files.push(PathBuf::from(&data_uri));
            uploaded_files.push(UploadedStagedFile {
                data_uri,
                file_len,
                staged: sf,
            });
        }

        let max_attempts = if catalog.is_none() && mode == IcebergCommitMode::Append {
            MAX_REMOTE_CAS_ATTEMPTS
        } else {
            1
        };

        for attempt in 0..max_attempts {
            let mut attempt_artifacts = RemoteCommitArtifacts::new(Arc::clone(&store));
            // Create-only commits use the absent state validated before adoption. The
            // conditional write still rejects a concurrent creator of version 1.
            let existing = if let Some(catalog) = &catalog {
                catalog.existing()?
            } else if error_if_exists {
                None
            } else {
                find_latest_metadata_location_in_store(&store, &base_uri)?
            };
            let now_ms = current_timestamp_ms();
            let state = prepare_commit_state(
                existing,
                Some(&obj_store),
                Path::new(""),
                &base_uri,
                false,
                schema,
                partition_by,
                mode,
                options,
                now_ms,
            )?;

            let mut prepared = Vec::with_capacity(uploaded_files.len());
            for uf in &uploaded_files {
                let footer_stats = match &uf.staged.precomputed_stats {
                    Some(pre) => {
                        validate_precomputed_footer_stats(pre, &state.active_schema)?;
                        pre.clone()
                    }
                    None => compute_parquet_footer_stats(
                        &uf.staged.staged_path,
                        schema,
                        &state.active_schema,
                    )?,
                };
                validate_claimed_row_count(uf.staged.rows_written, footer_stats.record_count)?;
                prepared.push(PreparedStagedEntry {
                    data_uri: uf.data_uri.clone(),
                    file_len: uf.file_len,
                    partition_values: &uf.staged.partition_values,
                    footer_stats,
                });
            }

            let attempt_id = new_run_id();
            let prior_log = state.prior_meta_log_entry.clone();
            let next_ver = state.next_version;
            let meta_loc = state.metadata.location.clone();
            let (metadata, result) = build_snapshot_artifacts(
                state,
                mode,
                now_ms,
                &attempt_id,
                prepared,
                committed_files.clone(),
                |rel, bytes| {
                    let uri = child_uri(&meta_loc, rel);
                    let len = bytes.len() as i64;
                    crate::block_on_io(store.write_all(&uri, bytes))?;
                    attempt_artifacts.push(uri);
                    Ok(len)
                },
            )?;

            let meta_bytes = serialize_iceberg_metadata_json(&metadata, prior_log)?;
            if let Some(catalog) = &catalog {
                attempt_artifacts.keys.clear();
                uploaded_data_artifacts.keys.clear();
                if let Err(err) = catalog.publish(&attempt_id, meta_bytes) {
                    crate::IoGlobalContext::current().retain_uncertain_uploads(worker_uris());
                    return Err(err);
                }
                return Ok(result);
            }
            let meta_uri = child_uri(
                &metadata.location,
                &format!("metadata/v{next_ver}.metadata.json"),
            );
            // A response can be lost after the conditional write takes effect. Keep cleanup
            // disarmed until the observed metadata proves this attempt did not commit.
            let attempts = std::mem::take(&mut attempt_artifacts.keys);
            let mut uploads = std::mem::take(&mut uploaded_data_artifacts.keys);
            match publish_remote_metadata_cas(&store, &meta_uri, meta_bytes) {
                RemoteMetadataPublish::Committed => {
                    write_remote_version_hint(&store, &metadata.location, next_ver);
                    return Ok(result);
                }
                RemoteMetadataPublish::DefiniteConflict(error) => {
                    attempt_artifacts.keys = attempts;
                    if error_if_exists {
                        let workers = worker_uris().collect::<HashSet<_>>();
                        crate::IoGlobalContext::current()
                            .retain_uncertain_uploads(workers.iter().copied());
                        uploads.retain(|uri| !workers.contains(uri.as_str()));
                    }
                    uploaded_data_artifacts.keys = uploads;
                    if mode == IcebergCommitMode::Append && attempt + 1 < max_attempts {
                        continue;
                    }
                    return Err(error);
                }
                RemoteMetadataPublish::DefiniteNotCommitted(error) => {
                    attempt_artifacts.keys = attempts;
                    uploaded_data_artifacts.keys = uploads;
                    return Err(error);
                }
                RemoteMetadataPublish::Ambiguous(error) => {
                    crate::IoGlobalContext::current()
                        .retain_uncertain_uploads(uploads.iter().map(String::as_str));
                    return Err(error);
                }
            }
        }

        Err(exn::Exn::new(IoError::cas_conflict(format!(
            "Remote Iceberg append to '{}' exceeded {max_attempts} CAS retry attempts",
            redact_uri(&base_uri)
        ))))
    }
}

enum RemoteMetadataPublish {
    Committed,
    DefiniteConflict(exn::Exn<IoError>),
    DefiniteNotCommitted(exn::Exn<IoError>),
    Ambiguous(exn::Exn<IoError>),
}

fn publish_remote_metadata_cas(
    store: &OpenDalObjectStore,
    meta_uri: &str,
    meta_bytes: Vec<u8>,
) -> RemoteMetadataPublish {
    let meta_bytes = bytes::Bytes::from(meta_bytes);
    let Err(error) = crate::block_on_io(store.write_if_not_exists(meta_uri, meta_bytes.clone()))
    else {
        return RemoteMetadataPublish::Committed;
    };

    match crate::object_store::block_on_cleanup_io(store.read_all(meta_uri)) {
        Ok(current) if current == meta_bytes => RemoteMetadataPublish::Committed,
        Ok(_) => {
            let error = if error.code == goose_ir::ErrorCode::CasConflict {
                error
            } else {
                error.raise(IoError::cas_conflict(format!(
                    "Iceberg metadata was published by another writer at '{}'",
                    redact_uri(meta_uri),
                )))
            };
            RemoteMetadataPublish::DefiniteConflict(error)
        }
        Err(read_error)
            if read_error.code == goose_ir::ErrorCode::TableNotFound
                && is_definite_publish_rejection(error.code) =>
        {
            RemoteMetadataPublish::DefiniteNotCommitted(error)
        }
        Err(read_error) => {
            log::warn!(
                "Could not verify Iceberg metadata at '{}' after a failed publish ({}); retaining uploaded files",
                redact_uri(meta_uri),
                read_error.code,
            );
            RemoteMetadataPublish::Ambiguous(error)
        }
    }
}

fn is_definite_publish_rejection(code: goose_ir::ErrorCode) -> bool {
    // A missing read-back proves absence after a definitive rejection. After a timeout
    // or transport fault, the request can still reach the origin after that read.
    matches!(
        code,
        goose_ir::ErrorCode::CasConflict
            | goose_ir::ErrorCode::AccessDenied
            | goose_ir::ErrorCode::AuthRequired
            | goose_ir::ErrorCode::Expired
            | goose_ir::ErrorCode::InvalidSql
            | goose_ir::ErrorCode::TableNotFound
    )
}

fn write_remote_version_hint(store: &OpenDalObjectStore, publish_root: &str, version: u64) {
    let hint_uri = child_uri(publish_root, "metadata/version-hint.text");
    let _ = crate::block_on_io(store.write_all(&hint_uri, version.to_string().into_bytes()));
}

pub(crate) fn write_remote_metadata_and_hint(
    store: &OpenDalObjectStore,
    publish_root: &str,
    metadata: &IcebergTableMetadata,
    version: u64,
    prior_meta_log: Option<(i64, String)>,
    mut artifacts: Option<&mut RemoteCommitArtifacts>,
) -> exn::Result<String, IoError> {
    let meta_bytes = serialize_iceberg_metadata_json(metadata, prior_meta_log)?;
    let meta_uri = child_uri(publish_root, &format!("metadata/v{version}.metadata.json"));
    let keys = artifacts
        .as_mut()
        .map(|guard| std::mem::take(&mut guard.keys));
    match publish_remote_metadata_cas(store, &meta_uri, meta_bytes) {
        RemoteMetadataPublish::Committed => {}
        RemoteMetadataPublish::DefiniteConflict(error)
        | RemoteMetadataPublish::DefiniteNotCommitted(error) => {
            if let Some((guard, keys)) = artifacts.zip(keys) {
                guard.keys = keys;
            }
            return Err(error);
        }
        RemoteMetadataPublish::Ambiguous(error) => {
            crate::IoGlobalContext::current()
                .retain_uncertain_uploads(keys.iter().flatten().map(String::as_str));
            return Err(error);
        }
    }
    write_remote_version_hint(store, publish_root, version);
    Ok(meta_uri)
}

fn local_file_len(path: &Path) -> exn::Result<i64, IoError> {
    Ok(std::fs::metadata(path)
        .map_err(|e| IoError::internal(format!("Failed to stat {}: {e}", path.display())))?
        .len() as i64)
}

fn validate_distinct_staged_files(staged_files: &[IcebergStagedFile]) -> exn::Result<(), IoError> {
    let mut seen = HashSet::new();
    for staged in staged_files {
        validate_relative_file(Path::new(&staged.relative_name))?;
        if !seen.insert(&staged.relative_name) {
            return Err(exn::Exn::new(IoError::internal(
                "Duplicate staged Iceberg data path",
            )));
        }
    }
    Ok(())
}

fn validate_claimed_row_count(rows_written: u64, record_count: i64) -> exn::Result<(), IoError> {
    let claimed = i64::try_from(rows_written)
        .map_err(|_| IoError::invalid_sql("Invalid Iceberg staged row count"))?;
    if (claimed != 0 && claimed != record_count) || record_count < 0 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Iceberg staged row count disagrees with the Parquet footer",
        )));
    }
    Ok(())
}

fn new_empty_metadata(
    format_version: u8,
    location: String,
    now_ms: i64,
    ice_schema: IcebergSchema,
    part_spec: Option<PartitionSpec>,
    last_column_id: i32,
) -> IcebergTableMetadata {
    IcebergTableMetadata {
        format_version: i32::from(format_version),
        table_uuid: new_table_uuid(),
        location,
        last_sequence_number: 0,
        last_updated_ms: now_ms,
        last_column_id,
        current_schema_id: ice_schema.schema_id,
        schemas: vec![ice_schema],
        default_spec_id: part_spec.as_ref().map_or(0, |s| s.spec_id),
        partition_specs: part_spec.into_iter().collect(),
        properties: HashMap::new(),
        current_snapshot_id: None,
        snapshots: Vec::new(),
        next_row_id: (format_version >= 3).then_some(0),
        extra: HashMap::new(),
    }
}

struct EmptyTableBuildSpec<'a> {
    options: &'a SinkOptions,
    table_uri: String,
    force_file_uri_location: bool,
    schema: &'a Schema,
    partition_by: &'a [String],
    format_version: u8,
    replace: bool,
    now_ms: i64,
    conflict_label: &'a str,
}

struct BuiltTableMetadata {
    next_ver: u64,
    metadata: IcebergTableMetadata,
    prior_log: Option<(i64, String)>,
}

fn build_empty_table_metadata(
    existing: Option<(u64, String, IcebergTableMetadata)>,
    spec: EmptyTableBuildSpec<'_>,
) -> exn::Result<BuiltTableMetadata, IoError> {
    if let Some((prev_ver, prev_uri, prev_meta)) = existing {
        if !spec.replace {
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at '{}'",
                spec.conflict_label
            ))));
        }
        let prev_ts = prev_meta.last_updated_ms;
        let next_ver = prev_ver
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;
        let eff_ver = spec
            .format_version
            .max(prev_meta.format_version.max(2) as u8);
        let mut updated = prev_meta;
        updated.set_write_options(spec.options);
        updated.format_version = i32::from(eff_ver);
        if spec.force_file_uri_location && !updated.location.starts_with("file://") {
            updated.location = spec.table_uri;
        }
        let new_schema = evolve_overwrite_schema(&mut updated, spec.schema, false)?;
        let _ = evolve_overwrite_partition_spec(
            &mut updated,
            spec.schema,
            &new_schema,
            spec.partition_by,
            false,
        )?;
        updated.current_snapshot_id = None;
        updated.last_updated_ms = spec.now_ms;
        if eff_ver >= 3 && updated.next_row_id.is_none() {
            updated.next_row_id = Some(0);
        }
        Ok(BuiltTableMetadata {
            next_ver,
            metadata: updated,
            prior_log: Some((prev_ts, prev_uri)),
        })
    } else {
        let ice_schema = ir_schema_to_iceberg(spec.schema, 0)?;
        let part_spec = build_identity_partition_spec(spec.schema, spec.partition_by, 0)?;
        let mut metadata = new_empty_metadata(
            spec.format_version,
            spec.table_uri,
            spec.now_ms,
            ice_schema,
            Some(part_spec),
            spec.schema.len() as i32,
        );
        metadata.set_write_options(spec.options);
        Ok(BuiltTableMetadata {
            next_ver: 1,
            metadata,
            prior_log: None,
        })
    }
}

/// The current field an overwrite keeps: the same name with a primitive type that reads as
/// the written type, however the table spells it (`timestamptz`, `decimal(10, 2)`). Staged
/// files embed these IDs before commit, so the committed schema must make the same choice.
fn overwrite_reusable_field<'a>(
    prior: &'a IcebergSchema,
    name: &str,
    data_type: &DataType,
) -> Option<&'a IcebergField> {
    prior.fields.iter().find(|field| {
        field.name == name
            && field.primitive_type().is_some()
            && iceberg_type_to_ir(&field.field_type).is_ok_and(|ty| ty == *data_type)
    })
}

fn evolve_overwrite_schema(
    updated: &mut IcebergTableMetadata,
    schema: &Schema,
    reuse_matching: bool,
) -> exn::Result<IcebergSchema, IoError> {
    let prev_ice_schema = updated.current_schema()?.clone();
    if reuse_matching {
        let (prev_ir_schema, _) = iceberg_schema_to_ir(&prev_ice_schema)?;
        if prev_ir_schema.same_layout(schema) {
            return Ok(prev_ice_schema);
        }
    }
    let next_schema_id = updated
        .schemas
        .iter()
        .map(|s| s.schema_id)
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg schema ID overflow"))?;
    let mut new_ice_schema = ir_schema_to_iceberg(schema, next_schema_id)?;
    for (field, ir_field) in new_ice_schema.fields.iter_mut().zip(&schema.fields) {
        let matched = reuse_matching
            .then(|| overwrite_reusable_field(&prev_ice_schema, &field.name, &ir_field.data_type))
            .flatten();
        if let Some(prior) = matched {
            field.id = prior.id;
            field.field_type = prior.field_type.clone();
        } else {
            updated.last_column_id = updated
                .last_column_id
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Iceberg field ID overflow"))?;
            field.id = updated.last_column_id;
        }
    }
    updated.schemas.push(new_ice_schema.clone());
    updated.current_schema_id = next_schema_id;
    Ok(new_ice_schema)
}

fn evolve_overwrite_partition_spec(
    updated: &mut IcebergTableMetadata,
    schema: &Schema,
    active_schema: &IcebergSchema,
    partition_by: &[String],
    reuse_matching: bool,
) -> exn::Result<PartitionSpec, IoError> {
    let next_spec_id = updated
        .partition_specs
        .iter()
        .map(|p| p.spec_id)
        .max()
        .unwrap_or(-1)
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg partition spec ID overflow"))?;
    let mut ps = build_identity_partition_spec(schema, partition_by, next_spec_id)?;
    let mut last_partition_id = updated
        .partition_specs
        .iter()
        .flat_map(|spec| &spec.fields)
        .map(|field| field.field_id)
        .max()
        .unwrap_or(999);
    for field in &mut ps.fields {
        let idx = schema
            .index_of(&field.name)
            .ok_or_else(|| IoError::internal("Unknown partition column"))?;
        field.source_id = active_schema.fields[idx].id;
        let matched_fid = reuse_matching
            .then(|| {
                updated
                    .partition_specs
                    .iter()
                    .flat_map(|spec| &spec.fields)
                    .find(|prior| {
                        prior.source_id == field.source_id && prior.transform == field.transform
                    })
                    .map(|prior| prior.field_id)
            })
            .flatten();
        if let Some(fid) = matched_fid {
            field.field_id = fid;
        } else {
            last_partition_id = last_partition_id
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Iceberg partition field ID overflow"))?;
            field.field_id = last_partition_id;
        }
    }
    if reuse_matching {
        if let Some(existing) = updated.partition_specs.iter().find(|spec| {
            spec.fields.len() == ps.fields.len()
                && spec.fields.iter().zip(&ps.fields).all(|(a, b)| {
                    a.source_id == b.source_id && a.transform == b.transform && a.name == b.name
                })
        }) {
            updated.default_spec_id = existing.spec_id;
            return Ok(existing.clone());
        }
    }
    updated.partition_specs.push(ps.clone());
    updated.default_spec_id = next_spec_id;
    Ok(ps)
}

fn read_prior_append_state(
    store: Option<&Arc<dyn ObjectStore>>,
    table_dir: &Path,
    prev_meta: &IcebergTableMetadata,
) -> exn::Result<(Vec<ManifestListEntry>, SnapshotTotals), IoError> {
    let Some(cur_snap) = prev_meta.resolve_snapshot(None)? else {
        return Ok((Vec::new(), SnapshotTotals::default()));
    };
    let ml_key = resolve_iceberg_location(
        table_dir,
        Some(&prev_meta.location),
        &cur_snap.manifest_list,
    );
    let mut mlist = read_manifest_list_at(store, &ml_key)?;
    // A v1 manifest list may omit row counts. An append must populate the
    // required counters before carrying that manifest into a new v2/v3 list.
    for manifest in &mut mlist {
        if manifest.added_rows_count.is_some() && manifest.existing_rows_count.is_some() {
            continue;
        }
        let key = resolve_iceberg_location(
            table_dir,
            Some(&prev_meta.location),
            &manifest.manifest_path,
        );
        let mut added = 0_i64;
        let mut existing = 0_i64;
        for entry in super::manifest::read_manifest_file_at(store, &key)? {
            let counter = match entry.status {
                0 => &mut existing,
                1 => &mut added,
                2 => continue,
                status => {
                    return Err(IoError::data_corruption(format!(
                        "Invalid manifest entry status {status}"
                    ))
                    .into())
                }
            };
            let rows = entry.data_file.record_count;
            if rows < 0 {
                return Err(IoError::data_corruption("Negative data file record count").into());
            }
            *counter = counter
                .checked_add(rows)
                .ok_or_else(|| IoError::overflow("Iceberg manifest row count overflow"))?;
        }
        manifest.added_rows_count = Some(added);
        manifest.existing_rows_count = Some(existing);
    }
    let records = if let Some(total) = cur_snap
        .summary
        .get("total-records")
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|&n| n >= 0)
    {
        total
    } else {
        mlist
            .iter()
            .filter(|m| m.content == 0)
            .try_fold(0_i64, |n, m| {
                n.checked_add(m.added_rows_count?)?
                    .checked_add(m.existing_rows_count?)
            })
            .ok_or_else(|| IoError::overflow("Iceberg snapshot row count overflow"))?
    };
    let parse_sum = |k: &str| {
        cur_snap
            .summary
            .get(k)
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0)
    };
    let totals = SnapshotTotals {
        files: parse_sum("total-data-files"),
        records,
        bytes: parse_sum("total-files-size"),
        delete_files: parse_sum("total-delete-files"),
        pos_deletes: parse_sum("total-position-deletes"),
        eq_deletes: parse_sum("total-equality-deletes"),
    };
    Ok((mlist, totals))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Unified commit state preparation takes explicit store/location and schema arguments"
)]
fn prepare_commit_state(
    existing: Option<(u64, String, IcebergTableMetadata)>,
    store: Option<&Arc<dyn ObjectStore>>,
    table_dir: &Path,
    table_uri: &str,
    force_file_uri_location: bool,
    schema: &Schema,
    partition_by: &[String],
    mode: IcebergCommitMode,
    options: &SinkOptions,
    now_ms: i64,
) -> exn::Result<PreparedCommitState, IoError> {
    let requested_format_version = options.effective_iceberg_format_version();
    let Some((prev_ver, prev_meta_uri, prev_meta)) = existing else {
        let ice_schema = ir_schema_to_iceberg(schema, 0)?;
        let part_spec = Some(build_identity_partition_spec(schema, partition_by, 0)?);
        let mut metadata = new_empty_metadata(
            requested_format_version,
            table_uri.to_owned(),
            now_ms,
            ice_schema.clone(),
            part_spec.clone(),
            schema.len() as i32,
        );
        metadata.set_write_options(options);
        return Ok(PreparedCommitState {
            metadata,
            effective_format_version: requested_format_version,
            next_version: 1,
            next_snapshot_id: 1,
            next_seq: 1,
            parent_snapshot_id: None,
            active_schema: ice_schema,
            active_part_spec: part_spec,
            prior_manifests: Vec::new(),
            prior_meta_log_entry: None,
            prior_totals: SnapshotTotals::default(),
        });
    };

    let prev_ice_schema = prev_meta.current_schema()?.clone();
    let (prev_ir_schema, _) = iceberg_schema_to_ir(&prev_ice_schema)?;
    let prev_part_spec = prev_meta.active_partition_spec()?;

    if mode == IcebergCommitMode::Append {
        validate_append_schema(&prev_ir_schema, schema)?;
        let fields = prev_part_spec
            .map(|spec| spec.fields.as_slice())
            .unwrap_or_default();
        if fields.len() != partition_by.len()
            || fields.iter().zip(partition_by).any(|(field, name)| {
                field.name != *name || !field.transform.eq_ignore_ascii_case("identity")
            })
        {
            return Err(exn::Exn::new(IoError::internal(
                "Iceberg APPEND partition columns do not match the current identity partition spec",
            )));
        }
    }

    let next_snap = prev_meta
        .snapshots
        .iter()
        .map(|s| s.snapshot_id)
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg snapshot ID overflow"))?;
    let next_seq = prev_meta
        .last_sequence_number
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg sequence number overflow"))?;
    let next_ver = prev_ver
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;
    let parent_snap = prev_meta.current_snapshot_id.filter(|&id| id >= 0);

    let (prior_manifests, prior_totals) = if mode == IcebergCommitMode::Append {
        read_prior_append_state(store, table_dir, &prev_meta)?
    } else {
        (Vec::new(), SnapshotTotals::default())
    };

    let prev_meta_ts = prev_meta.last_updated_ms;
    let mut updated = prev_meta;
    if force_file_uri_location && !updated.location.starts_with("file://") {
        updated.location = table_uri.to_owned();
    }
    let eff_ver = if mode == IcebergCommitMode::Append {
        updated.format_version.max(2) as u8
    } else {
        requested_format_version.max(updated.format_version.max(2) as u8)
    };
    updated.format_version = i32::from(eff_ver);

    let (active_schema, active_part_spec) = if mode == IcebergCommitMode::Overwrite {
        updated.set_write_options(options);
        let active_schema = evolve_overwrite_schema(&mut updated, schema, true)?;
        let active_part_spec = evolve_overwrite_partition_spec(
            &mut updated,
            schema,
            &active_schema,
            partition_by,
            true,
        )?;
        (active_schema, Some(active_part_spec))
    } else {
        (prev_ice_schema, updated.active_partition_spec()?.cloned())
    };

    Ok(PreparedCommitState {
        metadata: updated,
        effective_format_version: eff_ver,
        next_version: next_ver,
        next_snapshot_id: next_snap,
        next_seq,
        parent_snapshot_id: parent_snap,
        active_schema,
        active_part_spec,
        prior_manifests,
        prior_meta_log_entry: Some((prev_meta_ts, prev_meta_uri)),
        prior_totals,
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "Data file manifest entries carry distinct Iceberg stats fields"
)]
fn build_data_manifest_entry(
    snapshot_id: i64,
    sequence_number: i64,
    file_path: String,
    partition: HashMap<String, Option<ScalarValue>>,
    record_count: i64,
    file_size_in_bytes: i64,
    column_sizes: HashMap<i32, i64>,
    value_counts: HashMap<i32, i64>,
    null_value_counts: HashMap<i32, i64>,
    lower_bounds: HashMap<i32, Vec<u8>>,
    upper_bounds: HashMap<i32, Vec<u8>>,
    split_offsets: Vec<i64>,
) -> ManifestEntry {
    ManifestEntry {
        status: 1,
        snapshot_id: Some(snapshot_id),
        sequence_number: Some(sequence_number),
        file_sequence_number: Some(sequence_number),
        first_row_id: None,
        data_file: DataFileEntry {
            content: 0,
            file_path,
            file_format: "PARQUET".to_string(),
            partition,
            record_count,
            file_size_in_bytes,
            column_sizes,
            value_counts,
            null_value_counts,
            lower_bounds,
            upper_bounds,
            split_offsets,
            equality_ids: Vec::new(),
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        },
    }
}

fn build_commit_summary(
    mode: IcebergCommitMode,
    added_files: usize,
    added_rows: i64,
    added_bytes: i64,
    totals: SnapshotTotals,
) -> HashMap<String, String> {
    let mut summary = HashMap::new();
    summary.insert(
        "operation".to_string(),
        match mode {
            IcebergCommitMode::Append => "append".to_string(),
            IcebergCommitMode::Overwrite => "overwrite".to_string(),
        },
    );
    summary.insert("added-data-files".to_string(), added_files.to_string());
    summary.insert("added-records".to_string(), added_rows.to_string());
    summary.insert("added-files-size".to_string(), added_bytes.to_string());
    summary.insert("total-data-files".to_string(), totals.files.to_string());
    summary.insert("total-records".to_string(), totals.records.to_string());
    summary.insert("total-files-size".to_string(), totals.bytes.to_string());
    summary.insert(
        "total-delete-files".to_string(),
        totals.delete_files.to_string(),
    );
    summary.insert(
        "total-position-deletes".to_string(),
        totals.pos_deletes.to_string(),
    );
    summary.insert(
        "total-equality-deletes".to_string(),
        totals.eq_deletes.to_string(),
    );
    summary
}

#[expect(
    clippy::too_many_arguments,
    reason = "Snapshot mutation records all Iceberg v2/v3 metadata fields"
)]
fn apply_snapshot_to_metadata(
    metadata: &mut IcebergTableMetadata,
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
    timestamp_ms: i64,
    manifest_list: String,
    schema_id: i32,
    summary: HashMap<String, String>,
    first_row_id: Option<i64>,
    added_rows: Option<i64>,
    next_row_id: Option<i64>,
) {
    metadata.last_sequence_number = sequence_number;
    metadata.last_updated_ms = timestamp_ms;
    metadata.current_snapshot_id = Some(snapshot_id);
    if let Some(next_id) = next_row_id {
        metadata.next_row_id = Some(next_id);
    }
    metadata.snapshots.push(IcebergSnapshot {
        snapshot_id,
        parent_snapshot_id,
        sequence_number,
        timestamp_ms,
        manifest_list,
        schema_id: Some(schema_id),
        summary,
        first_row_id,
        added_rows,
    });
}

fn build_snapshot_artifacts(
    mut state: PreparedCommitState,
    mode: IcebergCommitMode,
    now_ms: i64,
    commit_id: &str,
    staged: Vec<PreparedStagedEntry<'_>>,
    committed_files: Vec<PathBuf>,
    mut write_metadata_blob: impl FnMut(&str, Vec<u8>) -> exn::Result<i64, IoError>,
) -> exn::Result<(IcebergTableMetadata, IcebergCommitResult), IoError> {
    let is_v3 = state.effective_format_version >= 3;
    let snapshot_first_row_id = is_v3.then_some(state.metadata.next_row_id.unwrap_or(0));
    let mut cursor_row_id = state.metadata.next_row_id.unwrap_or(0);
    let mut manifest_entries = Vec::with_capacity(staged.len());
    let mut total_added_rows = 0i64;
    let mut total_added_bytes = 0i64;

    for item in staged {
        let stats = item.footer_stats;
        cursor_row_id = cursor_row_id
            .checked_add(stats.record_count)
            .ok_or_else(|| IoError::overflow("Iceberg row ID overflow"))?;
        total_added_rows = total_added_rows
            .checked_add(stats.record_count)
            .ok_or_else(|| IoError::overflow("Iceberg added row count overflow"))?;
        total_added_bytes = total_added_bytes
            .checked_add(item.file_len)
            .ok_or_else(|| IoError::overflow("Iceberg added byte count overflow"))?;

        manifest_entries.push(build_data_manifest_entry(
            state.next_snapshot_id,
            state.next_seq,
            item.data_uri,
            item.partition_values.clone(),
            stats.record_count,
            item.file_len,
            stats.column_sizes,
            stats.value_counts,
            stats.null_value_counts,
            stats.lower_bounds,
            stats.upper_bounds,
            stats.split_offsets,
        ));
    }

    let mut manifest_list_entries = state.prior_manifests;
    if !manifest_entries.is_empty() {
        let manifest_rel = format!(
            "metadata/snap-{}-{commit_id}-manifest.avro",
            state.next_snapshot_id
        );
        let manifest_uri = child_uri(&state.metadata.location, &manifest_rel);
        let manifest_bytes = write_manifest_file_to_bytes(
            &state.active_schema,
            state.active_part_spec.as_ref(),
            &manifest_entries,
            state.effective_format_version,
        )?;
        let manifest_len = write_metadata_blob(&manifest_rel, manifest_bytes)?;
        let part_summaries =
            compute_partition_summaries(state.active_part_spec.as_ref(), &manifest_entries);

        manifest_list_entries.push(ManifestListEntry {
            manifest_path: manifest_uri,
            manifest_length: manifest_len,
            partition_spec_id: state
                .active_part_spec
                .as_ref()
                .map(|p| p.spec_id)
                .unwrap_or(0),
            content: 0,
            sequence_number: state.next_seq,
            min_sequence_number: state.next_seq,
            added_snapshot_id: state.next_snapshot_id,
            added_files_count: manifest_entries.len() as i32,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: Some(total_added_rows),
            existing_rows_count: Some(0),
            deleted_rows_count: 0,
            partitions: part_summaries,
            first_row_id: snapshot_first_row_id,
        });
    }

    let ml_rel = format!(
        "metadata/snap-{}-{commit_id}-manifest-list.avro",
        state.next_snapshot_id
    );
    let ml_uri = child_uri(&state.metadata.location, &ml_rel);
    let ml_bytes = write_manifest_list_to_bytes(
        &manifest_list_entries,
        state.effective_format_version,
        state.next_snapshot_id,
        state.parent_snapshot_id,
        state.next_seq,
    )?;
    write_metadata_blob(&ml_rel, ml_bytes)?;

    let totals = SnapshotTotals {
        files: state.prior_totals.files + manifest_entries.len() as i64,
        records: state.prior_totals.records + total_added_rows,
        bytes: state.prior_totals.bytes + total_added_bytes,
        ..state.prior_totals
    };
    let summary = build_commit_summary(
        mode,
        manifest_entries.len(),
        total_added_rows,
        total_added_bytes,
        totals,
    );
    let new_next_row_id = is_v3.then_some(cursor_row_id);
    apply_snapshot_to_metadata(
        &mut state.metadata,
        state.next_snapshot_id,
        state.parent_snapshot_id,
        state.next_seq,
        now_ms,
        ml_uri,
        state.active_schema.schema_id,
        summary,
        snapshot_first_row_id,
        is_v3.then_some(total_added_rows),
        new_next_row_id,
    );

    let result = IcebergCommitResult {
        format_version: state.effective_format_version,
        snapshot_id: state.next_snapshot_id,
        sequence_number: state.next_seq,
        metadata_version: state.next_version,
        first_row_id: snapshot_first_row_id,
        next_row_id: new_next_row_id,
        committed_files,
    };
    Ok((state.metadata, result))
}

fn build_configured_partition_spec(
    schema: &Schema,
    partition: Option<&PartitionConfig>,
) -> exn::Result<PartitionSpec, IoError> {
    let fields = match partition {
        Some(pc) => {
            let src_idx = schema.index_of(&pc.source_col).ok_or_else(|| {
                IoError::internal(format!(
                    "Unknown Iceberg partition source column '{}'",
                    pc.source_col
                ))
            })?;
            let transform = match pc.transform {
                PartitionTransform::Identity => "identity",
                PartitionTransform::Year => "year",
            };
            vec![PartitionField {
                source_id: (src_idx + 1) as i32,
                field_id: 1000,
                name: pc.partition_field_name.clone(),
                transform: transform.to_string(),
            }]
        }
        None => Vec::new(),
    };
    Ok(PartitionSpec { spec_id: 0, fields })
}

fn group_rows_by_partition(
    schema: &Schema,
    batch: &RowVector,
    partition: Option<&PartitionConfig>,
) -> exn::Result<BTreeMap<Option<ScalarValue>, Vec<u32>>, IoError> {
    let mut groups: BTreeMap<Option<ScalarValue>, Vec<u32>> = BTreeMap::new();
    let Some(pc) = partition else {
        groups.insert(None, (0..batch.num_rows as u32).collect());
        return Ok(groups);
    };
    let src_idx = schema.index_of(&pc.source_col).ok_or_else(|| {
        IoError::table_not_found(format!("Partition column '{}' not found", pc.source_col))
    })?;
    let col = batch.column(src_idx);
    for r in 0..batch.num_rows {
        let sv = col.get_scalar(r);
        let key = if sv.is_null() {
            None
        } else {
            match pc.transform {
                PartitionTransform::Identity => Some(sv),
                PartitionTransform::Year => match sv {
                    ScalarValue::Date32(d) => Some(ScalarValue::Int32(civil_from_days(d).0 - 1970)),
                    ScalarValue::TimestampMicros(us) => {
                        let d = us.div_euclid(86_400_000_000) as i32;
                        Some(ScalarValue::Int32(civil_from_days(d).0 - 1970))
                    }
                    other => {
                        return Err(exn::Exn::new(IoError::internal(format!(
                            "Year transform requires date/ts, got {other}"
                        ))));
                    }
                },
            }
        };
        groups.entry(key).or_default().push(r as u32);
    }
    Ok(groups)
}

fn normalize_positional_deletes(
    positional_deletes: &[(usize, Vec<u64>)],
    manifest_entries: &[ManifestEntry],
) -> exn::Result<BTreeMap<usize, Vec<u64>>, IoError> {
    let mut deletes_by_index = BTreeMap::<usize, Vec<u64>>::new();
    for (idx, positions) in positional_deletes {
        let file = manifest_entries.get(*idx).ok_or_else(|| {
            IoError::internal("Positional delete references an unknown data file")
        })?;
        if positions
            .iter()
            .any(|&pos| pos >= file.data_file.record_count as u64)
        {
            return Err(exn::Exn::new(IoError::internal(
                "Positional delete lies outside its data file",
            )));
        }
        deletes_by_index
            .entry(*idx)
            .or_default()
            .extend_from_slice(positions);
    }
    for positions in deletes_by_index.values_mut() {
        positions.sort_unstable();
        positions.dedup();
    }
    deletes_by_index.retain(|_, positions| !positions.is_empty());
    Ok(deletes_by_index)
}

fn write_table_deletes(
    table_dir: &Path,
    table_uri: &str,
    snapshot_id: i64,
    is_v3: bool,
    manifest_entries: &[ManifestEntry],
    deletes_by_index: BTreeMap<usize, Vec<u64>>,
    artifacts: &mut CommitArtifacts,
) -> exn::Result<(Vec<ManifestEntry>, i64), IoError> {
    let mut delete_entries = Vec::new();
    let mut total_pos_deletes = 0i64;
    if deletes_by_index.is_empty() {
        return Ok((delete_entries, total_pos_deletes));
    }

    if is_v3 {
        let by_file: Vec<_> = deletes_by_index
            .iter()
            .map(|(&idx, positions)| {
                (
                    manifest_entries[idx].data_file.file_path.clone(),
                    positions.clone(),
                )
            })
            .collect();
        let rel_path = "data/deletes.puffin";
        let abs = table_dir.join(rel_path);
        let puffin_uri = child_uri(table_uri, rel_path);
        artifacts.paths.push(abs.clone());
        let dv_refs = write_puffin_deletion_vectors(&abs, snapshot_id, 1, &by_file)?;
        let bytes = local_file_len(&abs)?;
        for (idx, dv) in deletes_by_index.keys().zip(dv_refs) {
            total_pos_deletes += dv.cardinality as i64;
            delete_entries.push(delete_entry(DeleteEntryParams {
                snapshot_id,
                sequence_number: 1,
                data: &manifest_entries[*idx].data_file,
                path: &puffin_uri,
                format: "PUFFIN",
                bytes,
                count: dv.cardinality as i64,
                blob: Some((dv.content_offset, dv.content_size_in_bytes)),
            }));
        }
        return Ok((delete_entries, total_pos_deletes));
    }

    let del_schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
    ]));
    let del_field_ids = [POS_DELETE_FILE_PATH_FIELD_ID, POS_DELETE_POS_FIELD_ID];
    for (idx, positions) in deletes_by_index {
        let data = &manifest_entries[idx].data_file;
        let paths = vec![ScalarValue::Utf8(data.file_path.clone()); positions.len()];
        let pos: Vec<_> = positions
            .into_iter()
            .map(|pos| ScalarValue::Int64(pos as i64))
            .collect();
        let c0 = Arc::new(
            goose_vector::Vector::from_scalars(&DataType::Utf8, &paths)
                .map_err(IoError::from_vector)?,
        );
        let c1 = Arc::new(
            goose_vector::Vector::from_scalars(&DataType::Int64, &pos)
                .map_err(IoError::from_vector)?,
        );
        let batch =
            RowVector::new(Arc::clone(&del_schema), vec![c0, c1]).map_err(IoError::from_vector)?;
        let rel_path = format!("data/deletes-{idx:05}.parquet");
        let abs = table_dir.join(&rel_path);
        let del_uri = child_uri(table_uri, &rel_path);
        artifacts.paths.push(abs.clone());
        write_parquet_file_with_field_ids(&abs, &del_schema, &del_field_ids, &[batch], 65_536)?;
        let bytes = local_file_len(&abs)?;
        total_pos_deletes += pos.len() as i64;
        delete_entries.push(delete_entry(DeleteEntryParams {
            snapshot_id,
            sequence_number: 1,
            data,
            path: &del_uri,
            format: "PARQUET",
            bytes,
            count: pos.len() as i64,
            blob: None,
        }));
    }
    Ok((delete_entries, total_pos_deletes))
}

pub(crate) fn compute_partition_summaries(
    part_spec: Option<&PartitionSpec>,
    entries: &[ManifestEntry],
) -> Option<Vec<PartitionFieldSummary>> {
    let ps = part_spec?;
    if ps.fields.is_empty() {
        return Some(Vec::new());
    }
    let mut summaries = Vec::with_capacity(ps.fields.len());
    for pf in &ps.fields {
        let mut contains_null = false;
        let mut contains_nan = false;
        let mut min_v: Option<ScalarValue> = None;
        let mut max_v: Option<ScalarValue> = None;
        for entry in entries {
            match entry.data_file.partition.get(&pf.name) {
                // NaN is unordered, so it is reported through `contains_nan` only.
                Some(Some(sv)) if is_nan_scalar(sv) => contains_nan = true,
                Some(Some(sv)) if !sv.is_null() => {
                    min_v = Some(match min_v {
                        Some(prev) if prev <= *sv => prev,
                        _ => sv.clone(),
                    });
                    max_v = Some(match max_v {
                        Some(prev) if prev >= *sv => prev,
                        _ => sv.clone(),
                    });
                }
                _ => {
                    contains_null = true;
                }
            }
        }
        summaries.push(PartitionFieldSummary {
            contains_null,
            contains_nan: Some(contains_nan),
            lower_bound: min_v.as_ref().and_then(encode_iceberg_bound),
            upper_bound: max_v.as_ref().and_then(encode_iceberg_bound),
        });
    }
    Some(summaries)
}

fn is_nan_scalar(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Float32(v) => v.is_nan(),
        ScalarValue::Float64(v) => v.is_nan(),
        _ => false,
    }
}

fn delete_entry(params: DeleteEntryParams<'_>) -> ManifestEntry {
    ManifestEntry {
        status: 1,
        snapshot_id: Some(params.snapshot_id),
        sequence_number: Some(params.sequence_number),
        file_sequence_number: Some(params.sequence_number),
        first_row_id: None,
        data_file: DataFileEntry {
            content: 1,
            file_path: params.path.to_owned(),
            file_format: params.format.to_owned(),
            partition: params.data.partition.clone(),
            record_count: params.count,
            file_size_in_bytes: params.bytes,
            column_sizes: HashMap::new(),
            value_counts: HashMap::new(),
            null_value_counts: HashMap::new(),
            lower_bounds: HashMap::new(),
            upper_bounds: HashMap::new(),
            split_offsets: Vec::new(),
            equality_ids: Vec::new(),
            referenced_data_file: Some(params.data.file_path.clone()),
            content_offset: params.blob.map(|b| b.0),
            content_size_in_bytes: params.blob.map(|b| b.1),
        },
    }
}

#[derive(Default)]
pub(crate) struct CommitArtifacts {
    pub(crate) paths: Vec<PathBuf>,
}

impl CommitArtifacts {
    /// Flushes every artifact and its directory entry to stable storage, so metadata
    /// published afterwards never references a file a crash could lose.
    ///
    /// Artifacts under `table_dir` may sit in directories created by this commit
    /// (`data/snap-*/k=v/`), so every directory between an artifact and `table_dir`
    /// is synced as well: each sync persists the entry of the level below it.
    pub(super) fn sync(&self, table_dir: &Path) -> exn::Result<(), IoError> {
        let mut dirs = HashSet::new();
        for path in &self.paths {
            crate::local_io::sync_file(path).map_err(|e| crate::local_access_error(path, e))?;
            let mut entry = path.as_path();
            while let Some(dir) = entry.parent().filter(|p| !p.as_os_str().is_empty()) {
                if !dirs.insert(dir) {
                    break;
                }
                crate::local_io::sync_parent_dir(entry)
                    .map_err(|e| crate::local_access_error(dir, e))?;
                if dir == table_dir || !dir.starts_with(table_dir) {
                    break;
                }
                entry = dir;
            }
        }
        Ok(())
    }
}

impl Drop for CommitArtifacts {
    fn drop(&mut self) {
        for path in self.paths.iter().rev() {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn new_table_uuid() -> String {
    use std::hash::BuildHasher;
    use std::hash::RandomState;
    let random = RandomState::new();
    let high = (random.hash_one(0u8) & !0xf000) | 0x4000;
    let low = (random.hash_one(1u8) & 0x3fff_ffff_ffff_ffff) | 0x8000_0000_0000_0000;
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        high >> 32,
        (high >> 16) & 0xffff,
        high & 0xffff,
        low >> 48,
        low & 0xffff_ffff_ffff
    )
}

fn validate_format_version(v: u8) -> exn::Result<(), IoError> {
    if v == 2 || v == 3 {
        Ok(())
    } else {
        Err(exn::Exn::new(IoError::invalid_sql(format!(
            "Unsupported Iceberg format_version {v} (supported: 2, 3)"
        ))))
    }
}

fn ir_schema_to_iceberg(schema: &Schema, schema_id: i32) -> exn::Result<IcebergSchema, IoError> {
    let ice_fields: Vec<IcebergField> = schema
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            Ok(IcebergField {
                id: (i + 1) as i32,
                name: f.name.clone(),
                required: !f.nullable,
                field_type: serde_json::Value::String(
                    ir_type_to_iceberg(&f.data_type)?.to_string(),
                ),
                initial_default: None,
                write_default: None,
            })
        })
        .collect::<exn::Result<_, IoError>>()?;
    Ok(IcebergSchema {
        schema_type: "struct".to_string(),
        schema_id,
        fields: ice_fields,
    })
}

fn build_identity_partition_spec(
    schema: &Schema,
    partition_by: &[String],
    spec_id: i32,
) -> exn::Result<PartitionSpec, IoError> {
    let mut fields = Vec::with_capacity(partition_by.len());
    for (idx, col_name) in partition_by.iter().enumerate() {
        let src_idx = schema.index_of(col_name).ok_or_else(|| {
            IoError::data_corruption(format!(
                "Iceberg partition column '{col_name}' not found in schema"
            ))
        })?;
        fields.push(PartitionField {
            source_id: (src_idx + 1) as i32,
            field_id: 1000 + idx as i32,
            name: col_name.clone(),
            transform: "identity".to_string(),
        });
    }
    Ok(PartitionSpec { spec_id, fields })
}

fn validate_append_schema(existing: &Schema, incoming: &Schema) -> exn::Result<(), IoError> {
    if existing.len() != incoming.len() {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Iceberg APPEND schema mismatch: table has {} columns, incoming has {}",
            existing.len(),
            incoming.len()
        ))));
    }
    for (ef, inf) in existing.fields.iter().zip(incoming.fields.iter()) {
        if ef.name != inf.name || ef.data_type != inf.data_type || (!ef.nullable && inf.nullable) {
            return Err(exn::Exn::new(IoError::internal(format!(
                "Iceberg APPEND field {:?} does not match table field {:?}",
                inf, ef
            ))));
        }
    }
    Ok(())
}

pub(crate) fn load_existing_metadata_version(
    table_dir: &Path,
) -> exn::Result<Option<(u64, PathBuf, IcebergTableMetadata)>, IoError> {
    let meta_dir = table_dir.join("metadata");
    let Some((ver, path)) = discover_local_metadata(&meta_dir)? else {
        return Ok(None);
    };
    let meta = IcebergTableMetadata::load_from_file(&path)?;
    Ok(Some((ver, path, meta)))
}

pub(crate) fn serialize_iceberg_metadata_json(
    metadata: &IcebergTableMetadata,
    prior_meta_log: Option<(i64, String)>,
) -> exn::Result<Vec<u8>, IoError> {
    let mut json = serde_json::to_value(metadata)
        .map_err(|e| IoError::data_corruption(format!("Cannot serialize Iceberg metadata: {e}")))?;
    let fields = json
        .as_object_mut()
        .expect("Iceberg metadata serializes as an object");
    fields
        .entry("sort-orders")
        .or_insert_with(|| serde_json::json!([{"order-id": 0, "fields": []}]));
    fields
        .entry("default-sort-order-id")
        .or_insert_with(|| serde_json::json!(0));
    fields
        .entry("statistics")
        .or_insert_with(|| serde_json::json!([]));
    fields
        .entry("partition-statistics")
        .or_insert_with(|| serde_json::json!([]));
    let latest_partition_id = metadata
        .partition_specs
        .iter()
        .flat_map(|spec| &spec.fields)
        .map(|field| field.field_id)
        .max()
        .unwrap_or(999);
    let last_partition_id = fields
        .get("last-partition-id")
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(999)
        .max(i64::from(latest_partition_id));
    fields.insert(
        "last-partition-id".into(),
        serde_json::json!(last_partition_id),
    );

    if let Some(id) = metadata.current_snapshot_id {
        let refs_obj = fields
            .entry("refs")
            .or_insert_with(|| serde_json::json!({}));
        if let Some(refs_map) = refs_obj.as_object_mut() {
            let main_entry = refs_map
                .entry("main")
                .or_insert_with(|| serde_json::json!({"snapshot-id": id, "type": "branch"}));
            if let Some(main_map) = main_entry.as_object_mut() {
                main_map.insert("snapshot-id".into(), serde_json::json!(id));
                main_map
                    .entry("type")
                    .or_insert_with(|| serde_json::json!("branch"));
            }
        }
        let snap_log = fields
            .entry("snapshot-log")
            .or_insert_with(|| serde_json::json!([]));
        if let Some(arr) = snap_log.as_array_mut() {
            let already_tail = arr
                .last()
                .and_then(|v| v.get("snapshot-id"))
                .and_then(serde_json::Value::as_i64)
                == Some(id);
            if !already_tail {
                arr.push(serde_json::json!({
                    "timestamp-ms": metadata.last_updated_ms,
                    "snapshot-id": id,
                }));
            }
        }
    } else {
        fields
            .entry("refs")
            .or_insert_with(|| serde_json::json!({}));
        fields
            .entry("snapshot-log")
            .or_insert_with(|| serde_json::json!([]));
    }

    let meta_log = fields
        .entry("metadata-log")
        .or_insert_with(|| serde_json::json!([]));
    if let (Some((prev_ts, prev_uri)), Some(arr)) = (prior_meta_log, meta_log.as_array_mut()) {
        arr.push(serde_json::json!({
            "timestamp-ms": prev_ts,
            "metadata-file": prev_uri,
        }));
    }

    serde_json::to_vec_pretty(&json).map_err(|e| {
        exn::Exn::new(IoError::data_corruption(format!(
            "Failed to serialize metadata: {e}"
        )))
    })
}

pub(crate) fn write_metadata_and_hint(
    meta_dir: &Path,
    version: u64,
    metadata: &IcebergTableMetadata,
    prior_meta_log: Option<(i64, String)>,
) -> exn::Result<(), IoError> {
    let meta_json = serialize_iceberg_metadata_json(metadata, prior_meta_log)?;
    let meta_path = meta_dir.join(format!("v{version}.metadata.json"));
    let run = new_run_id();
    let meta_tmp = meta_dir.join(format!(".metadata-{run}.tmp"));
    let hint_path = meta_dir.join("version-hint.text");
    let hint_tmp = meta_dir.join(format!(".version-hint-{run}.tmp"));
    let mut pending = CommitArtifacts {
        paths: vec![meta_tmp.clone(), hint_tmp.clone()],
    };
    crate::local_io::AdmittedFile::write_file(&meta_tmp, meta_json)
        .map_err(|e| IoError::internal(format!("Failed to write {}: {e}", meta_tmp.display())))?;
    crate::local_io::AdmittedFile::write_file(&hint_tmp, version.to_string())
        .map_err(|e| IoError::internal(format!("Failed to write {}: {e}", hint_tmp.display())))?;
    // Make the staged entries durable before the link and rename publish them.
    crate::local_io::sync_parent_dir(&meta_tmp)
        .map_err(|e| crate::local_access_error(&meta_tmp, e))?;
    let device = crate::local_io::Device::for_parent(&meta_path)
        .map_err(|e| crate::local_access_error(&meta_path, e))?;
    let _publish = device.acquire(0)?;
    std::fs::hard_link(&meta_tmp, &meta_path).map_err(|e| {
        IoError::internal(format!("Failed to publish {}: {e}", meta_path.display()))
    })?;
    pending.paths.push(meta_path);
    std::fs::rename(&hint_tmp, &hint_path).map_err(|e| {
        IoError::internal(format!("Failed to publish {}: {e}", hint_path.display()))
    })?;
    pending.paths.pop();
    // Persist the new metadata entry and hint. The commit is already visible here, so a failed
    // directory sync is not reported: callers would otherwise delete the files it references.
    // Every referenced file is durable, so a crash can at worst roll back to the prior version.
    let _ = crate::local_io::sync_parent_dir(&hint_path);
    Ok(())
}

pub(crate) fn move_file(src: &Path, dst: &Path) -> exn::Result<(), IoError> {
    let device =
        crate::local_io::Device::for_parent(dst).map_err(|e| crate::local_access_error(dst, e))?;
    let _publish = device.acquire(0)?;
    std::fs::rename(src, dst).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to move {} to {}: {e}",
            src.display(),
            dst.display()
        )))
    })
}

pub(crate) fn current_timestamp_ms() -> i64 {
    goose_ir::GlobalContext::current()
        .now_system_time()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(1_700_000_000_000)
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ParquetFooterStats {
    pub(crate) column_sizes: HashMap<i32, i64>,
    pub(crate) value_counts: HashMap<i32, i64>,
    pub(crate) null_value_counts: HashMap<i32, i64>,
    pub(crate) lower_bounds: HashMap<i32, Vec<u8>>,
    pub(crate) upper_bounds: HashMap<i32, Vec<u8>>,
    pub(crate) split_offsets: Vec<i64>,
    pub(crate) record_count: i64,
}

pub(crate) fn validate_precomputed_footer_stats(
    stats: &ParquetFooterStats,
    ice_schema: &IcebergSchema,
) -> exn::Result<(), IoError> {
    let valid_ids: HashSet<i32> = ice_schema.fields.iter().map(|f| f.id).collect();
    for &id in stats
        .column_sizes
        .keys()
        .chain(stats.value_counts.keys())
        .chain(stats.null_value_counts.keys())
        .chain(stats.lower_bounds.keys())
        .chain(stats.upper_bounds.keys())
    {
        if !valid_ids.contains(&id) {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Precomputed Iceberg footer stats reference unknown field ID {id}"
            ))));
        }
    }
    Ok(())
}

pub(crate) fn iceberg_schema_for_write(
    schema: &Schema,
    field_ids: &[i32],
) -> exn::Result<IcebergSchema, IoError> {
    let mut ice = ir_schema_to_iceberg(schema, 0)?;
    if ice.fields.len() != field_ids.len() {
        return Err(exn::Exn::new(IoError::internal(
            "Iceberg write field ID count does not match schema",
        )));
    }
    for (field, &id) in ice.fields.iter_mut().zip(field_ids.iter()) {
        field.id = id;
    }
    Ok(ice)
}

pub(crate) fn compute_parquet_footer_stats(
    parquet_path: &Path,
    schema: &Schema,
    ice_schema: &IcebergSchema,
) -> exn::Result<ParquetFooterStats, IoError> {
    let pread = PreadFile::open(parquet_path)?;
    let reader = SerializedFileReader::new(pread).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to read Parquet footer for Iceberg stats {}: {e}",
            parquet_path.display()
        ))
    })?;
    compute_parquet_footer_stats_from_metadata(reader.metadata(), schema, ice_schema)
}

pub(crate) fn compute_parquet_footer_stats_from_bytes(
    bytes: &[u8],
    schema: &Schema,
    ice_schema: &IcebergSchema,
) -> exn::Result<ParquetFooterStats, IoError> {
    let reader = SerializedFileReader::new(bytes::Bytes::copy_from_slice(bytes)).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to read in-memory Parquet footer for Iceberg stats: {e}"
        ))
    })?;
    compute_parquet_footer_stats_from_metadata(reader.metadata(), schema, ice_schema)
}

fn compute_parquet_footer_stats_from_metadata(
    meta: &parquet::file::metadata::ParquetMetaData,
    schema: &Schema,
    ice_schema: &IcebergSchema,
) -> exn::Result<ParquetFooterStats, IoError> {
    let pq_cols = meta.file_metadata().schema_descr().columns();
    let has_ids = pq_cols
        .iter()
        .any(|c| c.self_type().get_basic_info().has_id());
    let mut user_indices = vec![None; ice_schema.fields.len()];
    let mut seen_ids = HashSet::new();
    for (pos, col) in pq_cols.iter().enumerate() {
        let info = col.self_type().get_basic_info();
        let index = if has_ids {
            if !info.has_id() || !seen_ids.insert(info.id()) {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Missing or duplicate Parquet field ID in staged Iceberg file",
                )));
            }
            if matches!(info.id(), ROW_ID | LAST_UPDATED_SEQUENCE) {
                if map_parquet_type(col)? != DataType::Int64 {
                    return Err(exn::Exn::new(IoError::internal(
                        "Iceberg row lineage columns must have type long",
                    )));
                }
                continue;
            }
            ice_schema.fields.iter().position(|f| f.id == info.id())
        } else {
            ice_schema
                .fields
                .get(pos)
                .filter(|f| f.name == col.name())
                .map(|_| pos)
        }
        .ok_or_else(|| {
            IoError::internal(format!("Unexpected staged Iceberg column '{}'", col.name()))
        })?;
        let actual_dt = map_parquet_type(col)?;
        let expected_dt = &schema.fields[index].data_type;
        let compatible = actual_dt == *expected_dt
            || (actual_dt == DataType::Utf8 && *expected_dt == DataType::Variant);
        if !compatible {
            return Err(exn::Exn::new(IoError::internal(format!(
                "Incorrect staged Iceberg type for '{}'",
                col.name()
            ))));
        }
        user_indices[index] = Some(pos);
    }
    let indices: Vec<usize> = user_indices
        .into_iter()
        .collect::<Option<_>>()
        .ok_or_else(|| {
            IoError::data_corruption("Staged Parquet file is missing Iceberg columns")
        })?;

    let mut mins: Vec<Option<ScalarValue>> = vec![None; schema.len()];
    let mut maxs: Vec<Option<ScalarValue>> = vec![None; schema.len()];
    let mut nulls: Vec<i64> = vec![0; schema.len()];
    // A file-level bound or null count is only valid when every RowGroup reports it.
    // Merging the RowGroups that do would narrow the bounds and prune matching rows.
    let mut min_incomplete = vec![false; schema.len()];
    let mut max_incomplete = vec![false; schema.len()];
    let mut nulls_incomplete = vec![false; schema.len()];
    let mut col_sizes: Vec<i64> = vec![0; schema.len()];
    let mut val_counts: Vec<i64> = vec![0; schema.len()];
    let mut split_offsets = Vec::with_capacity(meta.num_row_groups());
    let mut total_rows = 0i64;

    for rg_idx in 0..meta.num_row_groups() {
        let rg = meta.row_group(rg_idx);
        total_rows += rg.num_rows();
        if let Some(first_col) = rg.columns().first() {
            let off = first_col.byte_range().0 as i64;
            if off > 0 {
                split_offsets.push(off);
            }
        }
        for (col_idx, &file_idx) in indices.iter().enumerate() {
            let col_meta = rg.column(file_idx);
            col_sizes[col_idx] += col_meta.compressed_size();
            val_counts[col_idx] += col_meta.num_values();
            let (min, max, null_count) = extract_rg_col_stats_with_order(
                rg,
                file_idx,
                &schema.fields[col_idx].data_type,
                Some(meta.file_metadata().column_order(file_idx)),
            )
            .map_or((None, None, None), |cs| (cs.min, cs.max, cs.null_count));
            let null_count = null_count.and_then(|nc| i64::try_from(nc).ok());
            match null_count {
                Some(nc) => nulls[col_idx] = nulls[col_idx].saturating_add(nc),
                None => nulls_incomplete[col_idx] = true,
            }
            // A RowGroup known to hold only nulls has no bound to report.
            let all_null = null_count.is_some_and(|nc| nc >= col_meta.num_values());
            match min.filter(|v| !is_nan_scalar(v)) {
                Some(mn) => {
                    mins[col_idx] = Some(match mins[col_idx].take() {
                        Some(prev) if prev <= mn => prev,
                        _ => mn,
                    });
                }
                None if !all_null => min_incomplete[col_idx] = true,
                None => {}
            }
            match max.filter(|v| !is_nan_scalar(v)) {
                Some(mx) => {
                    maxs[col_idx] = Some(match maxs[col_idx].take() {
                        Some(prev) if prev >= mx => prev,
                        _ => mx,
                    });
                }
                None if !all_null => max_incomplete[col_idx] = true,
                None => {}
            }
        }
    }

    let mut column_sizes = HashMap::new();
    let mut value_counts = HashMap::new();
    let mut lower = HashMap::new();
    let mut upper = HashMap::new();
    let mut null_map = HashMap::new();

    for (col_idx, ice_field) in ice_schema.fields.iter().enumerate() {
        let fid = ice_field.id;
        if col_idx < schema.len() {
            column_sizes.insert(fid, col_sizes[col_idx]);
            value_counts.insert(fid, val_counts[col_idx]);
            if !nulls_incomplete[col_idx] {
                null_map.insert(fid, nulls[col_idx]);
            }
            let min = mins[col_idx].as_ref().filter(|_| !min_incomplete[col_idx]);
            if let Some(mn) = min.and_then(encode_iceberg_bound) {
                lower.insert(fid, mn);
            }
            let max = maxs[col_idx].as_ref().filter(|_| !max_incomplete[col_idx]);
            if let Some(mx) = max.and_then(encode_iceberg_bound) {
                upper.insert(fid, mx);
            }
        }
    }

    Ok(ParquetFooterStats {
        column_sizes,
        value_counts,
        null_value_counts: null_map,
        lower_bounds: lower,
        upper_bounds: upper,
        split_offsets,
        record_count: total_rows,
    })
}

type ColumnBounds = (
    HashMap<i32, Vec<u8>>,
    HashMap<i32, Vec<u8>>,
    HashMap<i32, i64>,
);

fn compute_batch_bounds(schema: &Schema, batch: &RowVector) -> ColumnBounds {
    let mut lower = HashMap::new();
    let mut upper = HashMap::new();
    let mut nulls = HashMap::new();

    for col_idx in 0..schema.len() {
        let field_id = (col_idx + 1) as i32;
        let col = batch.column(col_idx);
        let mut min_v: Option<ScalarValue> = None;
        let mut max_v: Option<ScalarValue> = None;
        let mut null_cnt = 0i64;
        for r in 0..batch.num_rows {
            let sv = col.get_scalar(r);
            if sv.is_null() {
                null_cnt += 1;
            } else if !is_nan_scalar(&sv) {
                min_v = Some(match min_v {
                    Some(prev) if prev <= sv => prev,
                    _ => sv.clone(),
                });
                max_v = Some(match max_v {
                    Some(prev) if prev >= sv => prev,
                    _ => sv,
                });
            }
        }
        nulls.insert(field_id, null_cnt);
        if let Some(mn) = min_v.and_then(|v| encode_iceberg_bound(&v)) {
            lower.insert(field_id, mn);
        }
        if let Some(mx) = max_v.and_then(|v| encode_iceberg_bound(&v)) {
            upper.insert(field_id, mx);
        }
    }

    (lower, upper, nulls)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_artifacts_sync_walks_new_directories_up_to_the_table() {
        let root = std::env::temp_dir().join(crate::new_run_id());
        let table_dir = root.join("table");
        let nested = table_dir.join("data").join("snap-1-c").join("k=1");
        std::fs::create_dir_all(&nested).unwrap();
        let mut artifacts = CommitArtifacts::default();
        for path in [
            nested.join("part-0.parquet"),
            nested.join("part-1.parquet"),
            table_dir
                .join("data")
                .join("snap-1-c")
                .join("part-2.parquet"),
            table_dir.join("metadata-snap.avro"),
        ] {
            std::fs::write(&path, b"x").unwrap();
            artifacts.paths.push(path);
        }
        // An artifact outside the table directory syncs only its own parent.
        let outside = root.join("outside.tmp");
        std::fs::write(&outside, b"y").unwrap();
        artifacts.paths.push(outside);
        artifacts.sync(&table_dir).unwrap();
        // A missing artifact is reported instead of being treated as durable.
        artifacts.paths.push(nested.join("missing.parquet"));
        assert!(artifacts.sync(&table_dir).is_err());
        // Dropping uncommitted artifacts removes them.
        drop(artifacts);
        assert!(!nested.join("part-0.parquet").exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    fn data_entry(partition: &[(&str, Option<ScalarValue>)]) -> ManifestEntry {
        ManifestEntry {
            status: 1,
            snapshot_id: Some(1),
            sequence_number: None,
            file_sequence_number: None,
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: "file:///table/data/part.parquet".into(),
                file_format: "PARQUET".into(),
                partition: partition
                    .iter()
                    .map(|(name, value)| ((*name).to_owned(), value.clone()))
                    .collect(),
                record_count: 1,
                file_size_in_bytes: 1,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                split_offsets: Vec::new(),
                equality_ids: Vec::new(),
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        }
    }

    #[test]
    fn partition_summaries_report_nan_outside_bounds() {
        let spec = PartitionSpec {
            spec_id: 0,
            fields: ["reading", "station"]
                .iter()
                .zip(1..)
                .map(|(name, id)| PartitionField {
                    source_id: id,
                    field_id: 1000 + id,
                    name: (*name).to_owned(),
                    transform: "identity".into(),
                })
                .collect(),
        };
        let entries = [
            (Some(ScalarValue::Float64(1.5)), 3),
            (Some(ScalarValue::Float64(f64::NAN)), 7),
            (Some(ScalarValue::Float64(-2.0)), 5),
            (None, 4),
        ]
        .map(|(reading, station)| {
            data_entry(&[
                ("reading", reading),
                ("station", Some(ScalarValue::Int64(station))),
            ])
        });
        let summaries = compute_partition_summaries(Some(&spec), &entries).unwrap();
        let reading = &summaries[0];
        assert!(reading.contains_null);
        assert_eq!(reading.contains_nan, Some(true));
        assert_eq!(reading.lower_bound, Some((-2.0f64).to_le_bytes().to_vec()));
        assert_eq!(reading.upper_bound, Some(1.5f64.to_le_bytes().to_vec()));
        let station = &summaries[1];
        assert!(!station.contains_null);
        assert_eq!(station.contains_nan, Some(false));
        assert_eq!(station.lower_bound, Some(3i64.to_le_bytes().to_vec()));
        assert_eq!(station.upper_bound, Some(7i64.to_le_bytes().to_vec()));

        let only_nan = [data_entry(&[(
            "reading",
            Some(ScalarValue::Float32(f32::NAN)),
        )])];
        let spec = PartitionSpec {
            spec_id: 0,
            fields: spec.fields[..1].to_vec(),
        };
        let summary = &compute_partition_summaries(Some(&spec), &only_nan).unwrap()[0];
        assert_eq!(summary.contains_nan, Some(true));
        assert!(!summary.contains_null);
        assert_eq!(summary.lower_bound, None);
        assert_eq!(summary.upper_bound, None);
    }
}
