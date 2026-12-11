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

//! Manifests, the manifest list and the snapshot entry that a commit adds.

use std::collections::HashMap;
use std::path::PathBuf;

use goose_ir::ScalarValue;

use super::prepare::PreparedCommitState;
use super::prepare::SnapshotTotals;
use super::stats::is_nan_scalar;
use super::stats::ParquetFooterStats;
use super::IcebergCommitMode;
use super::IcebergCommitResult;
use crate::child_uri;
use crate::error::IoError;
use crate::iceberg::manifest::encode_iceberg_bound;
use crate::iceberg::manifest::write_manifest_file_to_bytes;
use crate::iceberg::manifest::write_manifest_list_to_bytes;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::PartitionFieldSummary;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;

/// A data file stored at its final location, ready to enter the snapshot's manifest.
pub(super) struct PreparedStagedEntry<'a> {
    pub(super) data_uri: String,
    pub(super) file_len: i64,
    pub(super) partition_values: &'a HashMap<String, Option<ScalarValue>>,
    pub(super) footer_stats: ParquetFooterStats,
}

#[expect(
    clippy::too_many_arguments,
    reason = "Data file manifest entries carry distinct Iceberg stats fields"
)]
pub(super) fn build_data_manifest_entry(
    snapshot_id: i64,
    sequence_number: i64,
    file_path: String,
    file_format: IcebergDataFormat,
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
            file_format: file_format.manifest_name().to_owned(),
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

pub(super) fn build_commit_summary(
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
pub(super) fn apply_snapshot_to_metadata(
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

pub(super) fn build_snapshot_artifacts(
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

        let file_format = IcebergDataFormat::of_path(&item.data_uri);
        manifest_entries.push(build_data_manifest_entry(
            state.next_snapshot_id,
            state.next_seq,
            item.data_uri,
            file_format,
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
