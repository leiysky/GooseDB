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

//! The next table state of a commit, derived from the current metadata and the write mode.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use goose_ir::Schema;
use goose_ir::SinkOptions;

use super::IcebergCommitMode;
use super::schema::build_identity_partition_spec;
use super::schema::evolve_overwrite_partition_spec;
use super::schema::evolve_overwrite_schema;
use super::schema::ir_schema_to_iceberg;
use super::schema::validate_append_schema;
use crate::error::IoError;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::object_store::ObjectStore;

/// Running totals that a snapshot summary reports for the whole table.
#[derive(Default, Clone, Copy)]
pub(super) struct SnapshotTotals {
    pub(super) files: i64,
    pub(super) records: i64,
    pub(super) bytes: i64,
    pub(super) delete_files: i64,
    pub(super) pos_deletes: i64,
    pub(super) eq_deletes: i64,
}

/// The metadata and identifiers a commit builds its snapshot on. An append carries the
/// current manifests and totals; an overwrite starts from an evolved schema and spec.
pub(super) struct PreparedCommitState {
    pub(super) metadata: IcebergTableMetadata,
    pub(super) effective_format_version: u8,
    pub(super) next_version: u64,
    pub(super) next_snapshot_id: i64,
    pub(super) next_seq: i64,
    pub(super) parent_snapshot_id: Option<i64>,
    pub(super) active_schema: IcebergSchema,
    pub(super) active_part_spec: Option<PartitionSpec>,
    pub(super) prior_manifests: Vec<ManifestListEntry>,
    pub(super) prior_meta_log_entry: Option<(i64, String)>,
    pub(super) prior_totals: SnapshotTotals,
}

pub(super) fn new_empty_metadata(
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
        for entry in crate::iceberg::manifest::read_manifest_file_at(store, &key)? {
            let counter = match entry.status {
                0 => &mut existing,
                1 => &mut added,
                2 => continue,
                status => {
                    return Err(IoError::data_corruption(format!(
                        "Invalid manifest entry status {status}"
                    ))
                    .into());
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
pub(super) fn prepare_commit_state(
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
        metadata.apply_requested_data_format(options)?;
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
    updated.apply_requested_data_format(options)?;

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
