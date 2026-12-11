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

//! Field ID resolution and the schema and partition spec evolution of overwrites.

use goose_ir::DataType;
use goose_ir::Schema;

use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::iceberg_type_to_ir;
use crate::iceberg::metadata::ir_type_to_iceberg;
use crate::iceberg::metadata::is_iceberg_table_dir;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionField;
use crate::iceberg::metadata::PartitionSpec;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::OpenDalObjectStore;
use crate::sink::SinkWriteMode;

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

/// The current metadata of the table a write targets, or `None` for a new table.
fn load_write_metadata(
    location: &str,
    credentials: &StorageCredentials,
    catalog: Option<&goose_ir::plan::IcebergCatalogWrite>,
) -> exn::Result<Option<IcebergTableMetadata>, IoError> {
    if let Some(target) = catalog {
        let Some((_, path)) = &target.base else {
            return Ok(None);
        };
        return crate::iceberg::directory_catalog::pinned_write_metadata(
            location,
            path,
            credentials,
        )
        .map(Some);
    }
    if !is_remote_uri(location) {
        let path = local_path_from_location(location)?;
        if !is_iceberg_table_dir(&path) {
            return Ok(None);
        }
        return IcebergTableMetadata::load_from_table_dir(&path).map(Some);
    }
    let store = OpenDalObjectStore::from_uri(location, credentials.clone())?;
    Ok(find_latest_metadata_location_in_store(&store, location)?.map(|(_, _, meta)| meta))
}

fn field_ids_for_write(
    meta: Option<&IcebergTableMetadata>,
    schema: &Schema,
    write_mode: SinkWriteMode,
) -> exn::Result<Vec<i32>, IoError> {
    match meta {
        Some(meta) => resolve_field_ids_from_metadata(meta, schema, write_mode),
        None => Ok((1..=schema.len() as i32).collect()),
    }
}

#[cfg(test)]
pub(super) fn resolve_iceberg_write_field_ids(
    table_dir: &std::path::Path,
    schema: &Schema,
    write_mode: SinkWriteMode,
) -> exn::Result<Vec<i32>, IoError> {
    let meta = if is_iceberg_table_dir(table_dir) {
        Some(IcebergTableMetadata::load_from_table_dir(table_dir)?)
    } else {
        None
    };
    field_ids_for_write(meta.as_ref(), schema, write_mode)
}

pub(crate) fn resolve_iceberg_write_field_ids_location(
    location: &str,
    schema: &Schema,
    write_mode: SinkWriteMode,
    credentials: &StorageCredentials,
    catalog: Option<&goose_ir::plan::IcebergCatalogWrite>,
) -> exn::Result<Vec<i32>, IoError> {
    let meta = load_write_metadata(location, credentials, catalog)?;
    field_ids_for_write(meta.as_ref(), schema, write_mode)
}

/// Resolves an existing Iceberg table's `write.format.default`, or `None` when the target
/// does not exist yet.
pub fn resolve_existing_iceberg_write_format(
    location: &str,
    credentials: &StorageCredentials,
    catalog: Option<&goose_ir::plan::IcebergCatalogWrite>,
) -> exn::Result<Option<IcebergDataFormat>, IoError> {
    load_write_metadata(location, credentials, catalog)?
        .map(|meta| meta.write_data_format())
        .transpose()
}

/// Field IDs and data file format of the files a write stages for `location`. An explicit
/// `requested` format wins; otherwise the table's `write.format.default` applies, and a new
/// table writes Parquet.
pub(crate) fn resolve_iceberg_write_layout_location(
    location: &str,
    schema: &Schema,
    write_mode: SinkWriteMode,
    credentials: &StorageCredentials,
    catalog: Option<&goose_ir::plan::IcebergCatalogWrite>,
    requested: Option<IcebergDataFormat>,
) -> exn::Result<(Vec<i32>, IcebergDataFormat), IoError> {
    let meta = load_write_metadata(location, credentials, catalog)?;
    let ids = field_ids_for_write(meta.as_ref(), schema, write_mode)?;
    let format = match (requested, &meta) {
        (Some(format), _) => format,
        (None, Some(meta)) => meta.write_data_format()?,
        (None, None) => IcebergDataFormat::Parquet,
    };
    Ok((ids, format))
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

pub(super) fn evolve_overwrite_schema(
    updated: &mut IcebergTableMetadata,
    schema: &Schema,
    reuse_matching: bool,
) -> exn::Result<IcebergSchema, IoError> {
    let prev_ice_schema = updated.current_schema()?.clone();
    if reuse_matching {
        // A nested column reads as Variant, but `overwrite_reusable_field` keeps only
        // primitive fields. Reuse the whole schema only when every field would be kept,
        // so the committed IDs match those embedded in staged files.
        let (prev_ir_schema, _) = iceberg_schema_to_ir(&prev_ice_schema)?;
        if prev_ir_schema.same_layout(schema)
            && prev_ice_schema
                .fields
                .iter()
                .all(|field| field.primitive_type().is_some())
        {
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

pub(super) fn evolve_overwrite_partition_spec(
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

pub(super) fn ir_schema_to_iceberg(
    schema: &Schema,
    schema_id: i32,
) -> exn::Result<IcebergSchema, IoError> {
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

pub(super) fn build_identity_partition_spec(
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

pub(super) fn validate_append_schema(
    existing: &Schema,
    incoming: &Schema,
) -> exn::Result<(), IoError> {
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
