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
use std::io::BufReader;
use std::path::Path;

use apache_avro::types::Value as AvroValue;
use apache_avro::Codec;
use apache_avro::DeflateSettings;
use apache_avro::Reader as AvroReader;
use apache_avro::Schema as AvroSchema;
use apache_avro::Writer as AvroWriter;
use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::error::IoError;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::PartitionSpec;

#[derive(Debug, Clone)]
pub struct PartitionFieldSummary {
    pub contains_null: bool,
    pub contains_nan: Option<bool>,
    pub lower_bound: Option<Vec<u8>>,
    pub upper_bound: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct ManifestListEntry {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub partition_spec_id: i32,
    pub content: i32, // 0 = data, 1 = deletes
    pub sequence_number: i64,
    pub min_sequence_number: i64,
    pub added_snapshot_id: i64,
    pub added_files_count: i32,
    pub existing_files_count: i32,
    pub deleted_files_count: i32,
    pub added_rows_count: Option<i64>,
    pub existing_rows_count: Option<i64>,
    pub deleted_rows_count: i64,
    /// Per-partition-field lower/upper bounds for manifest pruning (`field-id: 507`).
    pub partitions: Option<Vec<PartitionFieldSummary>>,
    /// Iceberg v3 Row Lineage: starting row ID assigned to rows in this manifest (`field-id:
    /// 520`).
    pub first_row_id: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct DataFileEntry {
    pub content: i32, // 0 = data, 1 = position deletes / v3 DV, 2 = equality deletes
    pub file_path: String,
    pub file_format: String, // "PARQUET", "GOOSE", or "PUFFIN" (for v3 deletion vectors)
    pub partition: HashMap<String, Option<ScalarValue>>,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub column_sizes: HashMap<i32, i64>,
    pub value_counts: HashMap<i32, i64>,
    pub null_value_counts: HashMap<i32, i64>,
    pub lower_bounds: HashMap<i32, Vec<u8>>,
    pub upper_bounds: HashMap<i32, Vec<u8>>,
    pub split_offsets: Vec<i64>,
    /// Iceberg v2/v3 equality delete field IDs (`field-id: 135`).
    pub equality_ids: Vec<i32>,
    /// Iceberg v2/v3 referenced data file for scoped deletes / v3 DVs (`field-id: 143`).
    pub referenced_data_file: Option<String>,
    /// Iceberg v3 Deletion Vector byte offset inside Puffin file (`field-id: 144`).
    pub content_offset: Option<i64>,
    /// Iceberg v3 Deletion Vector byte size inside Puffin file (`field-id: 145`).
    pub content_size_in_bytes: Option<i64>,
}

#[derive(Debug, Clone)]
pub struct ManifestEntry {
    pub status: i32, // 0 = existing, 1 = added, 2 = deleted
    pub snapshot_id: Option<i64>,
    pub sequence_number: Option<i64>,
    pub file_sequence_number: Option<i64>,
    /// Iceberg v3 Row Lineage: starting row ID for this data file (`data_file.first_row_id` =
    /// 142).
    pub first_row_id: Option<i64>,
    pub data_file: DataFileEntry,
}

pub fn encode_iceberg_bound(val: &ScalarValue) -> Option<Vec<u8>> {
    match val {
        ScalarValue::Decimal128(v, _, _) => Some(goose_ir::decimal::minimal_be_bytes(*v)),
        ScalarValue::Boolean(b) => Some(vec![u8::from(*b)]),
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => Some(v.to_le_bytes().to_vec()),
        ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Some(v.to_le_bytes().to_vec()),
        ScalarValue::Float32(v) => Some(v.to_le_bytes().to_vec()),
        ScalarValue::Float64(v) => Some(v.to_le_bytes().to_vec()),
        ScalarValue::Utf8(s) => Some(s.as_bytes().to_vec()),
        ScalarValue::Binary(b) => Some(b.clone()),
        // Narrow integers widen to Iceberg `int` (4-byte little-endian) and unsigned 32/64-bit
        // values to `long` when the value fits, as their stored Iceberg types require.
        ScalarValue::Int8(v) => Some(i32::from(*v).to_le_bytes().to_vec()),
        ScalarValue::Int16(v) => Some(i32::from(*v).to_le_bytes().to_vec()),
        ScalarValue::UInt8(v) => Some(i32::from(*v).to_le_bytes().to_vec()),
        ScalarValue::UInt16(v) => Some(i32::from(*v).to_le_bytes().to_vec()),
        ScalarValue::UInt32(v) => Some(i64::from(*v).to_le_bytes().to_vec()),
        ScalarValue::UInt64(v) => i64::try_from(*v).ok().map(|v| v.to_le_bytes().to_vec()),
        ScalarValue::Variant(_) | ScalarValue::Null(_) => None,
    }
}

pub fn decode_iceberg_bound(bytes: &[u8], dt: &DataType) -> Option<ScalarValue> {
    match dt {
        DataType::Decimal(p, s) => {
            goose_ir::decimal::checked(goose_ir::decimal::from_be_bytes(bytes).ok()?, *p, *s).ok()
        }
        DataType::Boolean if !bytes.is_empty() => Some(ScalarValue::Boolean(bytes[0] != 0)),
        DataType::Binary => Some(ScalarValue::Binary(bytes.to_vec())),
        DataType::Int32 if bytes.len() >= 4 => Some(ScalarValue::Int32(i32::from_le_bytes(
            bytes[..4].try_into().ok()?,
        ))),
        DataType::Date32 if bytes.len() >= 4 => Some(ScalarValue::Date32(i32::from_le_bytes(
            bytes[..4].try_into().ok()?,
        ))),
        DataType::Int64 if bytes.len() >= 8 => Some(ScalarValue::Int64(i64::from_le_bytes(
            bytes[..8].try_into().ok()?,
        ))),
        DataType::TimestampMicros if bytes.len() >= 8 => Some(ScalarValue::TimestampMicros(
            i64::from_le_bytes(bytes[..8].try_into().ok()?),
        )),
        DataType::Float32 if bytes.len() >= 4 => Some(ScalarValue::Float32(f32::from_le_bytes(
            bytes[..4].try_into().ok()?,
        ))),
        DataType::Float64 if bytes.len() >= 8 => Some(ScalarValue::Float64(f64::from_le_bytes(
            bytes[..8].try_into().ok()?,
        ))),
        DataType::Utf8 => std::str::from_utf8(bytes)
            .ok()
            .map(|s| ScalarValue::Utf8(s.to_string())),
        _ => None,
    }
}

fn manifest_list_avro_schema(format_version: u8) -> AvroSchema {
    let v3_fields = if format_version >= 3 {
        r#",
            {"name": "first_row_id", "field-id": 520, "type": ["null", "long"], "default": null}"#
    } else {
        ""
    };
    let raw = format!(
        r#"{{
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {{"name": "manifest_path", "field-id": 500, "type": "string"}},
            {{"name": "manifest_length", "field-id": 501, "type": "long"}},
            {{"name": "partition_spec_id", "field-id": 502, "type": "int"}},
            {{"name": "content", "field-id": 517, "type": "int"}},
            {{"name": "sequence_number", "field-id": 515, "type": "long"}},
            {{"name": "min_sequence_number", "field-id": 516, "type": "long"}},
            {{"name": "added_snapshot_id", "field-id": 503, "type": "long"}},
            {{"name": "added_files_count", "field-id": 504, "type": "int"}},
            {{"name": "existing_files_count", "field-id": 505, "type": "int"}},
            {{"name": "deleted_files_count", "field-id": 506, "type": "int"}},
            {{"name": "added_rows_count", "field-id": 512, "type": "long"}},
            {{"name": "existing_rows_count", "field-id": 513, "type": "long"}},
            {{"name": "deleted_rows_count", "field-id": 514, "type": "long"}},
            {{"name": "partitions", "field-id": 507, "type": ["null", {{
                "type": "array",
                "element-id": 508,
                "items": {{
                    "type": "record",
                    "name": "r508",
                    "fields": [
                        {{"name": "contains_null", "field-id": 509, "type": "boolean"}},
                        {{"name": "contains_nan", "field-id": 518, "type": ["null", "boolean"], "default": null}},
                        {{"name": "lower_bound", "field-id": 510, "type": ["null", "bytes"], "default": null}},
                        {{"name": "upper_bound", "field-id": 511, "type": ["null", "bytes"], "default": null}}
                    ]
                }}
            }}], "default": null}},
            {{"name": "key_metadata", "field-id": 519, "type": ["null", "bytes"], "default": null}}{v3_fields}
        ]
    }}"#
    );
    AvroSchema::parse_str(&raw).expect("valid manifest list Avro schema")
}

fn partition_field_avro_type_json(
    pf: &crate::iceberg::metadata::PartitionField,
    ice_schema: &IcebergSchema,
) -> String {
    let tr = pf.transform.to_ascii_lowercase();
    if tr == "year" || tr == "month" || tr == "hour" || tr.starts_with("bucket[") {
        return r#""int""#.to_string();
    }
    if tr == "day" {
        return r#"{"type": "int", "logicalType": "date"}"#.to_string();
    }
    if let Some(f) = ice_schema.fields.iter().find(|f| f.id == pf.source_id) {
        if let Some(pt) = f.primitive_type() {
            if let Ok(DataType::Decimal(p, s)) =
                crate::iceberg::metadata::iceberg_type_to_ir(&f.field_type)
            {
                let bytes = decimal_fixed_size(p);
                return serde_json::json!({"type":"fixed","name":format!("decimal_{}",pf.field_id),"size":bytes,"logicalType":"decimal","precision":p,"scale":s}).to_string();
            }
            return match pt.to_ascii_lowercase().as_str() {
                "boolean" => r#""boolean""#,
                "int" => r#""int""#,
                "date" => r#"{"type": "int", "logicalType": "date"}"#,
                "long" => r#""long""#,
                "timestamp" => {
                    r#"{"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": false}"#
                }
                "timestamptz" => {
                    r#"{"type": "long", "logicalType": "timestamp-micros", "adjust-to-utc": true}"#
                }
                "float" => r#""float""#,
                "double" => r#""double""#,
                "binary" => r#""bytes""#,
                _ => r#""string""#,
            }
            .to_string();
        }
    }
    r#""string""#.to_string()
}

fn manifest_entry_avro_schema(
    ice_schema: &IcebergSchema,
    part_spec: Option<&PartitionSpec>,
    format_version: u8,
) -> exn::Result<AvroSchema, IoError> {
    let part_fields_json: Vec<String> = part_spec
        .map(|ps| {
            ps.fields
                .iter()
                .map(|pf| {
                    let avro_t = partition_field_avro_type_json(pf, ice_schema);
                    format!(
                        r#"{{"name": {}, "field-id": {}, "type": ["null", {avro_t}], "default": null}}"#,
                        serde_json::Value::String(pf.name.clone()),
                        pf.field_id
                    )
                })
                .collect()
        })
        .unwrap_or_default();

    let v3_df_fields = if format_version >= 3 {
        r#",
                        {"name": "first_row_id", "field-id": 142, "type": ["null", "long"], "default": null},
                        {"name": "referenced_data_file", "field-id": 143, "type": ["null", "string"], "default": null},
                        {"name": "content_offset", "field-id": 144, "type": ["null", "long"], "default": null},
                        {"name": "content_size_in_bytes", "field-id": 145, "type": ["null", "long"], "default": null}"#
    } else {
        r#",
                        {"name": "referenced_data_file", "field-id": 143, "type": ["null", "string"], "default": null}"#
    };

    let raw = format!(
        r#"{{
            "type": "record",
            "name": "manifest_entry",
            "fields": [
                {{"name": "status", "field-id": 0, "type": "int"}},
                {{"name": "snapshot_id", "field-id": 1, "type": ["null", "long"], "default": null}},
                {{"name": "sequence_number", "field-id": 3, "type": ["null", "long"], "default": null}},
                {{"name": "file_sequence_number", "field-id": 4, "type": ["null", "long"], "default": null}},
                {{"name": "data_file", "field-id": 2, "type": {{
                    "type": "record",
                    "name": "r2",
                    "fields": [
                        {{"name": "content", "field-id": 134, "type": "int", "default": 0}},
                        {{"name": "file_path", "field-id": 100, "type": "string"}},
                        {{"name": "file_format", "field-id": 101, "type": "string"}},
                        {{"name": "partition", "field-id": 102, "type": {{
                            "type": "record",
                            "name": "r102",
                            "fields": [{}]
                        }}}},
                        {{"name": "record_count", "field-id": 103, "type": "long"}},
                        {{"name": "file_size_in_bytes", "field-id": 104, "type": "long"}},
                        {{"name": "column_sizes", "field-id": 108, "type": ["null", {{"type": "array", "logicalType": "map", "items": {{"type": "record", "name": "k117_v118", "fields": [{{"name": "key", "field-id": 117, "type": "int"}}, {{"name": "value", "field-id": 118, "type": "long"}}]}} }}], "default": null}},
                        {{"name": "value_counts", "field-id": 109, "type": ["null", {{"type": "array", "logicalType": "map", "items": {{"type": "record", "name": "k119_v120", "fields": [{{"name": "key", "field-id": 119, "type": "int"}}, {{"name": "value", "field-id": 120, "type": "long"}}]}} }}], "default": null}},
                        {{"name": "null_value_counts", "field-id": 110, "type": ["null", {{"type": "array", "logicalType": "map", "items": {{"type": "record", "name": "k121_v122", "fields": [{{"name": "key", "field-id": 121, "type": "int"}}, {{"name": "value", "field-id": 122, "type": "long"}}]}} }}], "default": null}},
                        {{"name": "nan_value_counts", "field-id": 137, "type": ["null", {{"type": "array", "logicalType": "map", "items": {{"type": "record", "name": "k138_v139", "fields": [{{"name": "key", "field-id": 138, "type": "int"}}, {{"name": "value", "field-id": 139, "type": "long"}}]}} }}], "default": null}},
                        {{"name": "lower_bounds", "field-id": 125, "type": ["null", {{"type": "array", "logicalType": "map", "items": {{"type": "record", "name": "k126_v127", "fields": [{{"name": "key", "field-id": 126, "type": "int"}}, {{"name": "value", "field-id": 127, "type": "bytes"}}]}} }}], "default": null}},
                        {{"name": "upper_bounds", "field-id": 128, "type": ["null", {{"type": "array", "logicalType": "map", "items": {{"type": "record", "name": "k129_v130", "fields": [{{"name": "key", "field-id": 129, "type": "int"}}, {{"name": "value", "field-id": 130, "type": "bytes"}}]}} }}], "default": null}},
                        {{"name": "key_metadata", "field-id": 131, "type": ["null", "bytes"], "default": null}},
                        {{"name": "split_offsets", "field-id": 132, "type": ["null", {{"type": "array", "element-id": 133, "items": "long"}}], "default": null}},
                        {{"name": "equality_ids", "field-id": 135, "type": ["null", {{"type": "array", "element-id": 136, "items": "int"}}], "default": null}},
                        {{"name": "sort_order_id", "field-id": 140, "type": ["null", "int"], "default": null}}{v3_df_fields}
                    ]
                }}}}
            ]
        }}"#,
        part_fields_json.join(", ")
    );
    AvroSchema::parse_str(&raw).map_err(|e| {
        exn::Exn::new(IoError::data_corruption(format!(
            "Invalid Iceberg manifest schema: {e}"
        )))
    })
}

pub fn write_manifest_list_with_meta(
    path: &Path,
    entries: &[ManifestListEntry],
    format_version: u8,
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
) -> exn::Result<(), IoError> {
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p).map_err(|e| {
            IoError::data_corruption(format!("Failed to create {}: {e}", p.display()))
        })?;
    }
    let bytes = write_manifest_list_to_bytes(
        entries,
        format_version,
        snapshot_id,
        parent_snapshot_id,
        sequence_number,
    )?;
    crate::local_io::AdmittedFile::write_file(path, bytes)
        .map_err(|e| exn::Exn::new(crate::local_access_error(path, e)))
}

pub fn write_manifest_list_to_bytes(
    entries: &[ManifestListEntry],
    format_version: u8,
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
) -> exn::Result<Vec<u8>, IoError> {
    let schema = manifest_list_avro_schema(format_version);
    let mut writer = AvroWriter::with_codec(
        &schema,
        Vec::new(),
        Codec::Deflate(DeflateSettings::default()),
    )
    .map_err(|e| IoError::data_corruption(format!("AvroWriter init error: {e}")))?;

    for (key, value) in [
        ("snapshot-id", snapshot_id.to_string()),
        (
            "parent-snapshot-id",
            parent_snapshot_id
                .map(|id| id.to_string())
                .unwrap_or_else(|| "null".to_string()),
        ),
        ("sequence-number", sequence_number.to_string()),
        ("format-version", format_version.to_string()),
    ] {
        writer
            .add_user_metadata(key.to_owned(), value)
            .map_err(|err| {
                IoError::data_corruption(format!("Avro manifest list metadata error: {err}"))
            })?;
    }

    for e in entries {
        let partitions_val = avro_opt(e.partitions.as_ref(), |summaries| {
            AvroValue::Array(
                summaries
                    .iter()
                    .map(|s| {
                        AvroValue::Record(vec![
                            ("contains_null".into(), AvroValue::Boolean(s.contains_null)),
                            (
                                "contains_nan".into(),
                                avro_opt(s.contains_nan, AvroValue::Boolean),
                            ),
                            (
                                "lower_bound".into(),
                                avro_opt(s.lower_bound.as_ref(), |b| AvroValue::Bytes(b.clone())),
                            ),
                            (
                                "upper_bound".into(),
                                avro_opt(s.upper_bound.as_ref(), |b| AvroValue::Bytes(b.clone())),
                            ),
                        ])
                    })
                    .collect(),
            )
        });

        let mut fields = vec![
            (
                "manifest_path".into(),
                AvroValue::String(e.manifest_path.clone()),
            ),
            ("manifest_length".into(), AvroValue::Long(e.manifest_length)),
            (
                "partition_spec_id".into(),
                AvroValue::Int(e.partition_spec_id),
            ),
            ("content".into(), AvroValue::Int(e.content)),
            ("sequence_number".into(), AvroValue::Long(e.sequence_number)),
            (
                "min_sequence_number".into(),
                AvroValue::Long(e.min_sequence_number),
            ),
            (
                "added_snapshot_id".into(),
                AvroValue::Long(e.added_snapshot_id),
            ),
            (
                "added_files_count".into(),
                AvroValue::Int(e.added_files_count),
            ),
            (
                "existing_files_count".into(),
                AvroValue::Int(e.existing_files_count),
            ),
            (
                "deleted_files_count".into(),
                AvroValue::Int(e.deleted_files_count),
            ),
            (
                "added_rows_count".into(),
                AvroValue::Long(e.added_rows_count.ok_or_else(|| {
                    IoError::data_corruption("Missing added_rows_count in output manifest list")
                })?),
            ),
            (
                "existing_rows_count".into(),
                AvroValue::Long(e.existing_rows_count.ok_or_else(|| {
                    IoError::data_corruption("Missing existing_rows_count in output manifest list")
                })?),
            ),
            (
                "deleted_rows_count".into(),
                AvroValue::Long(e.deleted_rows_count),
            ),
            ("partitions".into(), partitions_val),
            (
                "key_metadata".into(),
                AvroValue::Union(0, Box::new(AvroValue::Null)),
            ),
        ];
        if format_version >= 3 {
            fields.push((
                "first_row_id".into(),
                avro_opt(e.first_row_id, AvroValue::Long),
            ));
        }

        writer
            .append_value(AvroValue::Record(fields))
            .map_err(|err| {
                IoError::data_corruption(format!("Avro manifest list write error: {err}"))
            })?;
    }
    writer.into_inner().map_err(|err| {
        exn::Exn::new(IoError::data_corruption(format!(
            "Avro manifest list flush error: {err}"
        )))
    })
}

pub fn read_manifest_list(path: &Path) -> exn::Result<Vec<ManifestListEntry>, IoError> {
    let file = crate::caching::hot_reader(path).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to open manifest list {}: {e}",
            path.display()
        ))
    })?;
    parse_manifest_list_reader(BufReader::new(file), &path.to_string_lossy())
}

pub fn read_manifest_list_from_store(
    store: &std::sync::Arc<dyn crate::ObjectStore>,
    key: &str,
) -> exn::Result<Vec<ManifestListEntry>, IoError> {
    let bytes = crate::caching::hot_bytes_from_store(store, key)?;
    parse_manifest_list_reader(std::io::Cursor::new(bytes), key)
}

pub(crate) fn read_manifest_list_at(
    store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
    key: &str,
) -> exn::Result<Vec<ManifestListEntry>, IoError> {
    match store {
        Some(st) => read_manifest_list_from_store(st, key),
        None => read_manifest_list(Path::new(key)),
    }
}

fn parse_manifest_list_reader<R: std::io::Read>(
    reader: R,
    label: &str,
) -> exn::Result<Vec<ManifestListEntry>, IoError> {
    let reader = AvroReader::new(reader).map_err(|e| {
        IoError::data_corruption(format!("Failed to parse manifest list {label}: {e}"))
    })?;
    let mut out = Vec::new();
    for item in reader {
        let val = item.map_err(|e| {
            IoError::data_corruption(format!("Avro read error in manifest list: {e}"))
        })?;
        let AvroValue::Record(fields) = val else {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Expected Avro record in manifest list",
            )));
        };
        let map = record_to_map(&fields);
        let partitions = map
            .get("partitions")
            .and_then(|v| decode_partition_summaries(v));
        out.push(ManifestListEntry {
            manifest_path: get_string(&map, "manifest_path")?,
            manifest_length: get_i64(&map, "manifest_length").unwrap_or(0),
            partition_spec_id: get_i32(&map, "partition_spec_id").unwrap_or(0),
            content: get_i32(&map, "content").unwrap_or(0),
            sequence_number: get_i64(&map, "sequence_number").unwrap_or(0),
            min_sequence_number: get_i64(&map, "min_sequence_number").unwrap_or(0),
            added_snapshot_id: get_i64(&map, "added_snapshot_id").unwrap_or(0),
            // The counts are optional in a v1 manifest list; -1 means "not stated",
            // which is different from a writer that recorded zero.
            added_files_count: get_i32(&map, "added_files_count").unwrap_or(-1),
            existing_files_count: get_i32(&map, "existing_files_count").unwrap_or(-1),
            deleted_files_count: get_i32(&map, "deleted_files_count").unwrap_or(-1),
            added_rows_count: get_i64(&map, "added_rows_count").filter(|&n| n >= 0),
            existing_rows_count: get_i64(&map, "existing_rows_count").filter(|&n| n >= 0),
            deleted_rows_count: get_i64(&map, "deleted_rows_count").unwrap_or(0),
            partitions,
            first_row_id: get_i64(&map, "first_row_id"),
        });
    }
    Ok(out)
}

pub fn write_manifest_file(
    path: &Path,
    ice_schema: &IcebergSchema,
    part_spec: Option<&PartitionSpec>,
    entries: &[ManifestEntry],
) -> exn::Result<(), IoError> {
    write_manifest_file_with_version(path, ice_schema, part_spec, entries, 2)
}

pub fn write_manifest_file_with_version(
    path: &Path,
    ice_schema: &IcebergSchema,
    part_spec: Option<&PartitionSpec>,
    entries: &[ManifestEntry],
    format_version: u8,
) -> exn::Result<(), IoError> {
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p).map_err(|e| {
            IoError::data_corruption(format!("Failed to create {}: {e}", p.display()))
        })?;
    }
    let bytes = write_manifest_file_to_bytes(ice_schema, part_spec, entries, format_version)?;
    crate::local_io::AdmittedFile::write_file(path, bytes)
        .map_err(|e| exn::Exn::new(crate::local_access_error(path, e)))
}

pub fn write_manifest_file_to_bytes(
    ice_schema: &IcebergSchema,
    part_spec: Option<&PartitionSpec>,
    entries: &[ManifestEntry],
    format_version: u8,
) -> exn::Result<Vec<u8>, IoError> {
    let schema = manifest_entry_avro_schema(ice_schema, part_spec, format_version)?;
    let mut writer = AvroWriter::with_codec(
        &schema,
        Vec::new(),
        Codec::Deflate(DeflateSettings::default()),
    )
    .map_err(|e| IoError::data_corruption(format!("AvroWriter init error: {e}")))?;

    let fields = part_spec
        .map(|spec| spec.fields.as_slice())
        .unwrap_or_default();
    let content = if entries
        .first()
        .is_some_and(|entry| entry.data_file.content != 0)
    {
        "deletes"
    } else {
        "data"
    };
    for (key, value) in [
        (
            "schema",
            serde_json::to_string(ice_schema)
                .map_err(|e| IoError::data_corruption(e.to_string()))?,
        ),
        ("schema-id", ice_schema.schema_id.to_string()),
        (
            "partition-spec",
            serde_json::to_string(fields).map_err(|e| IoError::data_corruption(e.to_string()))?,
        ),
        (
            "partition-spec-id",
            part_spec.map_or(0, |spec| spec.spec_id).to_string(),
        ),
        ("format-version", format_version.to_string()),
        ("content", content.to_owned()),
    ] {
        writer
            .add_user_metadata(key.to_owned(), value)
            .map_err(|err| {
                IoError::data_corruption(format!("Avro manifest metadata error: {err}"))
            })?;
    }

    for entry in entries {
        let mut part_rec_fields = Vec::new();
        if let Some(ps) = part_spec {
            for pf in &ps.fields {
                let sv = entry
                    .data_file
                    .partition
                    .get(&pf.name)
                    .and_then(|v| v.as_ref());
                part_rec_fields.push((pf.name.clone(), avro_opt(sv, scalar_to_avro)));
            }
        }

        let col_sizes_val = encode_i64_map_opt(&entry.data_file.column_sizes);
        let value_counts_val = encode_i64_map_opt(&entry.data_file.value_counts);
        let null_counts_val = encode_i64_map_opt(&entry.data_file.null_value_counts);
        let nan_counts_val = AvroValue::Union(0, Box::new(AvroValue::Null));
        let lower_bounds_val = encode_bounds_array_opt(&entry.data_file.lower_bounds);
        let upper_bounds_val = encode_bounds_array_opt(&entry.data_file.upper_bounds);
        let split_offsets_val =
            encode_array_opt(&entry.data_file.split_offsets, |&v| AvroValue::Long(v));
        let eq_ids_val = encode_array_opt(&entry.data_file.equality_ids, |&v| AvroValue::Int(v));

        let mut df_fields = vec![
            ("content".into(), AvroValue::Int(entry.data_file.content)),
            (
                "file_path".into(),
                AvroValue::String(entry.data_file.file_path.clone()),
            ),
            (
                "file_format".into(),
                AvroValue::String(entry.data_file.file_format.clone()),
            ),
            ("partition".into(), AvroValue::Record(part_rec_fields)),
            (
                "record_count".into(),
                AvroValue::Long(entry.data_file.record_count),
            ),
            (
                "file_size_in_bytes".into(),
                AvroValue::Long(entry.data_file.file_size_in_bytes),
            ),
            ("column_sizes".into(), col_sizes_val),
            ("value_counts".into(), value_counts_val),
            ("null_value_counts".into(), null_counts_val),
            ("nan_value_counts".into(), nan_counts_val),
            ("lower_bounds".into(), lower_bounds_val),
            ("upper_bounds".into(), upper_bounds_val),
            (
                "key_metadata".into(),
                AvroValue::Union(0, Box::new(AvroValue::Null)),
            ),
            ("split_offsets".into(), split_offsets_val),
            ("equality_ids".into(), eq_ids_val),
            (
                "sort_order_id".into(),
                AvroValue::Union(0, Box::new(AvroValue::Null)),
            ),
        ];

        if format_version >= 3 {
            df_fields.push((
                "first_row_id".into(),
                avro_opt(entry.first_row_id, AvroValue::Long),
            ));
            df_fields.push((
                "referenced_data_file".into(),
                avro_opt(entry.data_file.referenced_data_file.as_ref(), |s| {
                    AvroValue::String(s.clone())
                }),
            ));
            df_fields.push((
                "content_offset".into(),
                avro_opt(entry.data_file.content_offset, AvroValue::Long),
            ));
            df_fields.push((
                "content_size_in_bytes".into(),
                avro_opt(entry.data_file.content_size_in_bytes, AvroValue::Long),
            ));
        } else {
            df_fields.push((
                "referenced_data_file".into(),
                avro_opt(entry.data_file.referenced_data_file.as_ref(), |s| {
                    AvroValue::String(s.clone())
                }),
            ));
        }

        let df_rec = AvroValue::Record(df_fields);
        let rec = AvroValue::Record(vec![
            ("status".into(), AvroValue::Int(entry.status)),
            (
                "snapshot_id".into(),
                avro_opt(entry.snapshot_id, AvroValue::Long),
            ),
            (
                "sequence_number".into(),
                avro_opt(entry.sequence_number, AvroValue::Long),
            ),
            (
                "file_sequence_number".into(),
                avro_opt(
                    entry.file_sequence_number.or(entry.sequence_number),
                    AvroValue::Long,
                ),
            ),
            ("data_file".into(), df_rec),
        ]);

        writer
            .append_value(rec)
            .map_err(|err| IoError::data_corruption(format!("Avro manifest write error: {err}")))?;
    }
    writer.into_inner().map_err(|err| {
        exn::Exn::new(IoError::data_corruption(format!(
            "Avro manifest flush error: {err}"
        )))
    })
}

pub(crate) const ROW_ID: i32 = 2_147_483_540;
pub(crate) const LAST_UPDATED_SEQUENCE: i32 = 2_147_483_539;

/// Resolve inherited IDs in manifest order before skipping deleted or unselected files.
fn resolve_file_row_ids(
    entries: &mut [ManifestEntry],
    content: i32,
    mut cursor: Option<i64>,
) -> exn::Result<(), IoError> {
    if cursor.is_some_and(|id| id < 0) {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Negative manifest first row ID",
        )));
    }
    for entry in entries {
        if entry.first_row_id.is_some_and(|id| id < 0) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Negative file first row ID",
            )));
        }
        if entry.data_file.record_count < 0 || !matches!(entry.status, 0..=2) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid manifest entry status or row count",
            )));
        }
        if content == 0 && entry.data_file.content == 0 {
            if entry.first_row_id.is_none() {
                if let Some(start) = cursor {
                    entry.first_row_id = Some(start);
                    cursor = Some(
                        start
                            .checked_add(entry.data_file.record_count)
                            .ok_or_else(|| IoError::data_corruption("Iceberg row ID overflow"))?,
                    );
                }
            }
        } else {
            entry.first_row_id = None;
        }
    }
    Ok(())
}

pub fn read_manifest_file(path: &Path) -> exn::Result<Vec<ManifestEntry>, IoError> {
    let file = crate::caching::hot_reader(path).map_err(|e| {
        IoError::data_corruption(format!("Failed to open manifest {}: {e}", path.display()))
    })?;
    parse_manifest_file_reader(BufReader::new(file), &path.to_string_lossy())
}

pub fn read_manifest_file_from_store(
    store: &std::sync::Arc<dyn crate::ObjectStore>,
    key: &str,
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    let bytes = crate::caching::hot_bytes_from_store(store, key)?;
    parse_manifest_file_reader(std::io::Cursor::new(bytes), key)
}

pub(crate) fn read_manifest_file_at(
    store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
    key: &str,
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    match store {
        Some(st) => read_manifest_file_from_store(st, key),
        None => read_manifest_file(Path::new(key)),
    }
}

pub(crate) async fn fetch_snapshot_manifest_bytes_async(
    store: &std::sync::Arc<dyn crate::ObjectStore>,
    key: &str,
    expected_bytes: Option<usize>,
) -> exn::Result<bytes::Bytes, IoError> {
    match expected_bytes {
        Some(size) => {
            let bytes =
                crate::object_store::admitted_range_async(store.as_ref(), key, 0, size).await?;
            if bytes.len() != size {
                exn::bail!(IoError::data_corruption(format!(
                    "Iceberg manifest {key} is {} bytes, but the manifest list records {size}",
                    bytes.len()
                )));
            }
            Ok(bytes)
        }
        None => crate::object_store::admitted_hot_bytes_async(store.as_ref(), key).await,
    }
}

pub(crate) fn parse_snapshot_manifest_bytes(
    bytes: &[u8],
    key: &str,
    manifest: &ManifestListEntry,
    check_entry_count: bool,
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    let mut entries = parse_manifest_file_reader(bytes, key)?;
    if check_entry_count {
        check_manifest_entry_count(key, manifest, &entries)?;
    }
    resolve_file_row_ids(&mut entries, manifest.content, manifest.first_row_id)?;
    Ok(entries)
}

pub(crate) fn read_snapshot_manifest_at(
    store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
    key: &str,
    manifest: &ManifestListEntry,
    expected_bytes: Option<usize>,
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    // Preparation may read a small immutable object. Check its actual size before
    // reading and cap the read itself, even if the manifest list is inconsistent.
    let mut entries = match (expected_bytes, store) {
        (Some(size), Some(store)) => {
            // The length comes from the manifest list, so the manifest is read
            // directly. An object longer than the record would be cut at the recorded
            // length, which can land on an Avro block boundary and leave a valid
            // prefix; the entry counts in the list are checked below, so a truncated
            // manifest is reported instead of silently losing entries.
            let bytes = crate::object_store::admitted_range(store, key, 0, size)?;
            if bytes.len() != size {
                exn::bail!(IoError::data_corruption(format!(
                    "Iceberg manifest {key} is {} bytes, but the manifest list records {size}",
                    bytes.len()
                )));
            }
            let entries = parse_manifest_file_reader(bytes.as_ref(), key)?;
            check_manifest_entry_count(key, manifest, &entries)?;
            entries
        }
        (Some(size), None) => {
            let file = crate::local_io::AdmittedFile::open(key)
                .map_err(|e| IoError::data_corruption(e.to_string()))?;
            if file
                .metadata()
                .map_err(|e| IoError::data_corruption(e.to_string()))?
                .len()
                != size as u64
            {
                exn::bail!(IoError::data_corruption("Iceberg manifest size mismatch"));
            }
            parse_manifest_file_reader(BufReader::new(std::io::Read::take(file, size as u64)), key)?
        }
        (None, _) => read_manifest_file_at(store, key)?,
    };
    resolve_file_row_ids(&mut entries, manifest.content, manifest.first_row_id)?;
    Ok(entries)
}

/// Compares a parsed manifest against the entry counts the manifest list records.
///
/// The list states how many files each status contributes. A manifest cut short by a
/// stale length keeps parsing if the cut lands on a block boundary, so the counts are
/// what make a truncated read visible.
fn check_manifest_entry_count(
    key: &str,
    manifest: &ManifestListEntry,
    entries: &[ManifestEntry],
) -> exn::Result<(), IoError> {
    let (added, existing, deleted) = (
        manifest.added_files_count,
        manifest.existing_files_count,
        manifest.deleted_files_count,
    );
    if added < 0 || existing < 0 || deleted < 0 {
        return Ok(());
    }
    let expected = (added + existing + deleted) as usize;
    if entries.len() < expected {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Iceberg manifest {key} has {} entries, but the manifest list records {expected}",
            entries.len()
        ))));
    }
    // More entries than recorded is a writer's inaccurate count, not evidence that
    // data is missing, so it is accepted rather than refusing the table.
    Ok(())
}

fn parse_manifest_file_reader<R: std::io::Read>(
    reader: R,
    label: &str,
) -> exn::Result<Vec<ManifestEntry>, IoError> {
    let reader = AvroReader::new(reader)
        .map_err(|e| IoError::data_corruption(format!("Failed to parse manifest {label}: {e}")))?;
    let mut decimal_partitions = HashMap::new();
    if let (Some(schema), Some(spec)) = (
        reader.user_metadata().get("schema"),
        reader.user_metadata().get("partition-spec"),
    ) {
        let schema: IcebergSchema =
            serde_json::from_slice(schema).map_err(|e| IoError::data_corruption(e.to_string()))?;
        let fields: Vec<crate::iceberg::metadata::PartitionField> =
            serde_json::from_slice(spec).map_err(|e| IoError::data_corruption(e.to_string()))?;
        for field in fields {
            if field.transform == "identity" || field.transform.starts_with("truncate[") {
                if let Some(source) = schema.fields.iter().find(|s| s.id == field.source_id) {
                    if let Ok(DataType::Decimal(p, s)) =
                        crate::iceberg::metadata::iceberg_type_to_ir(&source.field_type)
                    {
                        decimal_partitions.insert(field.name, (p, s));
                    }
                }
            }
        }
    }
    let mut out = Vec::new();
    for item in reader {
        let val = item
            .map_err(|e| IoError::data_corruption(format!("Avro read error in manifest: {e}")))?;
        let AvroValue::Record(fields) = val else {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Expected Avro record in manifest",
            )));
        };
        let map = record_to_map(&fields);
        let status = get_i32(&map, "status").unwrap_or(1);
        let snapshot_id = get_i64(&map, "snapshot_id");
        let sequence_number = get_i64(&map, "sequence_number");
        let file_sequence_number = get_i64(&map, "file_sequence_number");
        let legacy_first_row_id = get_i64(&map, "first_row_id");

        let df_val = map
            .get("data_file")
            .ok_or_else(|| IoError::data_corruption("Manifest entry missing data_file"))?;
        let AvroValue::Record(df_fields) = unwrap_union(df_val) else {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Manifest data_file is not a record",
            )));
        };
        let df_map = record_to_map(df_fields);
        let first_row_id = get_i64(&df_map, "first_row_id").or(legacy_first_row_id);

        let mut partition = HashMap::new();
        if let Some(p_val) = df_map.get("partition") {
            if let AvroValue::Record(p_fields) = unwrap_union(p_val) {
                for (k, v) in p_fields {
                    let v = unwrap_union(v);
                    let value = match v {
                        AvroValue::Decimal(d) => {
                            let (p, s) = decimal_partitions.get(k).ok_or_else(|| {
                                IoError::data_corruption("Missing decimal partition type")
                            })?;
                            let bytes = Vec::<u8>::try_from(d)
                                .map_err(|e| IoError::data_corruption(e.to_string()))?;
                            Some(
                                goose_ir::decimal::checked(
                                    goose_ir::decimal::from_be_bytes(&bytes)
                                        .map_err(IoError::from)?,
                                    *p,
                                    *s,
                                )
                                .map_err(IoError::from)?,
                            )
                        }
                        other => avro_to_scalar(other),
                    };
                    if value.is_some() || matches!(v, AvroValue::Null) {
                        partition.insert(k.clone(), value);
                    }
                }
            }
        }

        let decode_i64_map = |key| {
            df_map
                .get(key)
                .map(|v| decode_i64_map_or_array(v))
                .unwrap_or_default()
        };
        let decode_bounds_map = |key| {
            df_map
                .get(key)
                .map(|v| decode_bounds_map_or_array(v))
                .unwrap_or_default()
        };

        out.push(ManifestEntry {
            status,
            snapshot_id,
            sequence_number,
            file_sequence_number,
            first_row_id,
            data_file: DataFileEntry {
                content: get_i32(&df_map, "content").unwrap_or(0),
                file_path: get_string(&df_map, "file_path")?,
                file_format: get_string(&df_map, "file_format")
                    .unwrap_or_else(|_| "PARQUET".into()),
                partition,
                record_count: get_i64(&df_map, "record_count").unwrap_or(0),
                file_size_in_bytes: get_i64(&df_map, "file_size_in_bytes").unwrap_or(0),
                column_sizes: decode_i64_map("column_sizes"),
                value_counts: decode_i64_map("value_counts"),
                null_value_counts: decode_i64_map("null_value_counts"),
                lower_bounds: decode_bounds_map("lower_bounds"),
                upper_bounds: decode_bounds_map("upper_bounds"),
                split_offsets: df_map
                    .get("split_offsets")
                    .map(|v| decode_i64_array(v))
                    .unwrap_or_default(),
                equality_ids: df_map
                    .get("equality_ids")
                    .map(|v| decode_i32_array(v))
                    .unwrap_or_default(),
                referenced_data_file: get_string(&df_map, "referenced_data_file").ok(),
                content_offset: get_i64(&df_map, "content_offset"),
                content_size_in_bytes: get_i64(&df_map, "content_size_in_bytes"),
            },
        });
    }
    Ok(out)
}

fn avro_opt<T>(opt: Option<T>, wrap: impl FnOnce(T) -> AvroValue) -> AvroValue {
    match opt {
        Some(v) => AvroValue::Union(1, Box::new(wrap(v))),
        None => AvroValue::Union(0, Box::new(AvroValue::Null)),
    }
}

fn encode_array_opt<T>(items: &[T], wrap: impl Fn(&T) -> AvroValue) -> AvroValue {
    if items.is_empty() {
        AvroValue::Union(0, Box::new(AvroValue::Null))
    } else {
        AvroValue::Union(
            1,
            Box::new(AvroValue::Array(items.iter().map(wrap).collect())),
        )
    }
}

fn encode_sorted_kv_opt<V>(
    map: &HashMap<i32, V>,
    encode_val: impl Fn(&V) -> AvroValue,
) -> AvroValue {
    if map.is_empty() {
        return AvroValue::Union(0, Box::new(AvroValue::Null));
    }
    let mut keys: Vec<i32> = map.keys().copied().collect();
    keys.sort_unstable();
    AvroValue::Union(
        1,
        Box::new(AvroValue::Array(
            keys.into_iter()
                .map(|k| {
                    AvroValue::Record(vec![
                        ("key".into(), AvroValue::Int(k)),
                        ("value".into(), encode_val(&map[&k])),
                    ])
                })
                .collect(),
        )),
    )
}

fn encode_i64_map_opt(map: &HashMap<i32, i64>) -> AvroValue {
    encode_sorted_kv_opt(map, |&v| AvroValue::Long(v))
}

fn encode_bounds_array_opt(bounds: &HashMap<i32, Vec<u8>>) -> AvroValue {
    encode_sorted_kv_opt(bounds, |b| AvroValue::Bytes(b.clone()))
}

fn decode_partition_summaries(val: &AvroValue) -> Option<Vec<PartitionFieldSummary>> {
    let AvroValue::Array(items) = unwrap_union(val) else {
        return None;
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let AvroValue::Record(fields) = unwrap_union(item) else {
            continue;
        };
        let map = record_to_map(fields);
        let contains_null = get_bool(&map, "contains_null").unwrap_or(false);
        let contains_nan = get_bool(&map, "contains_nan");
        let lower_bound = get_bytes(&map, "lower_bound");
        let upper_bound = get_bytes(&map, "upper_bound");
        out.push(PartitionFieldSummary {
            contains_null,
            contains_nan,
            lower_bound,
            upper_bound,
        });
    }
    Some(out)
}

fn decode_i32_kv_map<V>(
    val: &AvroValue,
    extract: impl Fn(&AvroValue) -> Option<V>,
) -> HashMap<i32, V> {
    let mut out = HashMap::new();
    match unwrap_union(val) {
        AvroValue::Array(items) => {
            for item in items {
                let AvroValue::Record(fields) = unwrap_union(item) else {
                    continue;
                };
                let mut key = None;
                let mut value = None;
                for (fname, fval) in fields {
                    if fname == "key" {
                        if let AvroValue::Int(k) = unwrap_union(fval) {
                            key = Some(*k);
                        }
                    } else if fname == "value" {
                        value = extract(unwrap_union(fval));
                    }
                }
                if let (Some(k), Some(v)) = (key, value) {
                    out.insert(k, v);
                }
            }
        }
        AvroValue::Map(m) => {
            for (k_str, v) in m {
                if let (Ok(k), Some(val)) = (k_str.parse::<i32>(), extract(unwrap_union(v))) {
                    out.insert(k, val);
                }
            }
        }
        _ => {}
    }
    out
}

fn decode_bounds_map_or_array(val: &AvroValue) -> HashMap<i32, Vec<u8>> {
    decode_i32_kv_map(val, |v| match v {
        AvroValue::Bytes(b) => Some(b.clone()),
        _ => None,
    })
}

fn decode_i64_map_or_array(val: &AvroValue) -> HashMap<i32, i64> {
    decode_i32_kv_map(val, avro_to_i64)
}

fn avro_to_i64(val: &AvroValue) -> Option<i64> {
    match val {
        AvroValue::Long(n) => Some(*n),
        AvroValue::Int(n) => Some(i64::from(*n)),
        _ => None,
    }
}

fn decode_i64_array(val: &AvroValue) -> Vec<i64> {
    match unwrap_union(val) {
        AvroValue::Array(items) => items
            .iter()
            .filter_map(|item| avro_to_i64(unwrap_union(item)))
            .collect(),
        _ => Vec::new(),
    }
}

fn decode_i32_array(val: &AvroValue) -> Vec<i32> {
    match unwrap_union(val) {
        AvroValue::Array(items) => items
            .iter()
            .filter_map(|item| match unwrap_union(item) {
                AvroValue::Int(n) => Some(*n),
                AvroValue::Long(n) => i32::try_from(*n).ok(),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn decimal_fixed_size(precision: u8) -> usize {
    goose_ir::decimal::minimal_be_bytes(10i128.pow(u32::from(precision)) - 1).len()
}

fn scalar_to_avro(sv: &ScalarValue) -> AvroValue {
    match sv {
        ScalarValue::Decimal128(v, precision, _) => {
            let bytes = v.to_be_bytes();
            let size = decimal_fixed_size(*precision);
            AvroValue::Decimal(
                apache_avro::Decimal::new(&bytes[bytes.len() - size..])
                    .expect("fixed decimal encoding is nonempty"),
            )
        }
        ScalarValue::Boolean(b) => AvroValue::Boolean(*b),
        ScalarValue::Int32(i) => AvroValue::Int(*i),
        ScalarValue::Date32(i) => AvroValue::Date(*i),
        ScalarValue::Int64(l) => AvroValue::Long(*l),
        ScalarValue::TimestampMicros(l) => AvroValue::TimestampMicros(*l),
        ScalarValue::Float32(f) => AvroValue::Float(*f),
        ScalarValue::Float64(d) => AvroValue::Double(*d),
        ScalarValue::Utf8(s) => AvroValue::String(s.clone()),
        ScalarValue::Binary(b) => AvroValue::Bytes(b.clone()),
        ScalarValue::Int8(_)
        | ScalarValue::Int16(_)
        | ScalarValue::UInt8(_)
        | ScalarValue::UInt16(_)
        | ScalarValue::UInt32(_)
        | ScalarValue::UInt64(_) => AvroValue::Null,
        ScalarValue::Variant(v) => AvroValue::String(v.to_json_with_numeric_timestamps()),
        ScalarValue::Null(_) => AvroValue::Null,
    }
}

fn avro_to_scalar(val: &AvroValue) -> Option<ScalarValue> {
    match val {
        AvroValue::Null => None,
        AvroValue::Boolean(b) => Some(ScalarValue::Boolean(*b)),
        AvroValue::Int(i) => Some(ScalarValue::Int32(*i)),
        AvroValue::Date(i) => Some(ScalarValue::Date32(*i)),
        AvroValue::Long(l) => Some(ScalarValue::Int64(*l)),
        AvroValue::TimestampMicros(l) => Some(ScalarValue::TimestampMicros(*l)),
        AvroValue::TimestampMillis(l) => {
            Some(ScalarValue::TimestampMicros(l.saturating_mul(1_000)))
        }
        AvroValue::Float(f) => Some(ScalarValue::Float32(*f)),
        AvroValue::Double(d) => Some(ScalarValue::Float64(*d)),
        AvroValue::String(s) => Some(ScalarValue::Utf8(s.clone())),
        AvroValue::Bytes(b) => Some(ScalarValue::Binary(b.clone())),
        _ => None,
    }
}

fn unwrap_union(val: &AvroValue) -> &AvroValue {
    match val {
        AvroValue::Union(_, inner) => unwrap_union(inner),
        other => other,
    }
}

fn record_to_map(fields: &[(String, AvroValue)]) -> HashMap<&str, &AvroValue> {
    fields.iter().map(|(k, v)| (k.as_str(), v)).collect()
}

fn get_string(map: &HashMap<&str, &AvroValue>, key: &str) -> exn::Result<String, IoError> {
    map.get(key)
        .and_then(|v| match unwrap_union(v) {
            AvroValue::String(s) => Some(s.clone()),
            _ => None,
        })
        .ok_or_else(|| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Missing string field '{key}'"
            )))
        })
}

fn get_bool(map: &HashMap<&str, &AvroValue>, key: &str) -> Option<bool> {
    map.get(key).and_then(|v| match unwrap_union(v) {
        AvroValue::Boolean(b) => Some(*b),
        _ => None,
    })
}

fn get_bytes(map: &HashMap<&str, &AvroValue>, key: &str) -> Option<Vec<u8>> {
    map.get(key).and_then(|v| match unwrap_union(v) {
        AvroValue::Bytes(b) => Some(b.clone()),
        _ => None,
    })
}

fn get_i32(map: &HashMap<&str, &AvroValue>, key: &str) -> Option<i32> {
    map.get(key).and_then(|v| match unwrap_union(v) {
        AvroValue::Int(i) => Some(*i),
        _ => None,
    })
}

fn get_i64(map: &HashMap<&str, &AvroValue>, key: &str) -> Option<i64> {
    map.get(key).and_then(|v| avro_to_i64(unwrap_union(v)))
}

#[cfg(test)]
mod lineage_tests {
    use super::*;
    #[test]
    fn optional_v1_manifest_list_counts_distinguish_zero_from_missing() {
        let schema = AvroSchema::parse_str(r#"{"name":"legacy","type":"record","fields":[{"name":"manifest_path","type":"string"},{"name":"added_rows_count","type":["null","long"]}]}"#).unwrap();
        let mut writer = AvroWriter::new(&schema, Vec::new()).unwrap();
        for count in [None, Some(0_i64), Some(12)] {
            writer
                .append_value(AvroValue::Record(vec![
                    (
                        "manifest_path".into(),
                        AvroValue::String("legacy.avro".into()),
                    ),
                    ("added_rows_count".into(), avro_opt(count, AvroValue::Long)),
                ]))
                .unwrap();
        }
        let entries = parse_manifest_list_reader(
            std::io::Cursor::new(writer.into_inner().unwrap()),
            "v1 fixture",
        )
        .unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|m| m.added_rows_count)
                .collect::<Vec<_>>(),
            [None, Some(0), Some(12)]
        );
        assert!(entries.iter().all(|m| m.existing_rows_count.is_none()));
    }

    #[test]
    fn inherited_ids_include_deleted_predecessors_and_skip_already_assigned_files() {
        let data = DataFileEntry {
            content: 0,
            file_path: String::new(),
            file_format: "PARQUET".into(),
            partition: Default::default(),
            record_count: 3,
            file_size_in_bytes: 0,
            column_sizes: Default::default(),
            value_counts: Default::default(),
            null_value_counts: Default::default(),
            lower_bounds: Default::default(),
            upper_bounds: Default::default(),
            split_offsets: vec![],
            equality_ids: vec![],
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };
        let mut entries =
            [(2, None), (0, Some(3)), (1, None), (0, None)].map(|(status, first_row_id)| {
                ManifestEntry {
                    status,
                    first_row_id,
                    snapshot_id: None,
                    sequence_number: None,
                    file_sequence_number: None,
                    data_file: data.clone(),
                }
            });
        resolve_file_row_ids(&mut entries, 0, Some(42)).unwrap();
        assert_eq!(
            entries.map(|e| e.first_row_id),
            [Some(42), Some(3), Some(45), Some(48)]
        );
    }
}

#[cfg(test)]
mod manifest_length_tests {
    use std::sync::Arc;

    use super::*;

    /// An object store holding one manifest at a fixed length.
    struct FixedStore {
        bytes: bytes::Bytes,
    }

    impl crate::ObjectStore for FixedStore {
        fn file_len<'a>(
            &'a self,
            _key: &'a str,
        ) -> crate::BoxFuture<'a, exn::Result<u64, IoError>> {
            let len = self.bytes.len() as u64;
            Box::pin(async move { Ok(len) })
        }

        fn get_range<'a>(
            &'a self,
            _key: &'a str,
            start: u64,
            len: usize,
        ) -> crate::BoxFuture<'a, exn::Result<bytes::Bytes, IoError>> {
            let bytes = self.bytes.clone();
            Box::pin(async move {
                let start = start as usize;
                let end = (start + len).min(bytes.len());
                if start > bytes.len() {
                    exn::bail!(IoError::transport("out of bounds"));
                }
                Ok(bytes.slice(start..end))
            })
        }
    }

    fn entry(length: i64) -> ManifestListEntry {
        ManifestListEntry {
            manifest_path: "manifest.avro".into(),
            manifest_length: length,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 0,
            min_sequence_number: 0,
            added_snapshot_id: 0,
            added_files_count: 0,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: Some(0),
            existing_rows_count: Some(0),
            deleted_rows_count: 0,
            partitions: None,
            first_row_id: None,
        }
    }

    fn read_with_stored_len(
        stored: usize,
        recorded: usize,
        counts: (i32, i32, i32),
    ) -> exn::Result<Vec<ManifestEntry>, IoError> {
        let mut list_entry = entry(recorded as i64);
        list_entry.added_files_count = counts.0;
        list_entry.existing_files_count = counts.1;
        list_entry.deleted_files_count = counts.2;
        let store: Arc<dyn crate::ObjectStore> = Arc::new(FixedStore {
            bytes: bytes::Bytes::from(vec![0u8; stored]),
        });
        read_snapshot_manifest_at(Some(&store), "manifest.avro", &list_entry, Some(recorded))
    }

    #[test]
    fn a_manifest_shorter_than_the_list_records_is_reported() {
        let error = read_with_stored_len(32, 64, (1, 0, 0)).unwrap_err();
        assert_eq!(
            error.code,
            goose_ir::ErrorCode::DataCorruption,
            "{}",
            error.message
        );
        assert!(
            error.message.contains("manifest list records 64"),
            "{}",
            error.message
        );
    }

    #[test]
    fn a_manifest_list_without_counts_reports_them_as_unstated() {
        // A v1 manifest list may omit the per-status file counts. A missing field must
        // read as "not stated" (-1), not as zero files, or every v1 table would look
        // truncated to the count check.
        let schema = AvroSchema::parse_str(
            r#"{
            "type": "record",
            "name": "manifest_file",
            "fields": [
                {"name": "manifest_path", "type": "string"},
                {"name": "manifest_length", "type": "long"},
                {"name": "partition_spec_id", "type": "int"}
            ]
        }"#,
        )
        .unwrap();
        let mut writer = AvroWriter::new(&schema, Vec::new()).unwrap();
        writer
            .append_value(apache_avro::types::Value::Record(vec![
                (
                    "manifest_path".into(),
                    apache_avro::types::Value::String("snap-1.avro".into()),
                ),
                (
                    "manifest_length".into(),
                    apache_avro::types::Value::Long(128),
                ),
                (
                    "partition_spec_id".into(),
                    apache_avro::types::Value::Int(0),
                ),
            ]))
            .unwrap();
        let bytes = writer.into_inner().unwrap();
        let dir = std::env::temp_dir().join(format!("goose_v1_list_{}", crate::new_run_id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("snap-1.avro");
        std::fs::write(&path, bytes).unwrap();
        let entries = read_manifest_list(&path).unwrap();
        assert_eq!(entries.len(), 1);
        let entry = &entries[0];
        assert_eq!(entry.manifest_length, 128);
        assert_eq!(entry.added_files_count, -1);
        assert_eq!(entry.existing_files_count, -1);
        assert_eq!(entry.deleted_files_count, -1);
        // And the count check is skipped for it instead of failing.
        check_manifest_entry_count("snap-1.avro", entry, &[]).unwrap();
    }

    #[test]
    fn a_truncated_manifest_is_reported_against_the_recorded_counts() {
        // A manifest cut at a stale length can still parse when the cut lands on a
        // block boundary, so the recorded counts — checked on every parsed manifest —
        // are what make it visible.
        let mut list_entry = entry(1024);
        list_entry.added_files_count = 2;
        let error = check_manifest_entry_count("manifest.avro", &list_entry, &[]).unwrap_err();
        assert_eq!(
            error.code,
            goose_ir::ErrorCode::DataCorruption,
            "{}",
            error.message
        );
        assert!(
            error
                .message
                .contains("has 0 entries, but the manifest list records 2"),
            "{}",
            error.message
        );
        // Matching counts are accepted, and an unknown count (-1) skips the check:
        // a v1 manifest list may carry no counts at all, which must not be read as
        // "zero files recorded".
        list_entry.added_files_count = 0;
        check_manifest_entry_count("manifest.avro", &list_entry, &[]).unwrap();
        list_entry.added_files_count = -1;
        list_entry.existing_files_count = -1;
        list_entry.deleted_files_count = -1;
        check_manifest_entry_count("manifest.avro", &list_entry, &[]).unwrap();
        // More entries than recorded does not mean data was lost.
        list_entry.added_files_count = 0;
        list_entry.existing_files_count = 0;
        list_entry.deleted_files_count = 0;
        check_manifest_entry_count("manifest.avro", &list_entry, &[]).unwrap();
    }
}
