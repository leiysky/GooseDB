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

//! Compact, self-contained, pre-pruned stage scan descriptors for shipping `Parquet`, `Iceberg`,
//! text, and custom scan splits directly inside `WireMessage::RunStage*` / `RunSinkStage*`
//! so workers execute with zero catalog state, zero manifest reads, and zero REST catalog calls.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::TableSource;
use goose_vector::WireGrantEntry;
use serde::Deserialize;
use serde::Serialize;

use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::format_spi::FormatRegistry;
use crate::format_spi::FormatStageContext;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::reader::TrackedFile;
use crate::iceberg::IcebergTableSource;
use crate::parquet_reader::ParquetTableSource;
use crate::text_source::TextFormat;
use crate::text_source::TextTableSource;

mod custom;

use custom::decode_custom_stage_scan;
pub use custom::encode_custom_stage_source;
pub use custom::encode_custom_stage_source_with_options;
use custom::CustomStageScan;

const STAGE_SCAN_FORMAT_VERSION: u8 = 1;
const BUILTIN_STAGE_SCAN: u8 = 0;
const CUSTOM_STAGE_SCAN: u8 = 1;
const STAGE_HEADER_LEN: usize = 3;

fn stage_scan_header(kind: u8, http: crate::HttpUrlPolicy) -> [u8; STAGE_HEADER_LEN] {
    let policy = match http {
        crate::HttpUrlPolicy::BlockMetadataAndLinkLocal => 0,
        crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback => 1,
    };
    [STAGE_SCAN_FORMAT_VERSION, kind, policy]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum WireDataType {
    Boolean,
    Int32,
    Int64,
    Float32,
    Float64,
    Utf8,
    Date32,
    TimestampMicros,
    Decimal(u8, i8),
    Variant,
    Null,
    Int8,
    Int16,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Binary,
}

impl From<&DataType> for WireDataType {
    fn from(dt: &DataType) -> Self {
        match dt {
            DataType::Boolean => Self::Boolean,
            DataType::Int32 => Self::Int32,
            DataType::Int64 => Self::Int64,
            DataType::Float32 => Self::Float32,
            DataType::Float64 => Self::Float64,
            DataType::Utf8 => Self::Utf8,
            DataType::Date32 => Self::Date32,
            DataType::TimestampMicros => Self::TimestampMicros,
            DataType::Decimal(p, s) => Self::Decimal(*p, *s),
            DataType::Variant => Self::Variant,
            DataType::Null => Self::Null,
            DataType::Int8 => Self::Int8,
            DataType::Int16 => Self::Int16,
            DataType::UInt8 => Self::UInt8,
            DataType::UInt16 => Self::UInt16,
            DataType::UInt32 => Self::UInt32,
            DataType::UInt64 => Self::UInt64,
            DataType::Binary => Self::Binary,
        }
    }
}

impl WireDataType {
    pub(crate) fn into_ir(self) -> exn::Result<DataType, IoError> {
        match self {
            Self::Boolean => Ok(DataType::Boolean),
            Self::Int32 => Ok(DataType::Int32),
            Self::Int64 => Ok(DataType::Int64),
            Self::Float32 => Ok(DataType::Float32),
            Self::Float64 => Ok(DataType::Float64),
            Self::Utf8 => Ok(DataType::Utf8),
            Self::Date32 => Ok(DataType::Date32),
            Self::TimestampMicros => Ok(DataType::TimestampMicros),
            Self::Decimal(p, s) => {
                goose_ir::decimal::decimal_type(p.into(), s.into()).map_err(|e| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Invalid decimal type in stage scan: {e}"
                    )))
                })
            }
            Self::Variant => Ok(DataType::Variant),
            Self::Null => Ok(DataType::Null),
            Self::Int8 => Ok(DataType::Int8),
            Self::Int16 => Ok(DataType::Int16),
            Self::UInt8 => Ok(DataType::UInt8),
            Self::UInt16 => Ok(DataType::UInt16),
            Self::UInt32 => Ok(DataType::UInt32),
            Self::UInt64 => Ok(DataType::UInt64),
            Self::Binary => Ok(DataType::Binary),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WireField {
    pub(crate) name: String,
    pub(crate) data_type: WireDataType,
    pub(crate) nullable: bool,
}

impl From<&Field> for WireField {
    fn from(f: &Field) -> Self {
        Self {
            name: f.name.clone(),
            data_type: WireDataType::from(&f.data_type),
            nullable: f.nullable,
        }
    }
}

impl WireField {
    pub(crate) fn into_ir(self) -> exn::Result<Field, IoError> {
        Ok(Field::new(
            self.name,
            self.data_type.into_ir()?,
            self.nullable,
        ))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WireSchema {
    pub(crate) fields: Vec<WireField>,
}

impl From<&Schema> for WireSchema {
    fn from(s: &Schema) -> Self {
        Self {
            fields: s.fields.iter().map(WireField::from).collect(),
        }
    }
}

impl WireSchema {
    pub(crate) fn into_ir(self) -> exn::Result<Schema, IoError> {
        let mut fields = Vec::with_capacity(self.fields.len());
        for f in self.fields {
            fields.push(f.into_ir()?);
        }
        Ok(Schema::new(fields))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum WireScalar {
    Null(WireDataType),
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Float32(u32),
    Float64(u64),
    Utf8(String),
    Date32(i32),
    TimestampMicros(i64),
    Decimal128(i128, u8, i8),
    Variant(Vec<u8>),
    Int8(i8),
    Int16(i16),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Binary(Vec<u8>),
}

impl From<&ScalarValue> for WireScalar {
    fn from(sv: &ScalarValue) -> Self {
        match sv {
            ScalarValue::Null(dt) => Self::Null(WireDataType::from(dt)),
            ScalarValue::Boolean(v) => Self::Boolean(*v),
            ScalarValue::Int32(v) => Self::Int32(*v),
            ScalarValue::Int8(v) => Self::Int8(*v),
            ScalarValue::Int16(v) => Self::Int16(*v),
            ScalarValue::UInt8(v) => Self::UInt8(*v),
            ScalarValue::UInt16(v) => Self::UInt16(*v),
            ScalarValue::UInt32(v) => Self::UInt32(*v),
            ScalarValue::UInt64(v) => Self::UInt64(*v),
            ScalarValue::Binary(v) => Self::Binary(v.clone()),
            ScalarValue::Int64(v) => Self::Int64(*v),
            ScalarValue::Float32(v) => Self::Float32(v.to_bits()),
            ScalarValue::Float64(v) => Self::Float64(v.to_bits()),
            ScalarValue::Utf8(s) => Self::Utf8(s.clone()),
            ScalarValue::Date32(v) => Self::Date32(*v),
            ScalarValue::TimestampMicros(v) => Self::TimestampMicros(*v),
            ScalarValue::Decimal128(v, p, s) => Self::Decimal128(*v, *p, *s),
            ScalarValue::Variant(v) => Self::Variant(v.as_bytes().to_vec()),
        }
    }
}

impl WireScalar {
    pub(crate) fn into_ir(self) -> exn::Result<ScalarValue, IoError> {
        Ok(match self {
            Self::Null(dt) => ScalarValue::Null(dt.into_ir()?),
            Self::Boolean(v) => ScalarValue::Boolean(v),
            Self::Int32(v) => ScalarValue::Int32(v),
            Self::Int8(v) => ScalarValue::Int8(v),
            Self::Int16(v) => ScalarValue::Int16(v),
            Self::UInt8(v) => ScalarValue::UInt8(v),
            Self::UInt16(v) => ScalarValue::UInt16(v),
            Self::UInt32(v) => ScalarValue::UInt32(v),
            Self::UInt64(v) => ScalarValue::UInt64(v),
            Self::Binary(v) => ScalarValue::Binary(v),

            Self::Int64(v) => ScalarValue::Int64(v),
            Self::Float32(bits) => ScalarValue::Float32(f32::from_bits(bits)),
            Self::Float64(bits) => ScalarValue::Float64(f64::from_bits(bits)),
            Self::Utf8(s) => ScalarValue::Utf8(s),
            Self::Date32(v) => ScalarValue::Date32(v),
            Self::TimestampMicros(v) => ScalarValue::TimestampMicros(v),
            Self::Decimal128(v, p, s) => {
                let _ = goose_ir::decimal::decimal_type(p.into(), s.into()).map_err(|e| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Invalid decimal scalar in stage scan: {e}"
                    )))
                })?;
                ScalarValue::Decimal128(v, p, s)
            }
            Self::Variant(bytes) => {
                let val = goose_ir::VariantValue::from_bytes(&bytes).map_err(|e| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Invalid variant scalar in stage scan: {e}"
                    )))
                })?;
                val.as_ref().validate_deep().map_err(|e| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Corrupt variant scalar in stage scan: {e}"
                    )))
                })?;
                ScalarValue::Variant(val)
            }
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ParquetStageFile {
    pub(crate) key: String,
    pub(crate) hive_values: Vec<WireScalar>,
    pub(crate) file_size: Option<u64>,
    #[serde(default)]
    pub(crate) file_rows: Option<u64>,
    pub(crate) footer_blob_idx: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ParquetStageScan {
    #[serde(default)]
    pub(crate) hidden_virtual_cols: usize,
    pub(crate) physical_schema: WireSchema,
    pub(crate) hive_fields: Vec<WireField>,
    pub(crate) files: Vec<ParquetStageFile>,
    #[serde(default)]
    pub(crate) pre_pruned_files: usize,
    #[serde(default)]
    pub(crate) fallback_rows_per_file: u64,
    #[serde(default)]
    pub(crate) fallback_bytes_per_file: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WireDataFileEntry {
    pub(crate) content: i32,
    pub(crate) file_path: String,
    pub(crate) file_format: String,
    pub(crate) partition: Vec<(String, Option<WireScalar>)>,
    pub(crate) record_count: i64,
    pub(crate) file_size_in_bytes: i64,
    // Each worker receives every surviving entry, so empty metrics are omitted; a decoded
    // entry without one has none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) column_sizes: Vec<(i32, i64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) value_counts: Vec<(i32, i64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) null_value_counts: Vec<(i32, i64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) lower_bounds: Vec<(i32, Vec<u8>)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) upper_bounds: Vec<(i32, Vec<u8>)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) split_offsets: Vec<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) equality_ids: Vec<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) referenced_data_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) content_offset: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) content_size_in_bytes: Option<i64>,
}

impl From<&DataFileEntry> for WireDataFileEntry {
    fn from(df: &DataFileEntry) -> Self {
        let mut partition: Vec<(String, Option<WireScalar>)> = df
            .partition
            .iter()
            .map(|(k, v)| (k.clone(), v.as_ref().map(WireScalar::from)))
            .collect();
        partition.sort_by(|a, b| a.0.cmp(&b.0));
        let mut column_sizes: Vec<(i32, i64)> =
            df.column_sizes.iter().map(|(&k, &v)| (k, v)).collect();
        column_sizes.sort_by_key(|(k, _)| *k);
        let mut value_counts: Vec<(i32, i64)> =
            df.value_counts.iter().map(|(&k, &v)| (k, v)).collect();
        value_counts.sort_by_key(|(k, _)| *k);
        let mut null_value_counts: Vec<(i32, i64)> =
            df.null_value_counts.iter().map(|(&k, &v)| (k, v)).collect();
        null_value_counts.sort_by_key(|(k, _)| *k);
        let mut lower_bounds: Vec<(i32, Vec<u8>)> = df
            .lower_bounds
            .iter()
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        lower_bounds.sort_by_key(|(k, _)| *k);
        let mut upper_bounds: Vec<(i32, Vec<u8>)> = df
            .upper_bounds
            .iter()
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        upper_bounds.sort_by_key(|(k, _)| *k);
        Self {
            content: df.content,
            file_path: df.file_path.clone(),
            file_format: df.file_format.clone(),
            partition,
            record_count: df.record_count,
            file_size_in_bytes: df.file_size_in_bytes,
            column_sizes,
            value_counts,
            null_value_counts,
            lower_bounds,
            upper_bounds,
            split_offsets: df.split_offsets.clone(),
            equality_ids: df.equality_ids.clone(),
            referenced_data_file: df.referenced_data_file.clone(),
            content_offset: df.content_offset,
            content_size_in_bytes: df.content_size_in_bytes,
        }
    }
}

impl WireDataFileEntry {
    pub(crate) fn into_entry(self) -> exn::Result<DataFileEntry, IoError> {
        let mut partition = HashMap::with_capacity(self.partition.len());
        for (k, v) in self.partition {
            let decoded = match v {
                Some(ws) => Some(ws.into_ir()?),
                None => None,
            };
            partition.insert(k, decoded);
        }
        Ok(DataFileEntry {
            content: self.content,
            file_path: self.file_path,
            file_format: self.file_format,
            partition,
            record_count: self.record_count,
            file_size_in_bytes: self.file_size_in_bytes,
            column_sizes: self.column_sizes.into_iter().collect(),
            value_counts: self.value_counts.into_iter().collect(),
            null_value_counts: self.null_value_counts.into_iter().collect(),
            lower_bounds: self.lower_bounds.into_iter().collect(),
            upper_bounds: self.upper_bounds.into_iter().collect(),
            split_offsets: self.split_offsets,
            equality_ids: self.equality_ids,
            referenced_data_file: self.referenced_data_file,
            content_offset: self.content_offset,
            content_size_in_bytes: self.content_size_in_bytes,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WireTrackedFile {
    pub(crate) file: WireDataFileEntry,
    pub(crate) spec_id: i32,
    pub(crate) sequence_number: i64,
    pub(crate) legacy_mixed_manifest: bool,
}

impl From<&TrackedFile> for WireTrackedFile {
    fn from(tf: &TrackedFile) -> Self {
        Self {
            file: WireDataFileEntry::from(&tf.file),
            spec_id: tf.spec_id,
            sequence_number: tf.sequence_number,
            legacy_mixed_manifest: tf.legacy_mixed_manifest,
        }
    }
}

impl WireTrackedFile {
    pub(crate) fn into_tracked(self) -> exn::Result<TrackedFile, IoError> {
        Ok(TrackedFile {
            file: self.file.into_entry()?,
            spec_id: self.spec_id,
            sequence_number: self.sequence_number,
            legacy_mixed_manifest: self.legacy_mixed_manifest,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct IcebergStageDataEntry {
    pub(crate) tracked: WireTrackedFile,
    pub(crate) first_row_id: Option<i64>,
    pub(crate) sequence_number: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct IcebergStageScan {
    pub(crate) table_dir: String,
    pub(crate) table_location: String,
    pub(crate) format_version: i32,
    pub(crate) current_snapshot_id: Option<i64>,
    pub(crate) next_row_id: Option<i64>,
    pub(crate) ice_fields: Vec<IcebergField>,
    pub(crate) all_schemas: Vec<IcebergSchema>,
    pub(crate) name_mapping: Vec<(String, i32)>,
    pub(crate) default_spec_id: i32,
    pub(crate) partition_specs: Vec<(i32, PartitionSpec)>,
    pub(crate) surviving_data: Vec<IcebergStageDataEntry>,
    pub(crate) applicable_pos_deletes: Vec<WireTrackedFile>,
    pub(crate) applicable_eq_deletes: Vec<WireTrackedFile>,
    #[serde(default)]
    pub(crate) pre_pruned_files: usize,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) enum WireTextFormat {
    Csv,
    Tsv,
    Jsonl,
}

impl From<TextFormat> for WireTextFormat {
    fn from(f: TextFormat) -> Self {
        match f {
            TextFormat::Csv => Self::Csv,
            TextFormat::Tsv => Self::Tsv,
            TextFormat::Jsonl => Self::Jsonl,
        }
    }
}

impl From<WireTextFormat> for TextFormat {
    fn from(f: WireTextFormat) -> Self {
        match f {
            WireTextFormat::Csv => Self::Csv,
            WireTextFormat::Tsv => Self::Tsv,
            WireTextFormat::Jsonl => Self::Jsonl,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TextStageFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) json_document: Option<bool>,
    #[serde(default)]
    pub(crate) compression: Option<crate::TextCompression>,
    pub(crate) key: String,
    pub(crate) file_len: Option<u64>,
    pub(crate) csv_stripes: Option<Vec<(u64, u64)>>,
    pub(crate) hive_values: Vec<WireScalar>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TextStageScan {
    #[serde(default)]
    pub(crate) hidden_virtual_cols: usize,
    #[serde(default)]
    pub(crate) options: crate::TextScanOptions,
    pub(crate) format: WireTextFormat,
    pub(crate) physical_schema: WireSchema,
    pub(crate) hive_fields: Vec<WireField>,
    pub(crate) stripe_bytes: u64,
    pub(crate) files: Vec<TextStageFile>,
    #[serde(default)]
    pub(crate) pre_pruned_files: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) enum IoStageScanPayload {
    Parquet(ParquetStageScan),
    Iceberg(IcebergStageScan),
    Text(TextStageScan),
    Goose(crate::goose_db::GooseStageScan),
    Range(crate::range_source::RangeStageScan),
    Sample(crate::sample::SampleStageScan),
    SampleMetadata(crate::sample::SampleMetadataStageScan),
    // Custom driver descriptors use dedicated bounded binary tags only.
    #[serde(skip)]
    Custom(CustomStageScan),
}

pub(crate) fn without_hidden_virtual(
    schema: &Schema,
    virtual_cols: usize,
    hidden_cols: usize,
) -> exn::Result<Option<Schema>, IoError> {
    if hidden_cols > virtual_cols || hidden_cols > schema.len() {
        exn::bail!(IoError::data_corruption(
            "Invalid hidden column count in scan descriptor"
        ));
    }
    Ok(
        (hidden_cols > 0)
            .then(|| Schema::new(schema.fields[..schema.len() - hidden_cols].to_vec())),
    )
}

pub(crate) fn encode_io_stage_scan(
    payload: &IoStageScanPayload,
    footer_blobs: &[Bytes],
    http_policy: crate::HttpUrlPolicy,
) -> exn::Result<Vec<u8>, IoError> {
    let json = serde_json::to_vec(payload).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to serialize stage scan descriptor: {e}"
        )))
    })?;
    let extra: usize = footer_blobs.iter().map(|b| 4 + b.len()).sum();
    let mut out = Vec::with_capacity(STAGE_HEADER_LEN + 4 + json.len() + 4 + extra);
    out.extend_from_slice(&stage_scan_header(BUILTIN_STAGE_SCAN, http_policy));
    let json_len = u32::try_from(json.len())
        .map_err(|_| IoError::overflow("Stage scan JSON exceeds 4 GiB wire limit"))?;
    out.extend_from_slice(&json_len.to_le_bytes());
    out.extend_from_slice(&json);
    let blob_count = u32::try_from(footer_blobs.len())
        .map_err(|_| IoError::overflow("Stage scan footer blob count exceeds wire limit"))?;
    out.extend_from_slice(&blob_count.to_le_bytes());
    for blob in footer_blobs {
        let blen = u32::try_from(blob.len())
            .map_err(|_| IoError::overflow("Parquet footer blob exceeds wire limit"))?;
        out.extend_from_slice(&blen.to_le_bytes());
        out.extend_from_slice(blob);
    }
    Ok(out)
}

pub(crate) fn decode_io_stage_scan(
    bytes: &[u8],
) -> exn::Result<(IoStageScanPayload, Vec<Bytes>, crate::HttpUrlPolicy), IoError> {
    let Some((&[version, kind, policy], bytes)) = bytes.split_first_chunk::<STAGE_HEADER_LEN>()
    else {
        exn::bail!(IoError::data_corruption("Truncated stage scan header"));
    };
    if version != STAGE_SCAN_FORMAT_VERSION {
        exn::bail!(IoError::data_corruption(format!(
            "Unsupported stage scan format version {version}"
        )));
    }
    let http_policy = match policy {
        0 => crate::HttpUrlPolicy::BlockMetadataAndLinkLocal,
        1 => crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback,
        _ => exn::bail!(IoError::data_corruption("Invalid stage scan HTTP policy")),
    };
    match kind {
        CUSTOM_STAGE_SCAN => {
            let (scan, blobs) = decode_custom_stage_scan(bytes)?;
            return Ok((IoStageScanPayload::Custom(scan), blobs, http_policy));
        }
        BUILTIN_STAGE_SCAN => {}
        _ => exn::bail!(IoError::data_corruption("Invalid stage scan kind")),
    }
    if bytes.len() < 8 {
        exn::bail!(IoError::data_corruption("Truncated stage scan payload"));
    }
    let json_len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let json_end = 4usize
        .checked_add(json_len)
        .filter(|&end| end + 4 <= bytes.len())
        .ok_or_else(|| IoError::data_corruption("Truncated stage scan JSON payload"))?;
    let payload: IoStageScanPayload = serde_json::from_slice(&bytes[4..json_end]).map_err(|e| {
        exn::Exn::new(IoError::data_corruption(format!(
            "Invalid stage scan JSON payload: {e}"
        )))
    })?;
    let blob_count = u32::from_le_bytes(bytes[json_end..json_end + 4].try_into().unwrap()) as usize;
    let mut pos = json_end + 4;
    if blob_count > (bytes.len() - pos) / 4 {
        exn::bail!(IoError::data_corruption("Invalid stage scan footer count"));
    }
    let mut blobs = Vec::with_capacity(blob_count);
    for _ in 0..blob_count {
        if pos + 4 > bytes.len() {
            exn::bail!(IoError::data_corruption(
                "Truncated stage scan footer length"
            ));
        }
        let blen = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        let end = pos
            .checked_add(blen)
            .filter(|&e| e <= bytes.len())
            .ok_or_else(|| IoError::data_corruption("Truncated stage scan footer bytes"))?;
        blobs.push(Bytes::copy_from_slice(&bytes[pos..end]));
        pos = end;
    }
    Ok((payload, blobs, http_policy))
}

/// Decodes a self-contained `goose-io` stage scan payload into a live worker [`TableSource`]
/// without reading any catalog state, Iceberg metadata/manifests, or remote REST endpoints.
pub fn decode_stage_source(
    name: &str,
    schema: &Schema,
    payload: &[u8],
    credentials: Vec<WireGrantEntry>,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    decode_stage_source_with_registry(
        name,
        schema,
        payload,
        credentials,
        None,
        &StorageCredentials::default(),
    )
}

pub(crate) fn decode_stage_source_with_registry(
    name: &str,
    schema: &Schema,
    payload: &[u8],
    credentials: Vec<WireGrantEntry>,
    registry: Option<&FormatRegistry>,
    provider_credentials: &StorageCredentials,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    let (decoded, footer_blobs, http) = decode_io_stage_scan(payload)?;
    let is_custom = matches!(decoded, IoStageScanPayload::Custom(_));
    let mut policy = provider_credentials.location_policy().clone();
    if http == crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback {
        policy.http = http;
    }
    let creds = if is_custom && credentials.is_empty() {
        provider_credentials.clone()
    } else {
        StorageCredentials::from_wire_entries(credentials)?
    };
    let creds = creds.with_location_policy(policy);
    match decoded {
        IoStageScanPayload::Range(scan) => {
            let src = crate::RangeTableSource::from_stage(name, scan)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Sample(scan) => {
            Ok(Arc::new(crate::SampleTableSource::from_stage(name, scan)?))
        }
        IoStageScanPayload::SampleMetadata(scan) => Ok(Arc::new(
            crate::SampleMetadataSource::from_stage(name, scan),
        )),
        IoStageScanPayload::Goose(scan) => {
            let src = crate::GooseTableSource::from_stage(name, schema, scan, creds)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Parquet(scan) => Ok(ParquetTableSource::from_stage_scan(
            name,
            scan,
            &footer_blobs,
            creds,
        )?),
        IoStageScanPayload::Iceberg(scan) => {
            let src = IcebergTableSource::from_stage_scan(name, schema.clone(), scan, creds)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Text(scan) => {
            let src = TextTableSource::from_stage_scan(name, scan, creds)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Custom(scan) => {
            if let Some(location) = scan.location.as_deref() {
                creds.location_policy().check_read_path(location)?;
            }
            let driver = registry
                .and_then(|registry| registry.get(&scan.driver))
                .or_else(|| {
                    crate::IoGlobalContext::current()
                        .format_registry()
                        .get(&scan.driver)
                })
                .ok_or_else(|| {
                    IoError::invalid_sql(format!("Unknown custom stage format {}", scan.driver))
                })?;
            let context = FormatStageContext::new(
                name,
                schema,
                scan.location.as_deref(),
                &scan.options,
                &footer_blobs,
                &creds,
            );
            driver.decode_stage_source(&scan.payload, &context)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_ir::ErrorCode;
    use goose_ir::GlobalContext;
    use goose_vector::WorkerStorageProvider;

    use super::*;
    use crate::format_spi::FormatDriver;
    use crate::format_spi::FormatOpenContext;
    use crate::HttpUrlPolicy;
    use crate::IoStorageProvider;
    use crate::LocationPolicy;

    #[derive(Debug)]
    struct TestDriver(AtomicUsize);

    impl FormatDriver for TestDriver {
        fn name(&self) -> &str {
            "test_source"
        }

        fn extensions(&self) -> &[&str] {
            &[]
        }

        fn open_table(
            &self,
            _ctx: &FormatOpenContext<'_>,
        ) -> exn::Result<Arc<dyn TableSource>, IoError> {
            exn::bail!(IoError::internal("Test driver requires a stage descriptor"));
        }

        fn decode_stage_source(
            &self,
            payload: &[u8],
            ctx: &FormatStageContext<'_>,
        ) -> exn::Result<Arc<dyn TableSource>, IoError> {
            assert_eq!(payload, b"test plan");
            assert_eq!(ctx.name, "scan");
            assert_eq!(ctx.schema.len(), 0);
            self.0.fetch_add(1, Ordering::Relaxed);
            exn::bail!(IoError::new(ErrorCode::Cancelled, "Reached test driver"));
        }
    }

    #[test]
    fn stage_decode_enforces_worker_policy_before_calling_driver_and_prefers_worker_registry() {
        let host = GlobalContext::isolated().build();
        let _scope = host.enter();
        let global = Arc::new(TestDriver(AtomicUsize::new(0)));
        crate::IoGlobalContext::current()
            .format_registry()
            .register(global.clone())
            .unwrap();
        let local = Arc::new(TestDriver(AtomicUsize::new(0)));
        let registry = Arc::new(FormatRegistry::default());
        registry.register(local.clone()).unwrap();
        let root = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(crate::new_run_id());
        let creds = StorageCredentials::default()
            .with_location_policy(LocationPolicy::confined(vec![root.clone()]));
        let provider =
            IoStorageProvider::with_credentials(creds.clone()).with_format_registry(registry);
        let fallback_provider = IoStorageProvider::with_credentials(creds);
        let schema = Schema::new(vec![]);
        let blocked_path = std::env::temp_dir().join(crate::new_run_id());
        for denied in [
            "http://127.0.0.1/forbidden",
            "http://169.254.169.254/forbidden",
            blocked_path.to_str().unwrap(),
        ] {
            let wire = encode_custom_stage_source(
                "test_source",
                Some(denied),
                b"test plan",
                HttpUrlPolicy::default(),
            )
            .unwrap();
            let result = provider.decode_stage_source("scan", &schema, &wire, vec![]);
            assert_eq!(result.err().unwrap().code, ErrorCode::AccessDenied);
        }
        let wire = encode_custom_stage_source(
            "test_source",
            Some(root.join("allowed").to_str().unwrap()),
            b"test plan",
            HttpUrlPolicy::default(),
        )
        .unwrap();
        assert_eq!(local.0.load(Ordering::Relaxed), 0);
        assert_eq!(global.0.load(Ordering::Relaxed), 0);
        let result = provider.decode_stage_source("scan", &schema, &wire, vec![]);
        assert_eq!(result.err().unwrap().code, ErrorCode::Cancelled);
        assert_eq!(local.0.load(Ordering::Relaxed), 1);
        assert_eq!(global.0.load(Ordering::Relaxed), 0);
        let result = fallback_provider.decode_stage_source("scan", &schema, &wire, vec![]);
        assert_eq!(result.err().unwrap().code, ErrorCode::Cancelled);
        assert_eq!(global.0.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn version_one_stage_scans_roundtrip_the_http_policy() {
        let json = br#"{"Range":{"start":0,"stop":3,"step":1,"unit":null,"inclusive":false}}"#;
        let scan = serde_json::from_slice::<IoStageScanPayload>(json).unwrap();
        for (http, tag) in [
            (HttpUrlPolicy::BlockMetadataAndLinkLocal, 0),
            (HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback, 1),
        ] {
            let mut expected = vec![1, 0, tag];
            expected.extend_from_slice(&(json.len() as u32).to_le_bytes());
            expected.extend_from_slice(json);
            expected.extend_from_slice(&0_u32.to_le_bytes());
            let encoded = encode_io_stage_scan(&scan, &[], http).unwrap();
            assert_eq!(encoded, expected);
            let (payload, blobs, policy) = decode_io_stage_scan(&encoded).unwrap();
            assert!(matches!(payload, IoStageScanPayload::Range(_)));
            assert!(blobs.is_empty());
            assert_eq!(policy, http);
        }
    }

    /// Empty file metrics are left out of the descriptor, and a descriptor that lists them
    /// decodes to the same entry.
    #[test]
    fn iceberg_data_entries_omit_empty_metrics() {
        let entry = WireDataFileEntry {
            content: 0,
            file_path: "s3://warehouse/t/data/a.parquet".into(),
            file_format: "PARQUET".into(),
            partition: vec![],
            record_count: 10,
            file_size_in_bytes: 4096,
            column_sizes: vec![],
            value_counts: vec![],
            null_value_counts: vec![],
            lower_bounds: vec![(1, vec![0, 1])],
            upper_bounds: vec![],
            split_offsets: vec![],
            equality_ids: vec![],
            referenced_data_file: None,
            content_offset: None,
            content_size_in_bytes: None,
        };
        let json = serde_json::to_string(&entry).unwrap();
        assert_eq!(
            json,
            r#"{"content":0,"file_path":"s3://warehouse/t/data/a.parquet","file_format":"PARQUET","partition":[],"record_count":10,"file_size_in_bytes":4096,"lower_bounds":[[1,[0,1]]]}"#
        );
        let full = r#"{"content":0,"file_path":"s3://warehouse/t/data/a.parquet","file_format":"PARQUET","partition":[],"record_count":10,"file_size_in_bytes":4096,"column_sizes":[],"value_counts":[],"null_value_counts":[],"lower_bounds":[[1,[0,1]]],"upper_bounds":[],"split_offsets":[],"equality_ids":[],"referenced_data_file":null,"content_offset":null,"content_size_in_bytes":null}"#;
        for encoded in [json.as_str(), full] {
            let decoded: WireDataFileEntry = serde_json::from_str(encoded).unwrap();
            assert_eq!(serde_json::to_string(&decoded).unwrap(), json);
        }
    }
}
