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

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::parse_date32;

use super::StagedDataFile;
use crate::adaptive_encoder::ParquetEncodeReport;
use crate::error::IoError;
use crate::iceberg::writer::IcebergStagedFile;

pub(super) const HIVE_NULL_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

pub(super) fn scalar_to_partition_string(sv: &ScalarValue) -> Option<String> {
    match sv {
        ScalarValue::Null(_) => None,
        ScalarValue::Boolean(b) => Some(b.to_string()),
        ScalarValue::Int32(v) => Some(v.to_string()),
        ScalarValue::Int8(v) => Some(v.to_string()),
        ScalarValue::Int16(v) => Some(v.to_string()),
        ScalarValue::UInt8(v) => Some(v.to_string()),
        ScalarValue::UInt16(v) => Some(v.to_string()),
        ScalarValue::UInt32(v) => Some(v.to_string()),
        ScalarValue::UInt64(v) => Some(v.to_string()),
        ScalarValue::Binary(_) => Some(sv.to_string()),
        ScalarValue::Int64(v) => Some(v.to_string()),
        ScalarValue::Float32(v) => Some(v.to_string()),
        ScalarValue::Decimal128(..) => Some(sv.to_string()),
        ScalarValue::Float64(v) => Some(v.to_string()),
        ScalarValue::Utf8(s) => Some(s.clone()),
        ScalarValue::Date32(days) => {
            let (y, m, d) = goose_ir::civil_from_days(*days);
            Some(format!("{y:04}-{m:02}-{d:02}"))
        }
        ScalarValue::TimestampMicros(us) => Some(us.to_string()),
        ScalarValue::Variant(v) => Some(v.to_json_string()),
    }
}

pub(super) fn parse_partition_string_to_scalar(
    raw: &str,
    dt: &DataType,
) -> exn::Result<ScalarValue, IoError> {
    match dt {
        DataType::Boolean => raw.parse::<bool>().map(ScalarValue::Boolean).map_err(|_| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid boolean partition value '{raw}'"
            )))
        }),
        DataType::Int32 => raw.parse::<i32>().map(ScalarValue::Int32).map_err(|_| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid Int32 partition value '{raw}'"
            )))
        }),
        DataType::Int64 => raw.parse::<i64>().map(ScalarValue::Int64).map_err(|_| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid Int64 partition value '{raw}'"
            )))
        }),
        DataType::Float32 => raw.parse::<f32>().map(ScalarValue::Float32).map_err(|_| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid Float32 partition value '{raw}'"
            )))
        }),
        DataType::Decimal(p, s) => {
            goose_ir::decimal::parse(raw, *p, *s).map_err(|e| exn::Exn::new(IoError::from(e)))
        }
        DataType::Float64 => raw.parse::<f64>().map(ScalarValue::Float64).map_err(|_| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid Float64 partition value '{raw}'"
            )))
        }),
        DataType::Utf8 => Ok(ScalarValue::Utf8(raw.to_string())),
        DataType::Binary => raw
            .strip_prefix(r"\x")
            .ok_or_else(|| IoError::invalid_sql("Expected a hexadecimal binary partition value"))
            .and_then(|hex| goose_ir::types::decode_hex(hex).map_err(IoError::from))
            .map(ScalarValue::Binary)
            .map_err(Into::into),
        DataType::Int8 => raw.parse::<i8>().map(ScalarValue::Int8).map_err(|_| {
            IoError::invalid_sql(format!("Invalid Int8 partition value '{raw}'")).into()
        }),
        DataType::Int16 => raw.parse::<i16>().map(ScalarValue::Int16).map_err(|_| {
            IoError::invalid_sql(format!("Invalid Int16 partition value '{raw}'")).into()
        }),
        DataType::UInt8 => raw.parse::<u8>().map(ScalarValue::UInt8).map_err(|_| {
            IoError::invalid_sql(format!("Invalid UInt8 partition value '{raw}'")).into()
        }),
        DataType::UInt16 => raw.parse::<u16>().map(ScalarValue::UInt16).map_err(|_| {
            IoError::invalid_sql(format!("Invalid UInt16 partition value '{raw}'")).into()
        }),
        DataType::UInt32 => raw.parse::<u32>().map(ScalarValue::UInt32).map_err(|_| {
            IoError::invalid_sql(format!("Invalid UInt32 partition value '{raw}'")).into()
        }),
        DataType::UInt64 => raw.parse::<u64>().map(ScalarValue::UInt64).map_err(|_| {
            IoError::invalid_sql(format!("Invalid UInt64 partition value '{raw}'")).into()
        }),
        DataType::Date32 => parse_date32(raw)
            .map(ScalarValue::Date32)
            .or_else(|_| raw.parse::<i32>().map(ScalarValue::Date32))
            .map_err(|_| {
                exn::Exn::new(IoError::invalid_sql(format!(
                    "Invalid Date32 partition value '{raw}'"
                )))
            }),
        DataType::TimestampMicros => raw
            .parse::<i64>()
            .map(ScalarValue::TimestampMicros)
            .map_err(|_| {
                exn::Exn::new(IoError::invalid_sql(format!(
                    "Invalid TimestampMicros partition value '{raw}'"
                )))
            }),
        DataType::Variant => goose_ir::variant::parse_json(raw)
            .map(ScalarValue::Variant)
            .map_err(|e| {
                exn::Exn::new(IoError::invalid_sql(format!(
                    "Invalid Variant partition value '{raw}': {e}"
                )))
            }),
        DataType::Null => Ok(ScalarValue::Null(DataType::Null)),
    }
}

pub(super) fn escape_hive_partition_value(raw: &str) -> String {
    if raw == HIVE_NULL_PARTITION {
        // Keep the literal null-marker string distinct from a null partition.
        return format!("%5F{}", &raw[1..]);
    }
    escape_hive_component(raw)
}

pub(super) fn escape_hive_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub(super) fn format_hive_relative_path(
    partition_by: &[String],
    key: &[Option<String>],
    filename: String,
) -> (String, Vec<(String, Option<String>)>) {
    let mut partition_values = Vec::with_capacity(partition_by.len());
    let mut rel_parts = Vec::with_capacity(partition_by.len() + 1);
    for (col_name, val_opt) in partition_by.iter().zip(key.iter()) {
        let encoded_val = match val_opt {
            Some(v) => escape_hive_partition_value(v),
            None => HIVE_NULL_PARTITION.to_string(),
        };
        let encoded_name = escape_hive_component(col_name);
        rel_parts.push(format!("{encoded_name}={encoded_val}"));
        partition_values.push((col_name.clone(), val_opt.clone()));
    }
    rel_parts.push(filename);
    (rel_parts.join("/"), partition_values)
}

pub(super) fn staged_files_to_iceberg(
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
    remote_mode: bool,
) -> exn::Result<(Vec<IcebergStagedFile>, Vec<ParquetEncodeReport>, u64, u64), IoError> {
    let mut ice_staged = Vec::with_capacity(staged_files.len());
    let mut encode_reports = Vec::with_capacity(staged_files.len());
    let mut rows_written = 0u64;
    let mut bytes_written = 0u64;

    for sf in staged_files {
        let mut part_map = HashMap::with_capacity(sf.partition_values.len());
        for (col_name, val_opt) in &sf.partition_values {
            let col_idx = schema.index_of(col_name).ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Partition column '{col_name}' not found in schema"
                ))
            })?;
            let dt = &schema.field(col_idx).data_type;
            let typed_val = match val_opt {
                Some(raw) => Some(parse_partition_string_to_scalar(raw, dt)?),
                None => None,
            };
            part_map.insert(col_name.clone(), typed_val);
        }
        rows_written += sf.rows_written;
        bytes_written += sf.bytes_written;
        encode_reports.push(sf.encode_report);
        ice_staged.push(IcebergStagedFile {
            staged_path: sf.staged_path,
            relative_name: sf.relative_path,
            partition_values: part_map,
            rows_written: sf.rows_written,
            bytes_written: sf.bytes_written,
            remote_uri: if remote_mode { sf.remote_uri } else { None },
            precomputed_stats: if remote_mode {
                sf.iceberg_footer_stats
            } else {
                None
            },
        });
    }
    Ok((ice_staged, encode_reports, rows_written, bytes_written))
}
