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

use std::path::Path;
use std::sync::Arc;

use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use goose_ir::DataType;
use goose_ir::Schema;
use goose_vector::RowVector;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;

use crate::arrow_batch::arrow_field;
use crate::arrow_batch::to_record_batch;
use crate::error::IoError;
use crate::local_io::AdmittedFile;

pub(crate) fn storage_error(error: &parquet::errors::ParquetError) -> Option<IoError> {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = cause {
        if let Some(typed) = current
            .downcast_ref::<std::io::Error>()
            .and_then(|io| io.get_ref())
            .and_then(|e| e.downcast_ref::<IoError>())
        {
            return Some(typed.clone());
        }
        cause = current.source();
    }
    None
}

fn write_error(error: parquet::errors::ParquetError) -> IoError {
    storage_error(&error)
        .unwrap_or_else(|| IoError::internal(format!("Parquet write failed: {error}")))
}
enum StreamingTarget {
    File(ArrowWriter<AdmittedFile>),
    Memory(ArrowWriter<Vec<u8>>),
}

/// Streaming Parquet file writer that bounds memory by writing `RowVector` batches incrementally.
pub struct StreamingParquetWriter {
    arrow_schema: Arc<ArrowSchema>,
    writer: StreamingTarget,
}

impl StreamingParquetWriter {
    pub fn new(
        path: &Path,
        schema: &Schema,
        max_row_group_size: usize,
    ) -> exn::Result<Self, IoError> {
        Self::new_with_field_ids(path, schema, None, max_row_group_size)
    }

    pub fn new_in_memory(schema: &Schema, max_row_group_size: usize) -> exn::Result<Self, IoError> {
        let arrow_schema = Arc::new(to_arrow_schema_with_field_ids(schema, None)?);
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_row_count(Some(max_row_group_size.max(1)))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let writer = ArrowWriter::try_new(Vec::new(), Arc::clone(&arrow_schema), Some(props))
            .map_err(write_error)?;
        Ok(Self {
            arrow_schema,
            writer: StreamingTarget::Memory(writer),
        })
    }

    pub fn new_with_field_ids(
        path: &Path,
        schema: &Schema,
        field_ids: Option<&[i32]>,
        max_row_group_size: usize,
    ) -> exn::Result<Self, IoError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                IoError::internal(format!("Failed to create dir {}: {e}", parent.display()))
            })?;
        }
        let arrow_schema = Arc::new(to_arrow_schema_with_field_ids(schema, field_ids)?);
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_row_count(Some(max_row_group_size.max(1)))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();

        let file = AdmittedFile::create(path).map_err(|e| crate::local_access_error(path, e))?;
        let writer = ArrowWriter::try_new(file, Arc::clone(&arrow_schema), Some(props))
            .map_err(write_error)?;

        Ok(Self {
            arrow_schema,
            writer: StreamingTarget::File(writer),
        })
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        let compact = batch.compact();
        if compact.num_rows == 0 {
            return Ok(());
        }
        let rb = to_record_batch(&self.arrow_schema, &compact)?;
        match &mut self.writer {
            StreamingTarget::File(w) => w.write(&rb).map_err(write_error)?,
            StreamingTarget::Memory(w) => w.write(&rb).map_err(write_error)?,
        }
        Ok(())
    }

    pub fn finish(self) -> exn::Result<(), IoError> {
        match self.writer {
            StreamingTarget::File(w) => {
                w.close().map_err(write_error)?;
                Ok(())
            }
            StreamingTarget::Memory(w) => {
                w.into_inner().map_err(write_error)?;
                Ok(())
            }
        }
    }

    pub fn finish_to_bytes(self) -> exn::Result<Vec<u8>, IoError> {
        match self.writer {
            StreamingTarget::Memory(w) => w.into_inner().map_err(|e| {
                exn::Exn::new(IoError::internal(format!("ArrowWriter close error: {e}")))
            }),
            StreamingTarget::File(_) => Err(exn::Exn::new(IoError::internal(
                "finish_to_bytes requires an in-memory StreamingParquetWriter",
            ))),
        }
    }
}

/// Writes `RowVector` batches to a Parquet file using `ArrowWriter` (isolated to this file).
pub fn write_parquet_file(
    path: &Path,
    schema: &Schema,
    batches: &[RowVector],
    max_row_group_size: usize,
) -> exn::Result<(), IoError> {
    let mut writer = StreamingParquetWriter::new(path, schema, max_row_group_size)?;
    for batch in batches {
        writer.write_batch(batch)?;
    }
    writer.finish()
}

/// Writes `RowVector` batches to a Parquet file with explicit Iceberg `PARQUET:field_id`
/// metadata.
pub fn write_parquet_file_with_field_ids(
    path: &Path,
    schema: &Schema,
    field_ids: &[i32],
    batches: &[RowVector],
    max_row_group_size: usize,
) -> exn::Result<(), IoError> {
    let mut writer = StreamingParquetWriter::new_with_field_ids(
        path,
        schema,
        Some(field_ids),
        max_row_group_size,
    )?;
    for batch in batches {
        writer.write_batch(batch)?;
    }
    writer.finish()
}

pub(crate) fn to_arrow_schema_with_field_ids(
    schema: &Schema,
    field_ids: Option<&[i32]>,
) -> exn::Result<ArrowSchema, IoError> {
    if let Some(ids) = field_ids
        && ids.len() != schema.fields.len()
    {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet field_id count ({}) does not match schema length ({})",
            ids.len(),
            schema.fields.len()
        ))));
    }
    let fields: exn::Result<Vec<ArrowField>, IoError> = schema
        .fields
        .iter()
        .enumerate()
        .map(|(idx, f)| {
            if f.data_type == DataType::Null {
                exn::bail!(IoError::data_corruption(
                    "Cannot write Null data type to Parquet"
                ));
            }
            let mut field = arrow_field(f, "arrow.json");
            if let Some(ids) = field_ids {
                field
                    .metadata_mut()
                    .insert("PARQUET:field_id".to_owned(), ids[idx].to_string());
            }
            Ok(field)
        })
        .collect();
    Ok(ArrowSchema::new(fields?))
}
