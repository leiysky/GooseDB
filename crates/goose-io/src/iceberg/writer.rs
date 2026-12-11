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

//! Apache Iceberg table writes.
//!
//! [`IcebergTableWriter`] commits staged Parquet or `.goose` data files to local (`commit`) or
//! remote (`remote`) tables, creates empty tables (`create`), and writes complete tables from
//! in-memory batches (`batch`). A commit prepares the next table state from the current
//! metadata (`prepare`), resolves field IDs and evolves the schema and partition spec
//! (`schema`), builds the snapshot's manifests (`snapshot`) from Parquet footer or `.goose`
//! catalog statistics (`stats`), and publishes the new metadata file (`publish`). The table
//! property `write.format.default` selects the format of newly written data files; each
//! manifest entry records the format of its own file, so one snapshot may mix both.

mod batch;
mod commit;
mod create;
mod prepare;
mod publish;
mod remote;
mod schema;
mod snapshot;
mod stats;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::path::PathBuf;

use goose_ir::ScalarValue;

pub(crate) use self::publish::current_timestamp_ms;
pub(crate) use self::publish::load_existing_metadata_version;
pub(crate) use self::publish::move_file;
pub(crate) use self::publish::write_metadata_and_hint;
pub(crate) use self::publish::write_remote_metadata_and_hint;
pub(crate) use self::publish::CommitArtifacts;
pub(crate) use self::schema::iceberg_schema_for_write;
pub use self::schema::resolve_existing_iceberg_write_format;
pub(crate) use self::schema::resolve_iceberg_write_field_ids_location;
pub(crate) use self::schema::resolve_iceberg_write_layout_location;
pub(crate) use self::snapshot::compute_partition_summaries;
pub(crate) use self::stats::compute_data_file_stats;
pub(crate) use self::stats::compute_parquet_footer_stats_from_bytes;
pub(crate) use self::stats::goose_file_stats;
pub(crate) use self::stats::validate_precomputed_footer_stats;
pub use self::stats::ParquetFooterStats;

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

/// Pre-written data file staged for atomic commit into an Apache Iceberg snapshot. A
/// `relative_name` ending in `.goose` marks a `.goose` data file; any other name is Parquet.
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

/// Writes a local Apache Iceberg v2 or v3 table directory with data files,
/// Avro manifests, manifest list, TableMetadata JSON, `version-hint.text`,
/// and optional positional delete files (v2 Parquet) or Deletion Vectors (v3 Puffin/Roaring64).
pub struct IcebergTableWriter;
