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

//! Publication rules for single files and directories of independently encoded parts.

use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::Schema;

use super::discover_parquet_files;
use super::lock::commit_local_dir_atomic;
use super::lock::commit_local_single_file;
use super::lock::commit_remote_dataset_files;
use super::lock::commit_remote_single_file;
use super::lock::dir_is_empty;
use super::lock::validate_local_dir_overwrite_target;
use super::lock::RemoteDatasetCommit;
use super::lock::RemoteSingleFileCommit;
use super::text_sink_matches_extension;
use super::SinkCommitSummary;
use super::SinkConfig;
use super::SinkFormat;
use super::SinkWriteMode;
use super::StagedDataFile;
use super::TextPartWriter;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::adaptive_encoder::ParquetEncodeReport;
use crate::iceberg::metadata::is_iceberg_table_dir;
use crate::object_store::ObjectStore;
use crate::opendal_store::redact_uri;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::IoError;
use crate::ParquetTableSource;
use crate::TableSource;

fn existing_keys(
    config: &SinkConfig,
    store: &OpenDalObjectStore,
    target: &str,
) -> exn::Result<Vec<String>, IoError> {
    let st = store.clone();
    let target_c = target.to_owned();
    let entries = if config.format == SinkFormat::Parquet {
        crate::run_io(async move { st.list_parquet_keys(&target_c).await })
    } else {
        crate::run_io(async move { st.list_entries(&target_c, true).await }).map(|entries| {
            entries
                .into_iter()
                .filter(|e| !e.is_dir && text_sink_matches_extension(&e.uri, config.format))
                .map(|e| e.uri)
                .collect()
        })
    };
    match entries {
        Err(e) if e.code == ErrorCode::TableNotFound => Ok(Vec::new()),
        other => other,
    }
}

fn validate_existing(
    config: &SinkConfig,
    target: &str,
    keys: &[String],
    schema: &Schema,
) -> exn::Result<(), IoError> {
    if keys.is_empty() {
        return Ok(());
    }
    let parquet = config.format == SinkFormat::Parquet;
    if config.write_mode == SinkWriteMode::ErrorIfExists {
        let kind = if parquet { "Parquet" } else { "output" };
        exn::bail!(IoError::cas_conflict(format!(
            "Target remote path '{}' already contains {kind} files",
            redact_uri(target)
        )));
    }
    if parquet && config.write_mode == SinkWriteMode::Append {
        // The parts of a dataset share one layout, so one footer checks it. Opening every
        // part would read one footer per existing file.
        let sample = keys
            .iter()
            .max()
            .expect("existing keys are not empty")
            .clone();
        let source = ParquetTableSource::open_locations(
            "sink_append",
            vec![sample],
            config.credentials.clone(),
        )?;
        if !source.schema().same_layout(schema) {
            exn::bail!(IoError::data_corruption(
                "Parquet APPEND schema does not match the existing remote dataset"
            ));
        }
    }
    Ok(())
}

pub(super) fn prepare_remote(
    config: &SinkConfig,
    schema: &Schema,
    store: &OpenDalObjectStore,
    target: &str,
) -> exn::Result<(), IoError> {
    let parquet = config.format == SinkFormat::Parquet;
    if config.is_single_file_target() {
        if config.write_mode == SinkWriteMode::Append {
            let ext = config.part_file_extension();
            let hint = if parquet { " or Iceberg format" } else { "" };
            exn::bail!(IoError::data_corruption(format!(
                "Cannot APPEND to a single .{ext} file; use a directory target{hint}"
            )));
        }
        if config.write_mode == SinkWriteMode::ErrorIfExists && {
            let st = store.clone();
            let t = target.to_owned();
            crate::run_io(async move { st.file_len(&t).await }).is_ok()
        } {
            let label = if parquet { "Parquet file" } else { "file" };
            exn::bail!(IoError::cas_conflict(format!(
                "Target remote {label} already exists: '{}'",
                redact_uri(target)
            )));
        }
    } else if parquet || config.write_mode == SinkWriteMode::ErrorIfExists {
        validate_existing(
            config,
            target,
            &existing_keys(config, store, target)?,
            schema,
        )?;
    }
    Ok(())
}

fn empty_append(config: &SinkConfig, target_path: PathBuf) -> SinkCommitSummary {
    SinkCommitSummary {
        target_path,
        format: config.format,
        custom_driver: None,
        write_mode: config.write_mode,
        rows_written: 0,
        files_written: 0,
        bytes_written: 0,
        output_files: Vec::new(),
        snapshot_id: None,
        format_version: None,
        encode_reports: Vec::new(),
    }
}

pub(super) fn commit_remote(
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let canonical = crate::canonicalize_remote_uri(target_location)?;
    let target_location = canonical.as_str();
    let store = Arc::new(OpenDalObjectStore::from_uri(
        target_location,
        config.credentials.clone(),
    )?);
    let trimmed = target_location.trim_end_matches('/');
    let mut remote_artifacts = RemoteCommitArtifacts::new(Arc::clone(&store));
    let mut preuploaded = BTreeSet::new();
    for uri in staged_files.iter().filter_map(|f| f.remote_uri.as_ref()) {
        preuploaded.insert(uri.clone());
        remote_artifacts.push(uri.clone());
    }
    let parquet = config.format == SinkFormat::Parquet;
    let empty_part = || -> exn::Result<(Vec<u8>, Option<ParquetEncodeReport>), IoError> {
        if parquet {
            let writer =
                AdaptiveParquetWriter::new_in_memory(schema, config.encoder.clone(), None)?;
            let (bytes, summary) = writer.finish_to_vec()?;
            Ok((bytes, Some(summary.encode_report)))
        } else {
            let writer = TextPartWriter::new_in_memory(schema, config.format)?;
            let (bytes, _, _) = writer.finish_to_vec()?;
            Ok((bytes, None))
        }
    };
    if config.is_single_file_target() {
        return commit_remote_single_file(
            config,
            RemoteSingleFileCommit {
                store: &store,
                target_location,
                trimmed,
                single_label: &format!(".{}", config.part_file_extension()),
                staged_files,
                remote_artifacts,
            },
            || {
                let (bytes, report) = empty_part()?;
                Ok((bytes, report.into_iter().collect()))
            },
        );
    }
    let mut existing_keys = existing_keys(config, &store, trimmed)?;
    existing_keys.retain(|k| !preuploaded.contains(k));
    validate_existing(config, trimmed, &existing_keys, schema)?;
    if parquet
        && config.write_mode == SinkWriteMode::Append
        && !existing_keys.is_empty()
        && staged_files.is_empty()
    {
        remote_artifacts.disarm();
        return Ok(empty_append(config, PathBuf::from(trimmed)));
    }
    commit_remote_dataset_files(
        config,
        RemoteDatasetCommit {
            store: &store,
            trimmed,
            staged_files,
            existing_keys,
            remote_artifacts,
            allow_empty_part_on_empty: parquet || config.write_mode != SinkWriteMode::Append,
            keep_encode_reports: parquet,
        },
        empty_part,
    )
}

pub(super) fn commit_local(
    config: &SinkConfig,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let target = &config.target_path;
    let parquet = config.format == SinkFormat::Parquet;
    let empty_part = |path: &Path| -> exn::Result<(u64, Option<ParquetEncodeReport>), IoError> {
        if parquet {
            let summary =
                AdaptiveParquetWriter::new(path, schema, config.encoder.clone())?.finish()?;
            Ok((summary.bytes_written, Some(summary.encode_report)))
        } else {
            let (_, _, bytes) =
                TextPartWriter::new_file(path, schema, config.format)?.finish_file()?;
            Ok((bytes, None))
        }
    };
    if config.is_single_file_target() {
        return commit_local_single_file(
            config,
            staged_files,
            &format!(".{}", config.part_file_extension()),
            |path| {
                let (bytes, report) = empty_part(path)?;
                Ok((bytes, report.into_iter().collect()))
            },
        );
    }
    if parquet && is_iceberg_table_dir(target) {
        exn::bail!(IoError::data_corruption(format!(
            "Cannot publish a Parquet directory over an Iceberg table: {}",
            target.display()
        )));
    }
    if config.write_mode == SinkWriteMode::ErrorIfExists
        && target.exists()
        && (target.is_file() || !dir_is_empty(target)?)
    {
        exn::bail!(IoError::cas_conflict(format!(
            "Target path already exists and is non-empty: {}",
            target.display()
        )));
    }
    if target.is_file() {
        let message = if parquet && config.write_mode == SinkWriteMode::Append {
            "Cannot APPEND to a non-directory file"
        } else {
            "Target directory path is an existing file"
        };
        exn::bail!(IoError::internal(format!(
            "{message}: {}",
            target.display()
        )));
    }
    if config.write_mode == SinkWriteMode::Overwrite {
        validate_local_dir_overwrite_target(config)?;
    }
    if parquet && target.exists() && config.write_mode == SinkWriteMode::Append {
        let existing = discover_parquet_files(target)?;
        if !existing.is_empty() {
            let source = ParquetTableSource::open("sink_append", existing)?;
            if !source.schema().same_layout(schema) {
                exn::bail!(IoError::data_corruption(
                    "Parquet APPEND schema does not match the existing dataset"
                ));
            }
            if staged_files.is_empty() {
                return Ok(empty_append(config, target.clone()));
            }
        }
    }
    commit_local_dir_atomic(
        config,
        staged_files,
        parquet || config.write_mode != SinkWriteMode::Append,
        parquet,
        empty_part,
    )
}
