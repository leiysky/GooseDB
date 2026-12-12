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

use super::*;

#[derive(Default)]
struct CompactionMeta {
    format_version: Option<i32>,
    delete_file_count: usize,
    current_snapshot_id: Option<i64>,
    next_row_id: Option<i64>,
    snapshots: Vec<IcebergSnapshotDto>,
}

struct MaintenanceReportSpec {
    meta: CompactionMeta,
    file_count: usize,
    total_bytes: u64,
    total_rows: u64,
    total_row_groups: usize,
    avg_file_size_bytes: u64,
    avg_row_group_rows: u64,
    small_file_count: usize,
    compaction_recommended: bool,
    compaction_reason: String,
    files: Vec<FileDiagnosticDto>,
}

fn build_maintenance_report(
    record: &TableRecord,
    spec: MaintenanceReportSpec,
) -> TableMaintenanceReport {
    TableMaintenanceReport {
        table_name: record.name.clone(),
        format: record.kind.as_str().into(),
        format_version: spec.meta.format_version,
        location: crate::catalog::public_location(&record.location),
        file_count: spec.file_count,
        total_bytes: spec.total_bytes,
        total_rows: spec.total_rows,
        total_row_groups: spec.total_row_groups,
        avg_file_size_bytes: spec.avg_file_size_bytes,
        avg_row_group_rows: spec.avg_row_group_rows,
        small_file_count: spec.small_file_count,
        small_file_threshold_bytes: SMALL_FILE_THRESHOLD_BYTES,
        delete_file_count: spec.meta.delete_file_count,
        compaction_recommended: spec.compaction_recommended,
        compaction_reason: spec.compaction_reason,
        current_snapshot_id: spec.meta.current_snapshot_id,
        next_row_id: spec.meta.next_row_id,
        snapshots: spec.meta.snapshots,
        files: spec.files,
    }
}

fn finish_compaction_report(
    record: &TableRecord,
    files: Vec<FileDiagnosticDto>,
    meta: CompactionMeta,
) -> TableMaintenanceReport {
    let mut total_bytes = 0u64;
    let mut total_rows = 0u64;
    let mut total_row_groups = 0usize;
    let mut small_file_count = 0usize;
    for f in &files {
        if f.is_small_file {
            small_file_count += 1;
        }
        total_bytes += f.size_bytes;
        total_rows += f.num_rows;
        total_row_groups += f.num_row_groups;
    }
    let file_count = files.len();
    let avg_file_size_bytes = total_bytes.checked_div(file_count as u64).unwrap_or(0);
    let avg_row_group_rows = total_rows.checked_div(total_row_groups as u64).unwrap_or(0);
    let (compaction_recommended, compaction_reason) = evaluate_compaction(
        file_count,
        small_file_count,
        meta.delete_file_count,
        avg_file_size_bytes,
        total_row_groups,
        avg_row_group_rows,
    );
    build_maintenance_report(
        record,
        MaintenanceReportSpec {
            meta,
            file_count,
            total_bytes,
            total_rows,
            total_row_groups,
            avg_file_size_bytes,
            avg_row_group_rows,
            small_file_count,
            compaction_recommended,
            compaction_reason,
            files,
        },
    )
}

impl ControlCatalog {
    pub fn maintenance_report(
        &self,
        name: &str,
    ) -> exn::Result<TableMaintenanceReport, ControlError> {
        let _context = self.read_session().global_context().enter();
        let (record, source) = {
            let state = self.state.read();
            let record = state.table_record(name).ok_or_else(|| {
                ControlError::table_not_found(format!("Table '{name}' not found"))
            })?;
            let source = state.session.catalog().get(name).cloned();
            (record, source)
        };

        Self::maintenance_report_for(record, source)
    }

    pub(crate) fn maintenance_report_for(
        record: TableRecord,
        source: Option<Arc<dyn TableSource>>,
    ) -> exn::Result<TableMaintenanceReport, ControlError> {
        let name = &record.name;
        match record.kind {
            TableKind::Parquet => {
                let pq = source
                    .as_deref()
                    .and_then(|s| s.as_any().downcast_ref::<ParquetTableSource>())
                    .ok_or_else(|| {
                        ControlError::internal(format!(
                            "Catalog invariant violation: Parquet source missing for '{name}'"
                        ))
                    })?;
                let loaded_files = pq.load_all_files().map_err(ControlError::from_io)?;
                let files = loaded_files
                    .iter()
                    .map(|f| FileDiagnosticDto {
                        path: f.path.to_string_lossy().to_string(),
                        size_bytes: f.file_size,
                        num_rows: f.total_rows,
                        num_row_groups: f.metadata.num_row_groups(),
                        is_small_file: f.file_size < SMALL_FILE_THRESHOLD_BYTES,
                    })
                    .collect();
                Ok(finish_compaction_report(
                    &record,
                    files,
                    CompactionMeta::default(),
                ))
            }
            TableKind::Iceberg | TableKind::IcebergRest => {
                let ice = source
                    .as_deref()
                    .and_then(|s| s.as_any().downcast_ref::<IcebergTableSource>())
                    .ok_or_else(|| {
                        ControlError::internal(format!(
                            "Catalog invariant violation: Iceberg source missing for '{name}'"
                        ))
                    })?;

                let meta = if goose_io::is_remote_uri(&record.location) {
                    if record.location.trim_end_matches('/').ends_with(".json") {
                        let st = ice.object_store().cloned().ok_or_else(|| {
                            ControlError::internal(
                                "Remote Iceberg table missing backing ObjectStore",
                            )
                        })?;
                        IcebergTableMetadata::load_from_store(&st, &record.location)
                            .map_err(ControlError::from_io)?
                    } else {
                        let od = goose_io::OpenDalObjectStore::from_uri(
                            &record.location,
                            record.storage_credentials(),
                        )
                        .map_err(ControlError::from_io)?;
                        let Some((_, _, meta)) =
                            goose_io::iceberg::metadata::find_latest_metadata_location_in_store(
                                &od,
                                &record.location,
                            )
                            .map_err(ControlError::from_io)?
                        else {
                            return Err(exn::Exn::new(ControlError::table_not_found(format!(
                                "No Iceberg metadata found at '{}'",
                                goose_io::redact_uri(&record.location)
                            ))));
                        };
                        meta
                    }
                } else {
                    let meta_path = PathBuf::from(&record.location);
                    if meta_path.is_dir() {
                        IcebergTableMetadata::load_from_table_dir(&meta_path)
                            .map_err(ControlError::from_io)?
                    } else {
                        IcebergTableMetadata::load_from_file(&meta_path)
                            .map_err(ControlError::from_io)?
                    }
                };

                let snapshots: Vec<IcebergSnapshotDto> = meta
                    .snapshots
                    .iter()
                    .map(|s| IcebergSnapshotDto {
                        snapshot_id: s.snapshot_id,
                        parent_snapshot_id: s.parent_snapshot_id,
                        sequence_number: s.sequence_number,
                        timestamp_ms: s.timestamp_ms,
                        manifest_list: crate::catalog::public_location(&s.manifest_list),
                        summary: s.summary.clone(),
                        first_row_id: s.first_row_id,
                        added_rows: s.added_rows,
                    })
                    .collect();

                let data_files = ice.try_data_files().map_err(ControlError::from_io)?;
                let mut files = Vec::with_capacity(data_files.len());
                for df in &data_files {
                    let size_bytes = df.file_size_in_bytes.max(0) as u64;
                    let num_rows = df.record_count.max(0) as u64;
                    let num_row_groups = ice.data_file_row_group_count(df).map_err(|e| {
                        let code = e.code;
                        let msg = format!(
                            "Failed to inspect Iceberg data file '{}': {e}",
                            df.file_path
                        );
                        e.raise(ControlError::new(code, msg))
                    })?;
                    files.push(FileDiagnosticDto {
                        path: crate::catalog::public_location(&df.file_path),
                        size_bytes,
                        num_rows,
                        num_row_groups,
                        is_small_file: size_bytes < SMALL_FILE_THRESHOLD_BYTES,
                    });
                }
                let delete_file_count =
                    ice.try_delete_file_count().map_err(ControlError::from_io)?;
                Ok(finish_compaction_report(
                    &record,
                    files,
                    CompactionMeta {
                        format_version: Some(meta.format_version),
                        delete_file_count,
                        current_snapshot_id: meta.current_snapshot_id,
                        next_row_id: meta.next_row_id,
                        snapshots,
                    },
                ))
            }
            TableKind::Goose
            | TableKind::Custom
            | TableKind::Temp
            | TableKind::Sample
            | TableKind::Memory
            | TableKind::Csv
            | TableKind::Tsv
            | TableKind::Jsonl => Ok(non_compacting_report(
                &record,
                "Table format does not require Iceberg/Parquet storage compaction.",
            )),
        }
    }
}

fn non_compacting_report(record: &TableRecord, reason: &str) -> TableMaintenanceReport {
    build_maintenance_report(
        record,
        MaintenanceReportSpec {
            meta: CompactionMeta::default(),
            file_count: record.paths.len(),
            total_bytes: record.estimated_bytes.unwrap_or(0),
            total_rows: record.estimated_rows.unwrap_or(0),
            total_row_groups: 0,
            avg_file_size_bytes: 0,
            avg_row_group_rows: 0,
            small_file_count: 0,
            compaction_recommended: false,
            compaction_reason: reason.to_owned(),
            files: vec![],
        },
    )
}

fn evaluate_compaction(
    file_count: usize,
    small_file_count: usize,
    delete_file_count: usize,
    avg_file_size_bytes: u64,
    total_row_groups: usize,
    avg_row_group_rows: u64,
) -> (bool, String) {
    let mut reasons = Vec::new();
    if small_file_count >= 2 {
        reasons.push(format!(
            "{small_file_count}/{file_count} files are smaller than 16 MiB (avg {:.2} MiB); bin-pack compaction recommended",
            avg_file_size_bytes as f64 / (1024.0 * 1024.0)
        ));
    }
    if delete_file_count > 0 {
        reasons.push(format!(
            "{delete_file_count} Iceberg v2 positional delete file(s) present; rewrite data files to eliminate read-time delete overhead"
        ));
    }
    if total_row_groups > 4 && avg_row_group_rows < 65_536 {
        reasons.push(format!(
            "{total_row_groups} small row groups (avg {avg_row_group_rows} rows/RG); coalesce to 128K-1M rows/RG for better scan throughput"
        ));
    }
    if reasons.is_empty() {
        (
            false,
            format!(
                "Healthy layout ({file_count} file(s), {total_row_groups} row group(s), {small_file_count} small file(s))."
            ),
        )
    } else {
        (true, reasons.join("; "))
    }
}

#[cfg(test)]
mod maintenance_tests {
    use goose_io::iceberg::manifest::read_manifest_file;
    use goose_io::iceberg::manifest::read_manifest_list;
    use goose_io::iceberg::manifest::write_manifest_file;
    use goose_io::iceberg::metadata::resolve_iceberg_path_with_location;
    use goose_io::iceberg::writer::IcebergTableWriter;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::Vector;

    use super::*;

    #[test]
    fn maintenance_report_resolves_relocated_custom_iceberg_data_file() {
        let base =
            std::env::temp_dir().join(format!("goose_reloc_maint_{}", goose_io::new_run_id()));
        let orig = base.join("orig");
        let moved = base.join("moved");
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(42)]).unwrap(),
            )],
        )
        .unwrap();
        IcebergTableWriter::write_table(&orig, &schema, &[batch], None, 1024, &[]).unwrap();

        let meta = IcebergTableMetadata::load_from_table_dir(&orig).unwrap();
        let snap = meta.resolve_snapshot(None).unwrap().unwrap();
        let ml_path =
            resolve_iceberg_path_with_location(&orig, Some(&meta.location), &snap.manifest_list);
        let m_entry = &read_manifest_list(&ml_path).unwrap()[0];
        let m_path =
            resolve_iceberg_path_with_location(&orig, Some(&meta.location), &m_entry.manifest_path);
        let mut entries = read_manifest_file(&m_path).unwrap();
        let old_data = resolve_iceberg_path_with_location(
            &orig,
            Some(&meta.location),
            &entries[0].data_file.file_path,
        );
        std::fs::create_dir_all(orig.join("custom")).unwrap();
        std::fs::rename(&old_data, orig.join("custom/one.parquet")).unwrap();
        entries[0].data_file.file_path =
            format!("{}/custom/one.parquet", meta.location.trim_end_matches('/'));
        write_manifest_file(
            &m_path,
            meta.current_schema().unwrap(),
            meta.active_partition_spec().unwrap(),
            &entries,
        )
        .unwrap();
        // Rewriting the manifest changes its length; the manifest list records it,
        // so keep the two consistent or the reader (rightly) reports a mismatch.
        let mut list = read_manifest_list(&ml_path).unwrap();
        list[0].manifest_length = std::fs::metadata(&m_path).unwrap().len() as i64;
        goose_io::iceberg::manifest::write_manifest_list_with_meta(
            &ml_path,
            &list,
            meta.format_version as u8,
            snap.snapshot_id,
            snap.parent_snapshot_id,
            snap.sequence_number,
        )
        .unwrap();
        std::fs::rename(&orig, &moved).unwrap();

        let catalog = ControlCatalog::new(ExecutionConfig::default());
        catalog.register_iceberg("reloc", &moved, None).unwrap();
        let report = catalog.maintenance_report("reloc").unwrap();
        assert_eq!(report.file_count, 1);
        assert_eq!(report.total_row_groups, 1);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn maintenance_report_inspects_iceberg_goose_data_files() {
        let dir = std::env::temp_dir().join(format!(
            "goose_maint_ice_goose_{}_{}",
            std::process::id(),
            goose_io::sink::new_run_id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
                )
                .unwrap(),
            )],
        )
        .unwrap();
        let mut cfg = goose_io::sink::SinkConfig::new(&dir)
            .with_iceberg_data_format(goose_io::iceberg::metadata::IcebergDataFormat::Goose);
        cfg.format = goose_io::sink::SinkFormat::Iceberg;
        cfg.write_mode = goose_io::sink::SinkWriteMode::ErrorIfExists;
        let stage = goose_io::sink::staging_dir_for(&dir, &goose_io::sink::new_run_id());
        let mut writer =
            goose_io::sink::DriverSinkWriter::new(cfg.clone(), schema.clone(), &stage, 0, 0)
                .unwrap();
        writer.write_batch(&batch).unwrap();
        goose_io::sink::commit_sink(&cfg, &schema, vec![writer.finish().unwrap()]).unwrap();

        let catalog = ControlCatalog::new(ExecutionConfig::default());
        catalog.register_iceberg("ice_goose", &dir, None).unwrap();
        let report = catalog.maintenance_report("ice_goose").unwrap();
        assert_eq!(report.file_count, 1);
        assert_eq!(report.total_rows, 2);
        assert_eq!(report.total_row_groups, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
