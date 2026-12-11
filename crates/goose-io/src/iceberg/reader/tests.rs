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

use std::sync::Arc;

use goose_ir::col;
use goose_ir::lit;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::IcebergTableSource;
use crate::iceberg::writer::IcebergTableWriter;
use crate::iceberg::writer::PartitionConfig;
use crate::iceberg::writer::PartitionTransform;
use crate::sink::commit_sink;
use crate::sink::staging_dir_for;
use crate::sink::DriverSinkWriter;
use crate::sink::SinkConfig;
use crate::sink::SinkFormat;
use crate::sink::SinkWriteMode;
use crate::table_source::TableSource;

#[test]
fn manifest_list_pruning_lazy_deletes_and_cached_footers() {
    let dir = std::env::temp_dir().join(format!("goose_ice_scale_{}", crate::new_run_id()));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]);
    let make_batch = |ids: &[i64], region: &str| {
        RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &ids.iter()
                            .copied()
                            .map(ScalarValue::Int64)
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ),
                Arc::new(
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &vec![ScalarValue::Utf8(region.to_owned()); ids.len()],
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap()
    };

    let part_cfg = PartitionConfig {
        source_col: "region".into(),
        partition_field_name: "region".into(),
        transform: PartitionTransform::Identity,
    };
    // Snapshot 1: partition "us" with a v3 Puffin Deletion Vector deleting row 1 (id=2).
    IcebergTableWriter::write_table_v3(
        &dir,
        &schema,
        &[make_batch(&[1, 2, 3], "us")],
        Some(part_cfg),
        1024,
        &[(0, vec![1])],
    )
    .unwrap();

    // Snapshot 2: append partition "eu" in a separate manifest (no deletes).
    let mut sink_cfg = SinkConfig::new(dir.clone());
    sink_cfg.format = SinkFormat::Iceberg;
    sink_cfg.write_mode = SinkWriteMode::Append;
    sink_cfg.partition_by = vec!["region".into()];
    let stage = staging_dir_for(&dir, &crate::new_run_id());
    let mut writer = DriverSinkWriter::new(sink_cfg.clone(), schema.clone(), stage, 0, 0).unwrap();
    writer
        .write_batch(&make_batch(&[10, 20, 30], "eu"))
        .unwrap();
    let outcome = writer.finish().unwrap();
    commit_sink(&sink_cfg, &schema, vec![outcome]).unwrap();

    // A scan grant covering the data directory alone does not authorize its manifests.
    let data_only = crate::LocationPolicy::confined(vec![dir.join("data").canonicalize().unwrap()]);
    let restricted = IcebergTableSource::open("parted", &dir, None)
        .unwrap()
        .with_storage_credentials(
            crate::credentials::StorageCredentials::default().with_location_policy(data_only),
        );
    let denied = restricted
        .plan_morsels(None, &[], 1024)
        .expect_err("manifest outside the allowed root");
    assert_eq!(denied.code, goose_ir::ErrorCode::AccessDenied);
    assert!(
        denied.to_string().contains("outside the configured roots"),
        "{denied}"
    );
    assert_eq!(restricted.loaded_manifest_count(), 0);

    let src = IcebergTableSource::open("parted", &dir, None).unwrap();
    // Opening the table reads only the manifest list — zero manifests and zero deletes loaded.
    assert_eq!(src.loaded_manifest_count(), 0);
    assert_eq!(src.loaded_delete_file_count(), 0);
    assert_eq!(src.parquet_footer_reads(), 0);

    // Query filtering strictly to region = 'eu': must prune BOTH the 'us' data manifest and
    // the 'us' delete manifest Avro files, loading zero delete files!
    let eu_filter = vec![col("region").eq(lit("eu"))];
    let (morsels, stats) = src.plan_morsels(None, &eu_filter, 1024).unwrap();
    assert_eq!(stats.pruned_files, 1);
    assert_eq!(morsels.len(), 1);
    assert_eq!(src.loaded_manifest_count(), 1);
    assert_eq!(src.loaded_delete_file_count(), 0);
    assert_eq!(src.parquet_footer_reads(), 1);
    assert_eq!(src.cached_footer_count(), 1);

    let mut eu_ids = Vec::new();
    for m in &morsels {
        for b in src.read_morsel(m, 1024).unwrap() {
            let c = b.compact();
            for r in 0..c.num_rows {
                if let ScalarValue::Int64(v) = c.get_row(r)[0] {
                    eu_ids.push(v);
                }
            }
        }
    }
    assert_eq!(eu_ids, vec![10, 20, 30]);

    // Repeat query on 'eu': must reuse the cached Parquet footer (zero new footer reads).
    let (morsels2, _) = src.plan_morsels(None, &eu_filter, 1024).unwrap();
    assert_eq!(morsels2.len(), 1);
    assert_eq!(src.parquet_footer_reads(), 1);

    // Now query region = 'us': lazily loads the 'us' data manifest, 'us' delete manifest,
    // and the 'us' Puffin DV, filtering out deleted row id=2!
    let us_filter = vec![col("region").eq(lit("us"))];
    let (us_morsels, us_stats) = src.plan_morsels(None, &us_filter, 1024).unwrap();
    assert_eq!(us_stats.pruned_files, 1);
    assert_eq!(src.loaded_delete_file_count(), 1);
    assert_eq!(src.parquet_footer_reads(), 2);
    let mut us_ids = Vec::new();
    for m in &us_morsels {
        for b in src.read_morsel(m, 1024).unwrap() {
            let c = b.compact();
            for r in 0..c.num_rows {
                if let ScalarValue::Int64(v) = c.get_row(r)[0] {
                    us_ids.push(v);
                }
            }
        }
    }
    assert_eq!(us_ids, vec![1, 3]);

    // Omit optional writer statistics to exercise readers of older snapshots.
    // Asking for a costing value must never populate the manifest cache.
    use goose_ir::stats::Estimate;
    use goose_ir::stats::Provenance;
    let mut older = IcebergTableSource::open("parted", &dir, None).unwrap();
    assert_eq!(
        older.estimated_row_count(),
        Some(Estimate::Upper {
            limit: 6,
            source: Provenance::IcebergSummary
        })
    );
    // A writer summary can guide costing. The execution proof uses the manifests.
    older
        .active_snapshot_summary
        .insert("total-records".into(), "1".into());
    assert_eq!(older.row_count_upper_bound(), Some(6));
    older.active_snapshot_summary.remove("total-records");
    assert_eq!(
        older.estimated_row_count(),
        Some(Estimate::Upper {
            limit: 6,
            source: Provenance::IcebergManifestList
        })
    );
    assert!(older.data_manifest_indices.len() > 1);
    // One missing count invalidates the total, even when the remaining
    // manifests have known positive counts.
    older.manifest_list[older.data_manifest_indices[0]].added_rows_count = None;
    assert_eq!(older.estimated_row_count(), None);
    assert_eq!(older.row_count_upper_bound(), None);
    assert_eq!(older.loaded_manifest_count(), 0);
    let files = older.try_data_files().unwrap();
    assert_eq!(older.row_count_upper_bound(), Some(6));
    // The first file's key range spans three rows. Matching endpoints do not prove uniqueness.
    let contiguous = files
        .iter()
        .find(|f| f.lower_bounds.get(&1).map(Vec::as_slice) == Some(1i64.to_le_bytes().as_slice()))
        .unwrap();
    let bounds = older
        .manifest_column_stats(0, std::iter::once(contiguous))
        .unwrap();
    assert_eq!(
        bounds.distinct_count,
        Some(Estimate::Upper {
            limit: 3,
            source: Provenance::ColumnRange
        })
    );
    assert_eq!(
        older.estimated_row_count(),
        Some(Estimate::Upper {
            limit: 6,
            source: Provenance::IcebergDataFiles
        })
    );

    let mut metadata = crate::IcebergTableMetadata::load_from_table_dir(&dir).unwrap();
    let current = metadata.current_snapshot_id.unwrap();
    let earlier = metadata
        .snapshots
        .iter()
        .find(|s| s.snapshot_id != current)
        .unwrap()
        .snapshot_id;
    let field = metadata.schemas[0].fields[0].id;
    metadata.extra.insert("statistics".into(), serde_json::json!([{
        "snapshot-id": current, "blob-metadata": [
            {"type":"apache-datasketches-theta-v1","snapshot-id":earlier,"fields":[field],"properties":{"ndv":"99"}},
            {"type":"apache-datasketches-theta-v1","snapshot-id":current,"fields":[field],"properties":{"ndv":"6"}}
        ]
    }]));
    for (snapshot, expected) in [(current, Some(6)), (earlier, None)] {
        let table = IcebergTableSource::open_local_metadata(
            "t".into(),
            dir.clone(),
            metadata.clone(),
            Some(snapshot),
        )
        .unwrap();
        table.prepare_statistics().unwrap();
        assert_eq!(table.estimated_distinct_count("id"), expected);
        assert!(table.column_stats("id").is_none());
        assert_eq!(table.loaded_manifest_count(), 0);
        assert_eq!(table.parquet_footer_reads(), 0);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn legacy_calendar_year_partition_bound_does_not_falsely_prune_manifest() {
    use goose_ir::days_from_civil;

    use crate::iceberg::manifest::encode_iceberg_bound;
    use crate::iceberg::manifest::ManifestListEntry;
    use crate::iceberg::manifest::PartitionFieldSummary;
    use crate::iceberg::metadata::PartitionField;
    use crate::iceberg::metadata::PartitionSpec;

    let dir = std::env::temp_dir().join(format!("goose_ice_calyr_{}", crate::new_run_id()));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("dt", DataType::Date32, false),
    ]);
    let target_day = days_from_civil(2024, 6, 15);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap()),
            Arc::new(
                Vector::from_scalars(&DataType::Date32, &[ScalarValue::Date32(target_day)])
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch], None, 1024, &[]).unwrap();

    let mut src = IcebergTableSource::open("calyr", &dir, None).unwrap();
    let data = super::TrackedFile {
        file: src.try_data_files().unwrap().remove(0),
        spec_id: 0,
        sequence_number: 23,
        legacy_mixed_manifest: false,
    };
    let mut positional = data.clone();
    positional.file.content = 1;
    positional.file.referenced_data_file = Some(data.file.file_path.clone());
    assert!(super::pos_delete_applies(&positional, &data));
    positional.spec_id = 7;
    assert!(!super::pos_delete_applies(&positional, &data));
    positional.spec_id = data.spec_id;
    positional.sequence_number -= 1;
    assert!(!super::pos_delete_applies(&positional, &data));
    src.partition_specs.insert(
        7,
        PartitionSpec {
            spec_id: 7,
            fields: vec![PartitionField {
                source_id: 2,
                field_id: 1000,
                name: "dt_year".into(),
                transform: "year".into(),
            }],
        },
    );
    let legacy_manifest = ManifestListEntry {
        manifest_path: "dummy".into(),
        manifest_length: 0,
        partition_spec_id: 7,
        content: 0,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 1,
        added_files_count: 1,
        existing_files_count: 0,
        deleted_files_count: 0,
        added_rows_count: Some(1),
        existing_rows_count: Some(0),
        deleted_rows_count: 0,
        partitions: Some(vec![PartitionFieldSummary {
            contains_null: false,
            contains_nan: None,
            lower_bound: encode_iceberg_bound(&ScalarValue::Int32(2024)),
            upper_bound: encode_iceberg_bound(&ScalarValue::Int32(2024)),
        }]),
        first_row_id: None,
    };
    let filter = vec![col("dt").eq(lit(ScalarValue::Date32(target_day)))];
    assert!(
        !src.can_prune_manifest(&legacy_manifest, &filter),
        "Legacy calendar year 2024 must not be misinterpreted as 1970 + 2024 = 3994"
    );

    // Standard Iceberg epoch-year (54 => 2024) still prunes a non-matching year (2025).
    let standard_manifest = ManifestListEntry {
        partitions: Some(vec![PartitionFieldSummary {
            contains_null: false,
            contains_nan: None,
            lower_bound: encode_iceberg_bound(&ScalarValue::Int32(54)),
            upper_bound: encode_iceberg_bound(&ScalarValue::Int32(54)),
        }]),
        ..legacy_manifest
    };
    let filter_2025 = vec![col("dt").eq(lit(ScalarValue::Date32(days_from_civil(2025, 1, 1))))];
    assert!(src.can_prune_manifest(&standard_manifest, &filter_2025));
    assert!(!src.can_prune_manifest(&standard_manifest, &filter));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn page_candidates_keep_physical_offsets_for_identity_and_reordered_files() {
    use parquet::data_type::Int64Type;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let ids = (0..64).collect::<Vec<i64>>();
    for reordered in [false, true] {
        let dir = std::env::temp_dir().join(crate::new_run_id());
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let column = Vector::from_scalars(
            &DataType::Int64,
            &ids.iter()
                .copied()
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let batch = RowVector::new(Arc::new(schema.clone()), vec![Arc::new(column)]).unwrap();
        IcebergTableWriter::write_table_v3(&dir, &schema, &[batch], None, 1024, &[(0, vec![25])])
            .unwrap();
        let extra = if reordered {
            "REQUIRED INT64 old_field = 2;"
        } else {
            ""
        };
        let parquet = parse_message_type(&format!(
            "message root {{ {extra} REQUIRED INT64 id = 1; }}"
        ))
        .unwrap();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(8)
            .set_write_batch_size(8)
            .build();
        let mut writer = SerializedFileWriter::new(
            std::fs::File::create(dir.join("data/part-00000.parquet")).unwrap(),
            Arc::new(parquet),
            Arc::new(props),
        )
        .unwrap();
        let mut rg = writer.next_row_group().unwrap();
        while let Some(mut column) = rg.next_column().unwrap() {
            column
                .typed::<Int64Type>()
                .write_batch(&ids, None, None)
                .unwrap();
            column.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        let source = IcebergTableSource::open("t", &dir, None).unwrap();
        let (splits, _) = source
            .plan_morsels(
                None,
                &[col("id").gte(lit(24_i64)), col("id").lt(lit(28_i64))],
                3,
            )
            .unwrap();
        assert_eq!(splits.len(), 3);
        let actual = splits
            .iter()
            .flat_map(|s| source.read_morsel(s, 2).unwrap())
            .map(|b| b.compact())
            .flat_map(|b| {
                (0..b.num_rows)
                    .map(|r| b.get_row(r)[0].clone())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, [24, 26, 27].map(ScalarValue::Int64));
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn surviving_groups_bound_split_size_and_preserve_delete_positions() {
    let dir = std::env::temp_dir().join(format!("goose_ice_groups_{}", crate::new_run_id()));
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let values: Vec<_> = (0..72).map(ScalarValue::Int64).collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int64, &values).unwrap(),
        )],
    )
    .unwrap();
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch], None, 12, &[(0, vec![26])])
        .unwrap();
    let source = IcebergTableSource::open("r", &dir, None).unwrap();
    for (drivers, minimum, expected_splits) in [(3, 0, 6), (4, 0, 12), (2, 48, 4), (1, 48, 2)] {
        let (tasks, stats) = source
            .plan_morsels_for_drivers(None, &[col("id").gte(lit(minimum))], &[], 8, drivers)
            .unwrap();
        assert_eq!(tasks.len(), expected_splits);
        assert_eq!(
            tasks
                .iter()
                .map(|m| m.planned_scan_bytes().unwrap())
                .sum::<u64>(),
            stats.bytes_scanned
        );
        let mut rows = Vec::new();
        for task in tasks {
            for batch in source.read_morsel(&task, 8).unwrap() {
                let batch = batch.compact();
                rows.extend((0..batch.num_rows).map(|row| batch.column(0).get_scalar(row)));
            }
        }
        assert_eq!(
            rows,
            (minimum..72)
                .filter(|&id| id != 26)
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn same_file_planned_compressed_bytes_include_filter_only_leaves() {
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    let dir = std::env::temp_dir().join(crate::new_run_id());
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
        Field::new("unused", DataType::Int64, false),
    ]);
    let ids: Vec<_> = (0..2048).map(|i| ScalarValue::Int64(i % 4)).collect();
    let payload: Vec<_> = (0..2048)
        .map(|i| ScalarValue::Utf8(format!("repeated-{}", i % 8)))
        .collect();
    let columns = vec![
        Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
        Arc::new(Vector::from_scalars(&DataType::Utf8, &payload).unwrap()),
        Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
    ];
    let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
    IcebergTableWriter::write_table(&dir, &schema, &[batch], None, 1024, &[]).unwrap();
    let file = dir.join("data/part-00000.parquet");
    let reader = SerializedFileReader::new(std::fs::File::open(&file).unwrap()).unwrap();
    let chunks = |cols: &[usize]| -> u64 {
        reader
            .metadata()
            .row_groups()
            .iter()
            .flat_map(|rg| {
                cols.iter()
                    .map(move |&col| rg.column(col).compressed_size() as u64)
            })
            .sum()
    };
    let direct = crate::ParquetTableSource::open("t", vec![file]).unwrap();
    let snapshot = IcebergTableSource::open("t", &dir, None).unwrap();
    let predicate = [col("id").eq(lit(ScalarValue::Int64(2)))];
    let residual = [goose_ir::binary(
        goose_ir::binary(col("id"), goose_ir::BinaryOp::Add, col("unused")),
        goose_ir::BinaryOp::Gt,
        lit(ScalarValue::Int64(5)),
    )];
    for source in [&direct as &dyn TableSource, &snapshot] {
        for (projection, filters, bytes) in [
            (None, &[][..], chunks(&[0, 1, 2])),
            (Some(&[1][..]), &[][..], chunks(&[1])),
            (Some(&[1][..]), predicate.as_slice(), chunks(&[0, 1])),
            (Some(&[0, 1, 0][..]), predicate.as_slice(), chunks(&[0, 1])),
            (Some(&[1][..]), residual.as_slice(), chunks(&[1])),
            (
                Some(&[0, 1, 2][..]),
                residual.as_slice(),
                chunks(&[0, 1, 2]),
            ),
            (Some(&[][..]), &[][..], 0),
        ] {
            let (ranges, stats) = source.plan_morsels(projection, filters, 1024).unwrap();
            assert_eq!(
                ranges
                    .iter()
                    .map(|m| m.planned_scan_bytes().unwrap())
                    .sum::<u64>(),
                bytes
            );
            assert_eq!(stats.bytes_scanned, bytes, "{projection:?} {filters:?}");
        }
    }
    let remote = IcebergTableSource::open_with_store(
        "t",
        snapshot.metadata_location.as_deref().unwrap(),
        None,
        Arc::new(crate::LocalFileStore::default()),
        Default::default(),
    )
    .unwrap();
    // An upper operator evaluates this residual. Its inputs enter the scan through
    // the projection. The ticket covers all live row groups in this scan.
    for projection in [&[1][..], &[0, 1, 2][..]] {
        let (morsels, stats) = remote
            .plan_morsels(Some(projection), &residual, 1024)
            .unwrap();
        let ticket = morsels[0]
            .downcast_custom::<crate::ParquetMorsel>()
            .unwrap()
            .object_store
            .as_ref()
            .unwrap()
            .prefetch_ticket
            .as_ref()
            .unwrap();
        assert_eq!(stats.bytes_scanned, chunks(projection));
        assert_eq!(ticket.planned_bytes(), stats.bytes_scanned);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// Each data file's manifest entry records its length, so opening its footer through a store
/// issues no size probe: one tail read covers the footer of these small files.
#[test]
fn manifest_file_sizes_open_data_footers_without_size_probes() {
    use crate::object_store::request_log::Request;
    use crate::object_store::request_log::RequestLogStore;
    use crate::object_store::PARQUET_FOOTER_PREFETCH_BYTES;

    let dir = std::env::temp_dir().join(format!("goose_ice_sizes_{}", crate::new_run_id()));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]);
    let ids: Vec<_> = (0..4096).map(ScalarValue::Int64).collect();
    let regions: Vec<_> = (0..4096)
        .map(|i| ScalarValue::Utf8(["us", "eu", "ap"][i % 3].to_owned()))
        .collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Utf8, &regions).unwrap()),
        ],
    )
    .unwrap();
    let partition = PartitionConfig {
        source_col: "region".into(),
        partition_field_name: "region".into(),
        transform: PartitionTransform::Identity,
    };
    IcebergTableWriter::write_table(&dir, &schema, &[batch], Some(partition), 1024, &[]).unwrap();

    let read_ids = |table: &IcebergTableSource| {
        let (morsels, _) = table.plan_morsels(None, &[], 1024).unwrap();
        let mut ids = Vec::new();
        for morsel in &morsels {
            for batch in table.read_morsel(morsel, 1024).unwrap() {
                let batch = batch.compact();
                ids.extend((0..batch.num_rows).map(|row| batch.get_row(row)[0].clone()));
            }
        }
        ids.sort_by_key(|id| match id {
            ScalarValue::Int64(v) => *v,
            other => panic!("unexpected {other:?}"),
        });
        ids
    };
    let local = IcebergTableSource::open("t", &dir, None).unwrap();
    let log = Arc::new(RequestLogStore::wrapping(Arc::new(
        crate::LocalFileStore::default(),
    )));
    let remote = IcebergTableSource::open_with_store(
        "t",
        local.metadata_location.as_deref().unwrap(),
        None,
        log.clone(),
        Default::default(),
    )
    .unwrap();
    assert_eq!(read_ids(&remote), ids);
    assert_eq!(read_ids(&local), ids);
    assert_eq!(remote.parquet_footer_reads(), 3);

    let requests = log.requests();
    let mut data_files: Vec<&str> = requests
        .iter()
        .map(Request::key)
        .filter(|key| key.ends_with(".parquet"))
        .collect();
    data_files.sort_unstable();
    data_files.dedup();
    assert_eq!(data_files.len(), 3, "{requests:?}");
    for key in data_files {
        let len = std::fs::metadata(crate::local_path_from_location(key).unwrap())
            .unwrap()
            .len();
        let tail = len.min(PARQUET_FOOTER_PREFETCH_BYTES);
        let first = requests.iter().find(|request| request.key() == key);
        assert_eq!(
            first,
            Some(&Request::Range(key.to_owned(), len - tail, tail as usize)),
            "{requests:?}"
        );
        assert!(
            !requests.contains(&Request::Head(key.to_owned())),
            "{key} was probed: {requests:?}"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn staged_interleaved_iceberg_planning_overlaps_manifests_footers_and_reuses_tail_page_indexes() {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use asyncband::event::ManualResetEvent;
    use bytes::Bytes;
    use parking_lot::Mutex;

    use crate::error::IoError;
    use crate::iceberg::metadata::resolve_iceberg_location;
    use crate::object_store::BoxFuture;
    use crate::object_store::ObjectStore;

    let dir = std::env::temp_dir().join(format!("goose_ice_interleave_{}", crate::new_run_id()));
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]);
    let partition = PartitionConfig {
        source_col: "region".into(),
        partition_field_name: "region".into(),
        transform: PartitionTransform::Identity,
    };

    let make_batch = |commit: usize| {
        let base = (commit as i64) * 1000;
        let ids: Vec<_> = (0..120).map(|i| ScalarValue::Int64(base + i)).collect();
        let regions: Vec<_> = (0..120)
            .map(|i| ScalarValue::Utf8(["us", "eu", "ap", "sa"][i % 4].to_owned()))
            .collect();
        RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Utf8, &regions).unwrap()),
            ],
        )
        .unwrap()
    };

    IcebergTableWriter::write_table(&dir, &schema, &[make_batch(0)], Some(partition), 64, &[])
        .unwrap();
    for commit in 1..6 {
        let mut sink_cfg = SinkConfig::new(dir.clone());
        sink_cfg.format = SinkFormat::Iceberg;
        sink_cfg.write_mode = SinkWriteMode::Append;
        sink_cfg.partition_by = vec!["region".into()];
        let stage = staging_dir_for(&dir, &crate::new_run_id());
        let mut writer =
            DriverSinkWriter::new(sink_cfg.clone(), schema.clone(), stage, 0, 0).unwrap();
        writer.write_batch(&make_batch(commit)).unwrap();
        let outcome = writer.finish().unwrap();
        commit_sink(&sink_cfg, &schema, vec![outcome]).unwrap();
    }

    let local = IcebergTableSource::open("interleave", &dir, None).unwrap();
    assert_eq!(local.data_manifest_indices.len(), 6);

    struct InterleavingProbeStore {
        inner: Arc<dyn ObjectStore>,
        arm_gate: AtomicBool,
        slow_manifest_key: String,
        footer_seen: ManualResetEvent,
        inflight: AtomicUsize,
        max_inflight: AtomicUsize,
        parquet_gets: Mutex<HashMap<String, usize>>,
    }

    impl InterleavingProbeStore {
        fn enter(&self) {
            let cur = self.inflight.fetch_add(1, Ordering::AcqRel) + 1;
            self.max_inflight.fetch_max(cur, Ordering::AcqRel);
        }

        fn leave(&self) {
            self.inflight.fetch_sub(1, Ordering::AcqRel);
        }

        fn record_key(&self, key: &str) {
            if key.ends_with(".parquet") {
                *self.parquet_gets.lock().entry(key.to_owned()).or_default() += 1;
                if self.arm_gate.load(Ordering::Acquire) {
                    self.footer_seen.set();
                }
            }
        }
    }

    impl ObjectStore for InterleavingProbeStore {
        fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
            self.inner.file_len(key)
        }

        fn get_range<'a>(
            &'a self,
            key: &'a str,
            start: u64,
            len: usize,
        ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
            Box::pin(async move {
                self.enter();
                self.record_key(key);
                if self.arm_gate.load(Ordering::Acquire) && key == self.slow_manifest_key {
                    // Hold this manifest until a Stage 2 Parquet footer request arrives from
                    // another manifest; any Stage 1 -> Stage 2 barrier would time out here.
                    let waited = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        self.footer_seen.wait(),
                    )
                    .await;
                    if waited.is_err() {
                        self.leave();
                        exn::bail!(IoError::transport(
                            "Iceberg Stage 2 footer fetch did not overlap Stage 1 manifest fetch"
                        ));
                    }
                }
                let res = self.inner.get_range(key, start, len).await;
                self.leave();
                res
            })
        }
    }

    // Hold the very first manifest in the list so faster sibling manifests MUST decode and
    // trigger Stage 2 Parquet footer fetches before manifest 0 completes.
    let slow_manifest_key = resolve_iceberg_location(
        &local.table_dir,
        Some(&local.table_location),
        &local.manifest_list[local.data_manifest_indices[0]].manifest_path,
    );
    let probe = Arc::new(InterleavingProbeStore {
        inner: Arc::new(crate::LocalFileStore::default()),
        arm_gate: AtomicBool::new(false),
        slow_manifest_key,
        footer_seen: ManualResetEvent::new(),
        inflight: AtomicUsize::new(0),
        max_inflight: AtomicUsize::new(0),
        parquet_gets: Mutex::new(HashMap::new()),
    });

    let remote = IcebergTableSource::open_with_store(
        "interleave",
        local.metadata_location.as_deref().unwrap(),
        None,
        probe.clone(),
        Default::default(),
    )
    .unwrap();

    probe.arm_gate.store(true, Ordering::Release);
    // Filter matches every file's zone map range (`id >= 0`), exercising page-index planning
    // on every surviving Parquet file while proving tail_bytes avoids extra page-index GETs.
    let filters = vec![col("id").gte(lit(0i64))];
    let (morsels, stats) = remote.plan_morsels(None, &filters, 1024).unwrap();
    assert_eq!(stats.total_files, 24);
    assert_eq!(remote.loaded_manifest_count(), 6);
    assert_eq!(remote.parquet_footer_reads(), 24);
    assert!(
        probe.max_inflight.load(Ordering::Acquire) >= 2,
        "expected concurrent metadata fetches, saw max_inflight={}",
        probe.max_inflight.load(Ordering::Acquire)
    );
    // Every small Parquet file's footer + page index fits inside the 64 KiB tail fetch, so
    // `plan_morsels` must issue strictly 1 GET per Parquet file (0 extra page-index RTTs).
    {
        let gets = probe.parquet_gets.lock();
        assert_eq!(gets.len(), 24);
        for (file, &count) in gets.iter() {
            assert_eq!(
                count, 1,
                "expected 1 tail GET (zero extra page-index RTT) for {file}, got {count}"
            );
        }
    }

    let mut total_rows = 0usize;
    for m in &morsels {
        for batch in remote.read_morsel(m, 1024).unwrap() {
            total_rows += batch.num_rows;
        }
    }
    assert_eq!(total_rows, 6 * 120);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn repeated_text_key_deletes_filter_parquet_and_goose_morsels() {
    use crate::iceberg::metadata::IcebergDataFormat;
    use crate::stage_scan::decode_io_stage_scan;
    use crate::stage_scan::IoStageScanPayload;

    let schema = Schema::new(vec![Field::new("k", DataType::Utf8, false)]);
    let value = |i: usize| ScalarValue::Utf8(format!("out-of-line equality key {i}"));
    let batch = |values: &[ScalarValue]| {
        RowVector::new(
            Arc::new(schema.clone()),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Utf8, values).unwrap(),
            )],
        )
        .unwrap()
    };
    for format in [IcebergDataFormat::Parquet, IcebergDataFormat::Goose] {
        let dir = std::env::temp_dir().join(crate::new_run_id());
        IcebergTableWriter::write_table_with_data_format(
            &dir,
            &schema,
            &[batch(&(0..200).map(value).collect::<Vec<_>>())],
            None,
            200,
            &[],
            2,
            format,
        )
        .unwrap();
        let source = IcebergTableSource::open("t", &dir, None).unwrap();
        let wire = source.encode_stage_source(&[]).unwrap().unwrap();
        let (IoStageScanPayload::Iceberg(mut scan), _, _) = decode_io_stage_scan(&wire).unwrap()
        else {
            panic!("expected Iceberg stage scan");
        };
        for i in (0..200).step_by(2) {
            let path = dir.join(format!("delete-{i}.parquet"));
            crate::parquet_writer::write_parquet_file_with_field_ids(
                &path,
                &schema,
                &[1],
                &[batch(&[value(i)])],
                1,
            )
            .unwrap();
            let mut delete = scan.surviving_data[0].tracked.clone();
            delete.sequence_number += 1;
            delete.file.content = 2;
            delete.file.file_size_in_bytes = path.metadata().unwrap().len() as i64;
            delete.file.file_path = path.to_str().unwrap().to_owned();
            delete.file.file_format = "PARQUET".into();
            delete.file.record_count = 1;
            delete.file.equality_ids = vec![1];
            scan.applicable_eq_deletes.push(delete);
        }
        let source =
            IcebergTableSource::from_stage_scan("t", schema.clone(), scan, Default::default())
                .unwrap();
        for grain in [200, 8] {
            let (tasks, _) = source.plan_morsels(None, &[], grain).unwrap();
            super::deletes::ROW_KEY_READS.set(0);
            let mut rows = Vec::new();
            for task in tasks {
                for batch in source.read_morsel(&task, grain).unwrap() {
                    let batch = batch.compact();
                    rows.extend((0..batch.num_rows).map(|i| batch.column(0).get_scalar(i)));
                }
            }
            assert_eq!(super::deletes::ROW_KEY_READS.get(), 200);
            assert_eq!(rows, (1..200).step_by(2).map(value).collect::<Vec<_>>());
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}
