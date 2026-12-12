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
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use goose_io::DriverSinkWriter;
use goose_io::IcebergTableSource;
use goose_io::IcebergTableWriter;
use goose_io::PartitionConfig;
use goose_io::PartitionTransform;
use goose_io::PreadFile;
use goose_io::SinkConfig;
use goose_io::SinkFormat;
use goose_io::SinkWriteMode;
use goose_io::TableSource;
use goose_io::child_uri;
use goose_io::commit_sink;
use goose_io::iceberg::manifest::DataFileEntry;
use goose_io::iceberg::manifest::ManifestEntry;
use goose_io::iceberg::manifest::ManifestListEntry;
use goose_io::iceberg::manifest::read_manifest_file;
use goose_io::iceberg::manifest::read_manifest_list;
use goose_io::iceberg::manifest::write_manifest_file;
use goose_io::iceberg::manifest::write_manifest_list_with_meta;
use goose_io::iceberg::metadata::IcebergField;
use goose_io::iceberg::metadata::IcebergSchema;
use goose_io::iceberg::metadata::IcebergSnapshot;
use goose_io::iceberg::metadata::IcebergTableMetadata;
use goose_io::iceberg::metadata::PartitionField;
use goose_io::iceberg::metadata::PartitionSpec;
use goose_io::iceberg::metadata::path_to_file_uri;
use goose_io::iceberg::metadata::resolve_iceberg_path_with_location;
use goose_io::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
use goose_io::iceberg::writer::POS_DELETE_POS_FIELD_ID;
use goose_io::staging_dir_for;
use goose_io::write_parquet_file;
use goose_io::write_parquet_file_with_field_ids;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;

fn unique_dir(tag: &str) -> PathBuf {
    let nanos = goose_ir::GlobalContext::current()
        .now_system_time()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "goose-iceberg-interop-{tag}-{}-{nanos}",
        std::process::id()
    ))
}

fn scan_all_rows(
    src: &dyn TableSource,
    projection: Option<&[usize]>,
    filters: &[Expr],
) -> Vec<Vec<ScalarValue>> {
    let (morsels, _) = src.plan_morsels(projection, filters, 4096).unwrap();
    let mut rows = Vec::new();
    for m in &morsels {
        for batch in src.read_morsel(m, 1024).unwrap() {
            let compact = batch.compact();
            for r in 0..compact.num_rows {
                rows.push(compact.get_row(r));
            }
        }
    }
    rows
}

#[test]
fn writer_embeds_parquet_field_ids_absolute_uris_and_spec_metadata() {
    let dir = PathBuf::from(format!("writer-spec-{}", goose_io::new_run_id()));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("region", DataType::Utf8, true),
        Field::new("val", DataType::Float64, true),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[
                        ScalarValue::Int32(1),
                        ScalarValue::Int32(2),
                        ScalarValue::Int32(3),
                    ],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("us".into()),
                        ScalarValue::Utf8("eu".into()),
                        ScalarValue::Utf8("us".into()),
                    ],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Float64,
                    &[
                        ScalarValue::Float64(10.0),
                        ScalarValue::Float64(20.0),
                        ScalarValue::Null(DataType::Float64),
                    ],
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();

    // Test v3 write via DriverSinkWriter + commit_sink
    let mut cfg = SinkConfig::new(&dir);
    cfg.format = SinkFormat::Iceberg;
    cfg.write_mode = SinkWriteMode::Overwrite;
    cfg.partition_by = vec!["region".into()];
    let staging = staging_dir_for(&dir, "interop_run_1");
    let mut writer = DriverSinkWriter::new(cfg.clone(), (*schema).clone(), &staging, 0, 0).unwrap();
    writer.write_batch(&batch).unwrap();
    let outcome = writer.finish().unwrap();
    let summary = commit_sink(&cfg, &schema, vec![outcome]).unwrap();
    assert_eq!(summary.format_version, Some(3));
    assert_eq!(summary.rows_written, 3);

    // Inspect metadata.json for spec-required fields & file:// URIs
    let meta_raw = std::fs::read_to_string(dir.join("metadata/v1.metadata.json")).unwrap();
    let meta_json: serde_json::Value = serde_json::from_str(&meta_raw).unwrap();
    assert!(
        meta_json["location"]
            .as_str()
            .unwrap()
            .starts_with("file:///")
    );
    assert_eq!(meta_json["refs"]["main"]["type"], "branch");
    assert_eq!(meta_json["refs"]["main"]["snapshot-id"], 1);
    assert!(meta_json["snapshot-log"].as_array().unwrap().len() == 1);
    assert!(meta_json["properties"].is_object());
    assert!(
        meta_json["snapshots"][0]["manifest-list"]
            .as_str()
            .unwrap()
            .starts_with("file:///")
    );

    // Inspect manifest-list and manifest entries for file:// URIs and column stats
    let meta = IcebergTableMetadata::load_from_table_dir(&dir).unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap();
    let ml_path =
        resolve_iceberg_path_with_location(&dir, Some(&meta.location), &snap.manifest_list);
    let mlist = read_manifest_list(&ml_path).unwrap();
    assert_eq!(mlist.len(), 1);
    assert!(mlist[0].manifest_path.starts_with("file:///"));
    assert!(mlist[0].partitions.as_ref().is_some_and(|p| p.len() == 1));

    let m_path =
        resolve_iceberg_path_with_location(&dir, Some(&meta.location), &mlist[0].manifest_path);
    let entries = read_manifest_file(&m_path).unwrap();
    assert_eq!(entries.len(), 2);
    for entry in &entries {
        assert!(entry.data_file.file_path.starts_with("file:///"));
        assert!(!entry.data_file.column_sizes.is_empty());
        assert!(!entry.data_file.value_counts.is_empty());
        let pq_path = resolve_iceberg_path_with_location(
            &dir,
            Some(&meta.location),
            &entry.data_file.file_path,
        );
        let reader = SerializedFileReader::new(PreadFile::open(&pq_path).unwrap()).unwrap();
        let cols = reader.metadata().file_metadata().schema_descr().columns();
        assert_eq!(cols.len(), 3);
        assert_eq!(cols[0].self_type().get_basic_info().id(), 1);
        assert_eq!(cols[1].self_type().get_basic_info().id(), 2);
        assert_eq!(cols[2].self_type().get_basic_info().id(), 3);
    }

    // Relocate the table to a new directory and verify moved-table fallback resolution works!
    let moved = PathBuf::from(format!("writer-spec-moved-{}", goose_io::new_run_id()));
    std::fs::rename(&dir, &moved).unwrap();
    let moved_src = IcebergTableSource::open_location(
        "moved",
        moved.to_str().unwrap(),
        None,
        Default::default(),
    )
    .unwrap();
    assert!(moved_src.table_dir().is_absolute());
    assert_eq!(moved_src.partition_columns(), vec!["region".to_string()]);
    let rows = scan_all_rows(&moved_src, None, &[]);
    assert_eq!(rows.len(), 3);

    // Also test v2 positional delete Parquet file carries reserved Iceberg field IDs
    let v2_dir = unique_dir("v2-pos-del");
    IcebergTableWriter::write_table(&v2_dir, &schema, &[batch], None, 1024, &[(0, vec![1])])
        .unwrap();
    let del_path = v2_dir.join("data/deletes-00000.parquet");
    let del_reader = SerializedFileReader::new(PreadFile::open(&del_path).unwrap()).unwrap();
    let del_cols = del_reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .columns();
    assert_eq!(
        del_cols[0].self_type().get_basic_info().id(),
        POS_DELETE_FILE_PATH_FIELD_ID
    );
    assert_eq!(
        del_cols[1].self_type().get_basic_info().id(),
        POS_DELETE_POS_FIELD_ID
    );

    let _ = std::fs::remove_dir_all(&moved);
    let _ = std::fs::remove_dir_all(&v2_dir);
}

#[test]
fn reader_handles_external_schema_evolution_name_mapping_and_catalog_free_discovery() {
    let dir = unique_dir("external-evolved");
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::create_dir_all(dir.join("metadata")).unwrap();
    let table_uri = path_to_file_uri(&dir).unwrap();

    // File 1: older schema with:
    // - field_id=1 named "id" as Int32 (will be promoted to Int64)
    // - field_id=2 named "legacy_label" (will be renamed to "label")
    // - field_id=3 named "dropped_col" (will be dropped from current schema)
    // - reordered vs current schema: (legacy_label, dropped_col, id)
    // - missing field_id=4 ("score", added nullable) and field_id=5 ("tier", v3 initial-default)
    // - missing field_id=6 ("region", identity partition omitted from Parquet!)
    let old_schema = Arc::new(Schema::new(vec![
        Field::new("legacy_label", DataType::Utf8, true),
        Field::new("dropped_col", DataType::Utf8, true),
        Field::new("id", DataType::Int32, false),
    ]));
    let old_batch = RowVector::new(
        Arc::clone(&old_schema),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("alpha".into()),
                        ScalarValue::Utf8("beta".into()),
                    ],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("trash1".into()),
                        ScalarValue::Utf8("trash2".into()),
                    ],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[ScalarValue::Int32(10), ScalarValue::Int32(20)],
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    let f1_rel = "data/file1.parquet";
    write_parquet_file_with_field_ids(
        &dir.join(f1_rel),
        &old_schema,
        &[2, 3, 1],
        &[old_batch],
        1024,
    )
    .unwrap();

    // File 2: legacy external Parquet file WITHOUT any `PARQUET:field_id`s, mapped via
    // `schema.name-mapping.default` (`old_id` -> 1, `old_lbl` -> 2, `score_f32` -> 4 promoted
    // Float32->Float64)
    let legacy_schema = Arc::new(Schema::new(vec![
        Field::new("old_id", DataType::Int64, false),
        Field::new("old_lbl", DataType::Utf8, true),
        Field::new("score_f32", DataType::Float32, true),
        Field::new("tier", DataType::Utf8, true),
    ]));
    let legacy_batch = RowVector::new(
        Arc::clone(&legacy_schema),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(30)]).unwrap()),
            Arc::new(
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("gamma".into())])
                    .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(&DataType::Float32, &[ScalarValue::Float32(12.5)]).unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("old field".into())])
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    let f2_rel = "data/file2.parquet";
    write_parquet_file(&dir.join(f2_rel), &legacy_schema, &[legacy_batch], 1024).unwrap();

    // Current evolved Iceberg v3 schema (with an unrelated nested field in an older unused schema
    // to verify complex JSON types in historical schemas never break metadata parsing!).
    let old_unused_schema = IcebergSchema {
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![
            IcebergField {
                id: 1,
                name: "id".into(),
                required: true,
                field_type: serde_json::json!("int"),
                initial_default: None,
                write_default: None,
            },
            IcebergField {
                id: 99,
                name: "nested_meta".into(),
                required: false,
                field_type: serde_json::json!({
                    "type": "struct",
                    "fields": [{"id": 100, "name": "k", "required": false, "type": "string"}]
                }),
                initial_default: None,
                write_default: None,
            },
        ],
    };
    let cur_schema = IcebergSchema {
        schema_type: "struct".into(),
        schema_id: 1,
        fields: vec![
            IcebergField {
                id: 1,
                name: "id".into(),
                required: true,
                field_type: serde_json::json!("long"),
                initial_default: None,
                write_default: None,
            },
            IcebergField {
                id: 2,
                name: "label".into(),
                required: false,
                field_type: serde_json::json!("string"),
                initial_default: None,
                write_default: None,
            },
            IcebergField {
                id: 4,
                name: "score".into(),
                required: false,
                field_type: serde_json::json!("double"),
                initial_default: None,
                write_default: None,
            },
            IcebergField {
                id: 5,
                name: "tier".into(),
                required: true,
                field_type: serde_json::json!("string"),
                initial_default: Some(serde_json::json!("gold")),
                write_default: None,
            },
            IcebergField {
                id: 6,
                name: "region".into(),
                required: false,
                field_type: serde_json::json!("string"),
                initial_default: None,
                write_default: None,
            },
        ],
    };
    let part_spec = PartitionSpec {
        spec_id: 0,
        fields: vec![PartitionField {
            source_id: 6,
            field_id: 1000,
            name: "region".into(),
            transform: "identity".into(),
        }],
    };

    // Verify single-slash local file URIs such as `file:/abs/path`.
    let java_uri_f1 = format!("file:{}", dir.join(f1_rel).display());
    let f2_uri = child_uri(&table_uri, f2_rel);
    let m_rel = "metadata/m1.avro";
    let entries = vec![
        ManifestEntry {
            status: 1,
            snapshot_id: Some(10),
            sequence_number: None, // inherited from manifest
            file_sequence_number: None,
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: java_uri_f1,
                file_format: "PARQUET".into(),
                partition: HashMap::from([("region".into(), Some(ScalarValue::Utf8("us".into())))]),
                record_count: 2,
                file_size_in_bytes: std::fs::metadata(dir.join(f1_rel)).unwrap().len() as i64,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                split_offsets: Vec::new(),
                equality_ids: Vec::new(),
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        },
        ManifestEntry {
            status: 1,
            snapshot_id: Some(10),
            sequence_number: Some(1),
            file_sequence_number: Some(1),
            first_row_id: None,
            data_file: DataFileEntry {
                content: 0,
                file_path: f2_uri,
                file_format: "PARQUET".into(),
                partition: HashMap::from([("region".into(), Some(ScalarValue::Utf8("eu".into())))]),
                record_count: 1,
                file_size_in_bytes: std::fs::metadata(dir.join(f2_rel)).unwrap().len() as i64,
                column_sizes: HashMap::new(),
                value_counts: HashMap::new(),
                null_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                split_offsets: Vec::new(),
                equality_ids: Vec::new(),
                referenced_data_file: None,
                content_offset: None,
                content_size_in_bytes: None,
            },
        },
    ];
    write_manifest_file(&dir.join(m_rel), &cur_schema, Some(&part_spec), &entries).unwrap();
    let ml_rel = "metadata/snap-10-ml.avro";
    write_manifest_list_with_meta(
        &dir.join(ml_rel),
        &[ManifestListEntry {
            manifest_path: child_uri(&table_uri, m_rel),
            manifest_length: std::fs::metadata(dir.join(m_rel)).unwrap().len() as i64,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 10,
            added_files_count: 2,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: Some(3),
            existing_rows_count: Some(0),
            deleted_rows_count: 0,
            partitions: None,
            first_row_id: Some(0),
        }],
        3,
        10,
        None,
        1,
    )
    .unwrap();

    let mut props = HashMap::new();
    props.insert(
        "schema.name-mapping.default".into(),
        serde_json::json!([
            {"field-id": 1, "names": ["old_id"]},
            {"field-id": 2, "names": ["old_lbl"]},
            {"field-id": 4, "names": ["score_f32"]},
            {"field-id": 3, "names": ["tier"]}
        ])
        .to_string(),
    );

    let meta = IcebergTableMetadata {
        format_version: 3,
        table_uuid: "00000000-0000-4000-8000-000000000001".into(),
        location: table_uri.clone(),
        last_sequence_number: 1,
        last_updated_ms: 1_700_000_000_000,
        last_column_id: 100,
        current_schema_id: 1,
        schemas: vec![old_unused_schema, cur_schema],
        default_spec_id: 0,
        partition_specs: vec![part_spec],
        properties: props,
        current_snapshot_id: Some(10),
        snapshots: vec![IcebergSnapshot {
            snapshot_id: 10,
            parent_snapshot_id: None,
            sequence_number: 1,
            timestamp_ms: 1_700_000_000_000,
            manifest_list: child_uri(&table_uri, ml_rel),
            schema_id: Some(1),
            summary: HashMap::new(),
            first_row_id: Some(0),
            added_rows: Some(3),
        }],
        next_row_id: Some(3),
        extra: HashMap::new(),
    };
    // Write `00002-<uuid>.metadata.json` without a `version-hint.text` file.
    std::fs::write(
        dir.join("metadata/00002-abcd1234-0000-4000-8000-000000000002.metadata.json"),
        serde_json::to_vec_pretty(&meta).unwrap(),
    )
    .unwrap();

    let src = IcebergTableSource::open("ext_evolved", &dir, None).unwrap();
    let mut rows = scan_all_rows(&src, None, &[]);
    rows.sort_by(|a, b| a[0].cmp(&b[0]));
    assert_eq!(
        rows,
        vec![
            vec![
                ScalarValue::Int64(10),
                ScalarValue::Utf8("alpha".into()),
                ScalarValue::Null(DataType::Float64),
                ScalarValue::Utf8("gold".into()),
                ScalarValue::Utf8("us".into()),
            ],
            vec![
                ScalarValue::Int64(20),
                ScalarValue::Utf8("beta".into()),
                ScalarValue::Null(DataType::Float64),
                ScalarValue::Utf8("gold".into()),
                ScalarValue::Utf8("us".into()),
            ],
            vec![
                ScalarValue::Int64(30),
                ScalarValue::Utf8("gamma".into()),
                ScalarValue::Float64(12.5),
                ScalarValue::Utf8("gold".into()),
                ScalarValue::Utf8("eu".into()),
            ],
        ]
    );

    // Filter pushdown on promoted column (`id > 15`) + unprojected filter on renamed column (`label
    // = 'beta'`)
    let filter_promoted = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: goose_ir::ColumnId::UNBOUND,
            qualifier: None,
            name: "id".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(15))),
        data_type: DataType::Boolean,
    };
    let mut filtered = scan_all_rows(&src, Some(&[0, 1, 4]), &[filter_promoted]);
    filtered.sort_by(|a, b| a[0].cmp(&b[0]));
    assert_eq!(
        filtered,
        vec![
            vec![
                ScalarValue::Int64(20),
                ScalarValue::Utf8("beta".into()),
                ScalarValue::Utf8("us".into()),
            ],
            vec![
                ScalarValue::Int64(30),
                ScalarValue::Utf8("gamma".into()),
                ScalarValue::Utf8("eu".into()),
            ],
        ]
    );

    let filter_renamed = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: goose_ir::ColumnId::UNBOUND,
            qualifier: None,
            name: "label".into(),
            data_type: DataType::Utf8,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Utf8("beta".into()))),
        data_type: DataType::Boolean,
    };
    // Project only `id` (unprojected filter column `label`!)
    let unproj_filtered = scan_all_rows(&src, Some(&[0]), &[filter_renamed]);
    assert_eq!(unproj_filtered, vec![vec![ScalarValue::Int64(20)]]);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn reader_handles_equality_deletes_and_pos_deletes_with_extra_columns() {
    let dir = unique_dir("eq-and-pos-deletes");
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::create_dir_all(dir.join("metadata")).unwrap();
    let table_uri = path_to_file_uri(&dir).unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("tag", DataType::Utf8, true),
    ]));
    // Data file 1 (seq=1): rows (1, "a"), (2, NULL), (3, "c"), (4, "d")
    let b1 = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[
                        ScalarValue::Int32(1),
                        ScalarValue::Int32(2),
                        ScalarValue::Int32(3),
                        ScalarValue::Int32(4),
                    ],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("a".into()),
                        ScalarValue::Null(DataType::Utf8),
                        ScalarValue::Utf8("c".into()),
                        ScalarValue::Utf8("d".into()),
                    ],
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    let d1_rel = "data/d1.parquet";
    write_parquet_file_with_field_ids(&dir.join(d1_rel), &schema, &[1, 2], &[b1], 1024).unwrap();
    let d1_uri = child_uri(&table_uri, d1_rel);

    // Data file 2 (seq=2): re-inserts (1, "a") at seq=2 — MUST NOT be deleted by eq_del at seq=2!
    let b2 = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)]).unwrap()),
            Arc::new(
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("a".into())]).unwrap(),
            ),
        ],
    )
    .unwrap();
    let d2_rel = "data/d2.parquet";
    write_parquet_file_with_field_ids(&dir.join(d2_rel), &schema, &[1, 2], &[b2], 1024).unwrap();
    let d2_uri = child_uri(&table_uri, d2_rel);

    // Equality delete file (seq=2, equality_ids=[1, 2]): deletes (1, "a") AND (2, NULL) (testing
    // NULL == NULL!)
    let eq_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[ScalarValue::Int32(1), ScalarValue::Int32(2)],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("a".into()),
                        ScalarValue::Null(DataType::Utf8),
                    ],
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    let eq_rel = "data/eq_del.parquet";
    write_parquet_file_with_field_ids(&dir.join(eq_rel), &schema, &[1, 2], &[eq_batch], 1024)
        .unwrap();
    let eq_uri = child_uri(&table_uri, eq_rel);

    // The position delete file at sequence 2 includes the optional `row` column.
    // Delete row 2 (`id=3`) from d1.
    let pos_schema = Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("pos", DataType::Int64, false),
        Field::new("extra_row_col", DataType::Utf8, true),
    ]));
    let pos_batch = RowVector::new(
        Arc::clone(&pos_schema),
        vec![
            Arc::new(
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(d1_uri.clone())])
                    .unwrap(),
            ),
            Arc::new(Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(2)]).unwrap()),
            Arc::new(
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("ignored".into())])
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    let pos_rel = "data/pos_del.parquet";
    write_parquet_file_with_field_ids(
        &dir.join(pos_rel),
        &pos_schema,
        &[
            POS_DELETE_FILE_PATH_FIELD_ID,
            POS_DELETE_POS_FIELD_ID,
            2_147_483_544,
        ],
        &[pos_batch],
        1024,
    )
    .unwrap();
    let pos_uri = child_uri(&table_uri, pos_rel);

    let ice_schema = IcebergSchema {
        schema_type: "struct".into(),
        schema_id: 0,
        fields: vec![
            IcebergField {
                id: 1,
                name: "id".into(),
                required: true,
                field_type: serde_json::json!("int"),
                initial_default: None,
                write_default: None,
            },
            IcebergField {
                id: 2,
                name: "tag".into(),
                required: false,
                field_type: serde_json::json!("string"),
                initial_default: None,
                write_default: None,
            },
        ],
    };
    let empty_spec = PartitionSpec {
        spec_id: 0,
        fields: Vec::new(),
    };

    let data_m_rel = "metadata/data_m.avro";
    write_manifest_file(
        &dir.join(data_m_rel),
        &ice_schema,
        Some(&empty_spec),
        &[
            ManifestEntry {
                status: 1,
                snapshot_id: Some(1),
                sequence_number: Some(1),
                file_sequence_number: Some(1),
                first_row_id: None,
                data_file: DataFileEntry {
                    content: 0,
                    file_path: d1_uri,
                    file_format: "PARQUET".into(),
                    partition: HashMap::new(),
                    record_count: 4,
                    file_size_in_bytes: std::fs::metadata(dir.join(d1_rel)).unwrap().len() as i64,
                    column_sizes: HashMap::new(),
                    value_counts: HashMap::new(),
                    null_value_counts: HashMap::new(),
                    lower_bounds: HashMap::new(),
                    upper_bounds: HashMap::new(),
                    split_offsets: Vec::new(),
                    equality_ids: Vec::new(),
                    referenced_data_file: None,
                    content_offset: None,
                    content_size_in_bytes: None,
                },
            },
            ManifestEntry {
                status: 1,
                snapshot_id: Some(2),
                sequence_number: Some(2),
                file_sequence_number: Some(2),
                first_row_id: None,
                data_file: DataFileEntry {
                    content: 0,
                    file_path: d2_uri,
                    file_format: "PARQUET".into(),
                    partition: HashMap::new(),
                    record_count: 1,
                    file_size_in_bytes: std::fs::metadata(dir.join(d2_rel)).unwrap().len() as i64,
                    column_sizes: HashMap::new(),
                    value_counts: HashMap::new(),
                    null_value_counts: HashMap::new(),
                    lower_bounds: HashMap::new(),
                    upper_bounds: HashMap::new(),
                    split_offsets: Vec::new(),
                    equality_ids: Vec::new(),
                    referenced_data_file: None,
                    content_offset: None,
                    content_size_in_bytes: None,
                },
            },
        ],
    )
    .unwrap();

    let del_m_rel = "metadata/del_m.avro";
    write_manifest_file(
        &dir.join(del_m_rel),
        &ice_schema,
        Some(&empty_spec),
        &[
            ManifestEntry {
                status: 1,
                snapshot_id: Some(2),
                sequence_number: Some(2),
                file_sequence_number: Some(2),
                first_row_id: None,
                data_file: DataFileEntry {
                    content: 2,
                    file_path: eq_uri,
                    file_format: "PARQUET".into(),
                    partition: HashMap::new(),
                    record_count: 2,
                    file_size_in_bytes: std::fs::metadata(dir.join(eq_rel)).unwrap().len() as i64,
                    column_sizes: HashMap::new(),
                    value_counts: HashMap::new(),
                    null_value_counts: HashMap::new(),
                    lower_bounds: HashMap::new(),
                    upper_bounds: HashMap::new(),
                    split_offsets: Vec::new(),
                    equality_ids: vec![1, 2],
                    referenced_data_file: None,
                    content_offset: None,
                    content_size_in_bytes: None,
                },
            },
            ManifestEntry {
                status: 1,
                snapshot_id: Some(2),
                sequence_number: Some(2),
                file_sequence_number: Some(2),
                first_row_id: None,
                data_file: DataFileEntry {
                    content: 1,
                    file_path: pos_uri,
                    file_format: "PARQUET".into(),
                    partition: HashMap::new(),
                    record_count: 1,
                    file_size_in_bytes: std::fs::metadata(dir.join(pos_rel)).unwrap().len() as i64,
                    column_sizes: HashMap::new(),
                    value_counts: HashMap::new(),
                    null_value_counts: HashMap::new(),
                    lower_bounds: HashMap::new(),
                    upper_bounds: HashMap::new(),
                    split_offsets: Vec::new(),
                    equality_ids: Vec::new(),
                    referenced_data_file: None,
                    content_offset: None,
                    content_size_in_bytes: None,
                },
            },
        ],
    )
    .unwrap();

    let ml_rel = "metadata/ml.avro";
    write_manifest_list_with_meta(
        &dir.join(ml_rel),
        &[
            ManifestListEntry {
                manifest_path: child_uri(&table_uri, data_m_rel),
                manifest_length: std::fs::metadata(dir.join(data_m_rel)).unwrap().len() as i64,
                partition_spec_id: 0,
                content: 0,
                sequence_number: 2,
                min_sequence_number: 1,
                added_snapshot_id: 2,
                added_files_count: 2,
                existing_files_count: 0,
                deleted_files_count: 0,
                added_rows_count: Some(5),
                existing_rows_count: Some(0),
                deleted_rows_count: 0,
                partitions: None,
                first_row_id: None,
            },
            ManifestListEntry {
                manifest_path: child_uri(&table_uri, del_m_rel),
                manifest_length: std::fs::metadata(dir.join(del_m_rel)).unwrap().len() as i64,
                partition_spec_id: 0,
                content: 1,
                sequence_number: 2,
                min_sequence_number: 2,
                added_snapshot_id: 2,
                added_files_count: 2,
                existing_files_count: 0,
                deleted_files_count: 0,
                added_rows_count: Some(3),
                existing_rows_count: Some(0),
                deleted_rows_count: 0,
                partitions: None,
                first_row_id: None,
            },
        ],
        2,
        2,
        None,
        2,
    )
    .unwrap();

    let meta = IcebergTableMetadata {
        format_version: 2,
        table_uuid: "00000000-0000-4000-8000-000000000002".into(),
        location: table_uri.clone(),
        last_sequence_number: 2,
        last_updated_ms: 1_700_000_000_000,
        last_column_id: 2,
        current_schema_id: 0,
        schemas: vec![ice_schema],
        default_spec_id: 0,
        partition_specs: vec![empty_spec],
        properties: HashMap::new(),
        current_snapshot_id: Some(2),
        snapshots: vec![IcebergSnapshot {
            snapshot_id: 2,
            parent_snapshot_id: None,
            sequence_number: 2,
            timestamp_ms: 1_700_000_000_000,
            manifest_list: child_uri(&table_uri, ml_rel),
            schema_id: Some(0),
            summary: HashMap::new(),
            first_row_id: None,
            added_rows: None,
        }],
        next_row_id: None,
        extra: HashMap::new(),
    };
    let meta_path = dir.join("metadata/00002-eqdel.metadata.json");
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();

    // Open directly via metadata.json path too!
    let src = IcebergTableSource::open("eq_del_tbl", &meta_path, None).unwrap();
    let mut rows = scan_all_rows(&src, None, &[]);
    rows.sort_by(|a, b| a[0].cmp(&b[0]));
    // Surviving rows:
    // - from d1 (seq=1): (4, "d") only! ((1,"a") & (2,NULL) eq-deleted; (3,"c") pos-deleted)
    // - from d2 (seq=2): (1, "a") survives because d2.seq (2) is NOT < eq_del.seq (2)!
    assert_eq!(
        rows,
        vec![
            vec![ScalarValue::Int32(1), ScalarValue::Utf8("a".into())],
            vec![ScalarValue::Int32(4), ScalarValue::Utf8("d".into())],
        ]
    );

    // Empty projection (`COUNT(*)`) must STILL evaluate equality deletes & position deletes!
    let count_rows = scan_all_rows(&src, Some(&[]), &[]);
    assert_eq!(count_rows.len(), 2);

    // A schema-only commit drops the equality key 'tag' and promotes/renames 'id'.
    // Current scans use the new schema and must still load the dropped key by ID.
    let mut evolved = meta.clone();
    let mut cur = evolved.current_schema().unwrap().clone();
    cur.schema_id += 1;
    cur.fields.truncate(1);
    cur.fields[0].name = "new_id".into();
    cur.fields[0].field_type = serde_json::json!("long");
    evolved.current_schema_id = cur.schema_id;
    evolved.schemas.push(cur);
    std::fs::write(&meta_path, serde_json::to_vec_pretty(&evolved).unwrap()).unwrap();
    let current = IcebergTableSource::open("current", &meta_path, None).unwrap();
    assert_eq!(current.schema().len(), 1);
    assert_eq!(current.field_ids(), vec![1]);
    let mut result = scan_all_rows(&current, None, &[]);
    result.sort();
    assert_eq!(
        result,
        vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(4)]]
    );
    assert_eq!(scan_all_rows(&current, Some(&[]), &[]).len(), 2);
    let historical = IcebergTableSource::open("historical", &meta_path, Some(2)).unwrap();
    assert_eq!(historical.schema().len(), 2);

    // Rewrite the newer file first. The older, untouched file still needs both deletes.
    // Only rewriting that older file makes the unscoped position file and equality file obsolete.
    let cfg = goose_io::DataCompactionConfig {
        target_file_size_bytes: 1,
        force_rewrite_all: true,
        ..Default::default()
    };
    for (rel, remaining_deletes) in [(d2_rel, 2), (d1_rel, 0)] {
        let mut plan = goose_io::plan_data_compaction(&dir, &cfg).unwrap();
        plan.groups
            .retain(|g| g.input_file_paths.iter().any(|p| p.ends_with(rel)));
        assert_eq!(plan.groups.len(), 1);
        let g = &plan.groups[0];
        let run_id = goose_io::new_run_id();
        let task = goose_io::CompactionGroupTask {
            table_dir: dir.clone(),
            table_location: None,
            storage_credentials: Vec::new(),
            base_snapshot_id: plan.base_snapshot_id,
            group_id: g.group_id,
            partition_spec_id: g.partition_spec_id,
            input_file_paths: g.input_file_paths.clone(),
            target_file_size_bytes: 1,
            sort_by: vec![],
            encoder: cfg.encoder.clone(),
            staging_dir: staging_dir_for(&dir, &run_id),
            run_id,
            worker_id: 0,
        };
        let output = goose_io::execute_compaction_group(&task).unwrap();
        goose_io::commit_data_compaction(&plan, vec![output]).unwrap();
        let src = IcebergTableSource::open("partial", &dir, None).unwrap();
        assert_eq!(src.delete_file_count(), remaining_deletes);
        let mut result = scan_all_rows(&src, None, &[]);
        result.sort();
        assert_eq!(
            result,
            vec![vec![ScalarValue::Int64(1)], vec![ScalarValue::Int64(4)]]
        );
    }

    // Partitioned v3 Puffin DV check with year transform
    let dv_dir = unique_dir("v3-dv-year");
    let date_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("dt", DataType::Date32, false),
    ]));
    let date_batch = RowVector::new(
        Arc::clone(&date_schema),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[ScalarValue::Int32(1), ScalarValue::Int32(2)],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Date32,
                    &[ScalarValue::Date32(19000), ScalarValue::Date32(19001)],
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    IcebergTableWriter::write_table_v3(
        &dv_dir,
        &date_schema,
        &[date_batch],
        Some(PartitionConfig {
            source_col: "dt".into(),
            partition_field_name: "dt_year".into(),
            transform: PartitionTransform::Year,
        }),
        1024,
        &[(0, vec![0])],
    )
    .unwrap();
    let dv_src = IcebergTableSource::open("dv_year", &dv_dir, None).unwrap();
    let dv_rows = scan_all_rows(&dv_src, None, &[]);
    assert_eq!(
        dv_rows,
        vec![vec![ScalarValue::Int32(2), ScalarValue::Date32(19001)]]
    );

    let _ = Path::new(&dir);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&dv_dir);
}

#[test]
fn local_uris_and_timestamp_defaults_are_unambiguous() {
    use goose_io::iceberg::metadata::parse_iceberg_default_value;
    use goose_io::iceberg::metadata::resolve_iceberg_path;
    let dir = unique_dir("uri # % 中文");
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["x y", "x%20y", "#数据"] {
        let path = dir.join(name);
        std::fs::write(&path, name).unwrap();
    }
    for name in ["x y", "x%20y", "#数据"] {
        let path = dir.join(name);
        assert_eq!(
            resolve_iceberg_path(&dir, &path_to_file_uri(&path).unwrap()),
            path.canonicalize().unwrap()
        );
    }
    let parse =
        |s: &str| parse_iceberg_default_value(&serde_json::json!(s), &DataType::TimestampMicros);
    assert_eq!(
        parse("1970-01-01T01:00:00.123456+01:00").unwrap(),
        ScalarValue::TimestampMicros(123456)
    );
    assert!(parse("1970-02-31T00:00:00").is_err());
    assert!(parse("1970-01-01T00:00:00.1junk").is_err());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn all_parquet_decimal_encodings_preserve_nulls_sign_and_row_group_bounds() {
    use goose_io::ParquetTableSource;
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::data_type::FixedLenByteArray;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = unique_dir("decimal-physical");
    std::fs::create_dir_all(&dir).unwrap();
    for (name, physical) in [
        ("i32", "INT32"),
        ("i64", "INT64"),
        ("fixed", "FIXED_LEN_BYTE_ARRAY(4)"),
        ("bytes", "BYTE_ARRAY"),
    ] {
        let path = dir.join(format!("{name}.parquet"));
        let message = parse_message_type(&format!(
            "message r {{ OPTIONAL {physical} d (DECIMAL(9,2)); }}"
        ))
        .unwrap();
        let mut writer = SerializedFileWriter::new(
            std::fs::File::create(&path).unwrap(),
            Arc::new(message),
            Default::default(),
        )
        .unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let levels = Some(&[1, 0, 1][..]);
        match column.untyped() {
            ColumnWriter::Int32ColumnWriter(w) => {
                w.write_batch(&[-129, 258], levels, None).unwrap()
            }
            ColumnWriter::Int64ColumnWriter(w) => {
                w.write_batch(&[-129, 258], levels, None).unwrap()
            }
            ColumnWriter::FixedLenByteArrayColumnWriter(w) => w
                .write_batch(
                    &[-129i32, 258].map(|c| FixedLenByteArray::from(c.to_be_bytes().to_vec())),
                    levels,
                    None,
                )
                .unwrap(),
            ColumnWriter::ByteArrayColumnWriter(w) => w
                .write_batch(
                    &[-129i128, 258]
                        .map(|c| ByteArray::from(goose_ir::decimal::minimal_be_bytes(c))),
                    levels,
                    None,
                )
                .unwrap(),
            _ => unreachable!(),
        };
        column.close().unwrap();
        group.close().unwrap();
        writer.close().unwrap();

        let source = ParquetTableSource::open(name, vec![path.clone()]).unwrap();
        let expected = vec![
            ScalarValue::Decimal128(-129, 9, 2),
            ScalarValue::Null(DataType::Decimal(9, 2)),
            ScalarValue::Decimal128(258, 9, 2),
        ];
        let (morsels, _) = source.plan_morsels(None, &[], 10).unwrap();
        let mut rows = Vec::new();
        for m in morsels {
            for b in source.read_morsel(&m, 2).unwrap() {
                let b = b.compact();
                for i in 0..b.num_rows {
                    rows.push(b.column(0).get_scalar(i));
                }
            }
        }
        assert_eq!(rows, expected, "{name}");
        let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
        let stats = goose_io::parquet_reader::extract_rg_stats(
            reader.metadata().row_group(0),
            source.schema(),
        );
        let stats = stats[0].as_ref().unwrap();
        assert_eq!(stats.min.as_ref(), Some(&expected[0]), "{name}");
        assert_eq!(stats.max.as_ref(), Some(&expected[2]), "{name}");
        assert_eq!(stats.null_count, Some(1));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn iceberg_decimal_identity_partition_and_bounds_round_trip() {
    let dir = unique_dir("decimal-iceberg");
    let dt = DataType::Decimal(38, 9);
    let schema = Arc::new(Schema::new(vec![Field::new("price", dt.clone(), true)]));
    let large = ScalarValue::Decimal128(98765432109876543210987654321098765, 38, 9);
    let small = ScalarValue::Decimal128(-129, 38, 9);
    let expected = vec![small.clone(), large.clone()];
    let col = Vector::from_scalars(&dt, &expected).unwrap();
    let batch = RowVector::new(schema.clone(), vec![Arc::new(col)]).unwrap();
    IcebergTableWriter::write_table_v3(
        &dir,
        &schema,
        &[batch],
        Some(PartitionConfig {
            source_col: "price".into(),
            partition_field_name: "price_part".into(),
            transform: PartitionTransform::Identity,
        }),
        2,
        &[],
    )
    .unwrap();
    let source = IcebergTableSource::open("prices", &dir, None).unwrap();
    let mut got = Vec::new();
    for m in source.plan_morsels(None, &[], 2).unwrap().0 {
        for b in source.read_morsel(&m, 2).unwrap() {
            for i in 0..b.num_rows {
                got.push(b.column(0).get_scalar(i));
            }
        }
    }
    got.sort();
    assert_eq!(got, expected);
    use goose_io::iceberg::manifest::decode_iceberg_bound;
    use goose_io::iceberg::manifest::encode_iceberg_bound;
    for value in &expected {
        let bytes = encode_iceberg_bound(value).unwrap();
        assert_eq!(decode_iceberg_bound(&bytes, &dt).as_ref(), Some(value));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn shredded_variant_merges_residual_objects_and_nested_arrays() {
    use parquet::basic::LogicalType;
    use parquet::basic::Repetition;
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet::data_type::Int32Type;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::types::Type;
    let fields = parquet::schema::parser::parse_message_type(
        "message fields {
        REQUIRED BINARY metadata;
        OPTIONAL BINARY value;
        OPTIONAL GROUP typed_value {
            REQUIRED GROUP tags {
                OPTIONAL GROUP typed_value (LIST) {
                    REPEATED GROUP list {
                        REQUIRED GROUP element {
                            OPTIONAL BINARY value;
                            OPTIONAL INT32 typed_value;
                        }
                    }
                }
            }
            REQUIRED GROUP absent { OPTIONAL INT32 typed_value; }
            REQUIRED GROUP present { OPTIONAL BINARY value; }
        }
    }",
    )
    .unwrap();
    let variant = Type::group_type_builder("payload")
        .with_logical_type(Some(LogicalType::variant(Some(1))))
        .with_repetition(Repetition::REQUIRED)
        .with_fields(fields.get_fields().to_vec())
        .build()
        .unwrap();
    let schema = Type::group_type_builder("root")
        .with_fields(vec![Arc::new(variant)])
        .build()
        .unwrap();
    let mut bytes = vec![];
    let mut writer =
        SerializedFileWriter::new(&mut bytes, Arc::new(schema), Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    // Sorted dictionary: absent, present, tags, x. The residual object is {"x": true}.
    for (data, defs, reps) in [
        (
            vec![[&[1, 4, 0, 6, 13, 17, 18][..], b"absentpresenttagsx"].concat()],
            None,
            None,
        ),
        (vec![vec![2, 1, 3, 0, 1, 4]], Some(vec![1]), None),
        (
            vec![vec![0], vec![5, b'z']],
            Some(vec![3, 4, 4]),
            Some(vec![0, 1, 1]),
        ),
    ] {
        let mut col = group.next_column().unwrap().unwrap();
        col.typed::<ByteArrayType>()
            .write_batch(
                &data.into_iter().map(ByteArray::from).collect::<Vec<_>>(),
                defs.as_deref(),
                reps.as_deref(),
            )
            .unwrap();
        col.close().unwrap();
    }
    let mut col = group.next_column().unwrap().unwrap();
    col.typed::<Int32Type>()
        .write_batch(&[4], Some(&[4, 3, 3]), Some(&[0, 1, 1]))
        .unwrap();
    col.close().unwrap();
    let mut col = group.next_column().unwrap().unwrap();
    col.typed::<Int32Type>()
        .write_batch(&[], Some(&[1]), None)
        .unwrap();
    col.close().unwrap();
    let mut col = group.next_column().unwrap().unwrap();
    col.typed::<ByteArrayType>()
        .write_batch(&[ByteArray::from(vec![0])], Some(&[2]), None)
        .unwrap();
    col.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();
    let table = goose_io::ParquetTableSource::from_bytes("shredded", bytes.into()).unwrap();
    assert_eq!(
        scan_all_rows(&table, Some(&[0]), &[]),
        vec![vec![ScalarValue::Variant(
            goose_ir::variant::parse_json(r#"{"x":true,"tags":[4,null,"z"],"present":null}"#)
                .unwrap()
        )]]
    );
}

/// Writes two RowGroups of `(id, full)` and removes the `id` statistics from the
/// second one, as a writer that skips statistics for some RowGroups would.
fn write_partial_stats_parquet(path: &Path) {
    use parquet::column::writer::ColumnWriter;
    use parquet::file::metadata::ParquetMetaDataWriter;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let message =
        parse_message_type("message r { OPTIONAL INT64 id; OPTIONAL INT64 full; }").unwrap();
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build();
    let mut writer = SerializedFileWriter::new(
        std::fs::File::create(path).unwrap(),
        Arc::new(message),
        Arc::new(props),
    )
    .unwrap();
    // Each RowGroup lists `(non-null values, definition levels)` for `id` and then `full`.
    let both_present: [(&[i64], &[i16]); 2] = [(&[1, 2, 3], &[1, 1, 1]), (&[1, 2, 3], &[1, 1, 1])];
    let with_null: [(&[i64], &[i16]); 2] = [(&[100, 200], &[1, 0, 1]), (&[4, 5], &[1, 0, 1])];
    for columns in [both_present, with_null] {
        let mut group = writer.next_row_group().unwrap();
        for (values, levels) in columns {
            let mut column = group.next_column().unwrap().unwrap();
            let ColumnWriter::Int64ColumnWriter(w) = column.untyped() else {
                unreachable!()
            };
            w.write_batch(values, Some(levels), None).unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
    }
    let mut metadata = writer.close().unwrap().into_builder();
    let mut groups = metadata.take_row_groups();
    let mut second = groups.pop().unwrap().into_builder();
    let mut columns = second.take_columns();
    columns[0] = columns[0]
        .clone()
        .into_builder()
        .clear_statistics()
        .build()
        .unwrap();
    groups.push(second.set_column_metadata(columns).build().unwrap());
    let metadata = metadata.set_row_groups(groups).build();
    // Keep the generated pages and replace only the footer.
    let mut bytes = std::fs::read(path).unwrap();
    let end = bytes.len() - 8;
    let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    bytes.truncate(end - footer_len);
    ParquetMetaDataWriter::new(&mut bytes, &metadata)
        .finish()
        .unwrap();
    std::fs::write(path, bytes).unwrap();
}

fn int64_filter(column: &str, op: BinaryOp, value: i64) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(goose_ir::col(column)),
        op,
        right: Box::new(goose_ir::lit(ScalarValue::Int64(value))),
        data_type: DataType::Boolean,
    }
}

#[test]
fn manifest_omits_bounds_when_a_row_group_lacks_statistics() {
    use goose_io::iceberg::manifest::encode_iceberg_bound;
    use goose_io::iceberg::writer::IcebergCommitMode;
    use goose_io::iceberg::writer::IcebergStagedFile;

    let dir = unique_dir("partial-row-group-stats");
    std::fs::create_dir_all(&dir).unwrap();
    let staged_path = dir.join("staged.parquet");
    write_partial_stats_parquet(&staged_path);
    let reader = SerializedFileReader::new(PreadFile::open(&staged_path).unwrap()).unwrap();
    assert_eq!(reader.metadata().num_row_groups(), 2);
    assert!(
        reader
            .metadata()
            .row_group(0)
            .column(0)
            .statistics()
            .is_some()
    );
    assert!(
        reader
            .metadata()
            .row_group(1)
            .column(0)
            .statistics()
            .is_none()
    );
    assert!(
        reader
            .metadata()
            .row_group(1)
            .column(1)
            .statistics()
            .is_some()
    );
    drop(reader);

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("full", DataType::Int64, true),
    ]);
    let table = dir.join("table");
    IcebergTableWriter::commit_parquet_files(
        &table,
        &schema,
        &[],
        &[IcebergStagedFile {
            bytes_written: std::fs::metadata(&staged_path).unwrap().len(),
            staged_path,
            relative_name: "part.parquet".into(),
            partition_values: HashMap::new(),
            rows_written: 6,
            remote_uri: None,
            precomputed_stats: None,
        }],
        IcebergCommitMode::Overwrite,
        2,
    )
    .unwrap();

    let meta = IcebergTableMetadata::load_from_table_dir(&table).unwrap();
    let snap = meta.resolve_snapshot(None).unwrap().unwrap();
    let ml_path =
        resolve_iceberg_path_with_location(&table, Some(&meta.location), &snap.manifest_list);
    let mlist = read_manifest_list(&ml_path).unwrap();
    let m_path =
        resolve_iceberg_path_with_location(&table, Some(&meta.location), &mlist[0].manifest_path);
    let entries = read_manifest_file(&m_path).unwrap();
    assert_eq!(entries.len(), 1);
    let file = &entries[0].data_file;
    let (id, full) = (1, 2);
    // The second RowGroup's `id` values (100, NULL, 200) are not covered by the
    // first RowGroup's statistics, so no bound or null count may be published.
    assert!(!file.lower_bounds.contains_key(&id));
    assert!(!file.upper_bounds.contains_key(&id));
    assert!(!file.null_value_counts.contains_key(&id));
    assert_eq!(
        file.lower_bounds.get(&full),
        encode_iceberg_bound(&ScalarValue::Int64(1)).as_ref()
    );
    assert_eq!(
        file.upper_bounds.get(&full),
        encode_iceberg_bound(&ScalarValue::Int64(5)).as_ref()
    );
    assert_eq!(file.null_value_counts.get(&full), Some(&1));
    assert_eq!(file.value_counts.get(&id), Some(&6));

    let source = IcebergTableSource::open("partial", &table, None).unwrap();
    for (filter, expected) in [
        (int64_filter("id", BinaryOp::Gt, 50), 2),
        (int64_filter("id", BinaryOp::Eq, 200), 1),
        (goose_ir::is_null(goose_ir::col("id")), 1),
        (int64_filter("full", BinaryOp::Gt, 4), 1),
        (int64_filter("full", BinaryOp::Gt, 5), 0),
    ] {
        let rows = scan_all_rows(&source, None, std::slice::from_ref(&filter));
        assert_eq!(rows.len(), expected, "{filter:?}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn local_error_if_exists_preserves_existing_table() {
    use goose_io::credentials::StorageCredentials;
    use goose_io::iceberg::writer::IcebergStagedFile;

    let dir = unique_dir("local-error-if-exists");
    let table = dir.join("table");
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    let batch = |value| {
        RowVector::new(
            schema.clone(),
            vec![Arc::new(
                Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(value)]).unwrap(),
            )],
        )
        .unwrap()
    };
    std::fs::create_dir_all(&dir).unwrap();
    let staged_file = |name: &str, value| {
        let path = dir.join(name);
        write_parquet_file(&path, &schema, &[batch(value)], 10).unwrap();
        IcebergStagedFile {
            bytes_written: std::fs::metadata(&path).unwrap().len(),
            staged_path: path,
            relative_name: name.to_owned(),
            partition_values: HashMap::new(),
            rows_written: 1,
            remote_uri: None,
            precomputed_stats: None,
        }
    };
    let location = table.to_str().unwrap();
    let commit = |file: &IcebergStagedFile| {
        IcebergTableWriter::commit_parquet_files_location(
            location,
            &schema,
            &[],
            std::slice::from_ref(file),
            SinkWriteMode::ErrorIfExists,
            2,
            &StorageCredentials::default(),
        )
    };
    commit(&staged_file("first.parquet", 1)).unwrap();
    let metadata_files = || {
        let mut names: Vec<_> = std::fs::read_dir(table.join("metadata"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let before = metadata_files();

    let second = staged_file("second.parquet", 2);
    let error = commit(&second).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::CasConflict);
    assert!(
        second.staged_path.exists(),
        "a rejected commit must not adopt staged files"
    );
    assert_eq!(metadata_files(), before);
    let source = IcebergTableSource::open("existing", &table, None).unwrap();
    assert_eq!(
        scan_all_rows(&source, None, &[]),
        vec![vec![ScalarValue::Int64(1)]]
    );
    std::fs::remove_dir_all(dir).unwrap();
}
