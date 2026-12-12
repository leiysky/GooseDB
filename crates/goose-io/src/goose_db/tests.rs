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

use std::fs::OpenOptions;
use std::io::SeekFrom;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::SinkOptions;
use goose_vector::GooseFrame;
use goose_vector::RuntimeFilter;
use goose_vector::ScanByteBudget;
use goose_vector::ScanPlanStats;
use goose_vector::Vector;

use super::catalog::DeltaMutation;
use super::catalog::VerifiedSegment;
use super::catalog::encode_delta_fb;
use super::catalog::encode_snapshot_fb;
use super::codec::CodecChoice;
use super::encoding::EncodingChoice;
use super::paged::PageDecodeScratch;
use super::paged::PageMinMax;
use super::paged::PagedColumnMeta;
use super::paged::decode_v2_plain_bytes_owned;
use super::paged::page_pruned_by_predicates;
use super::root::read_committed_catalog;
use super::root::root_from_tail;
use super::root::write_footer;
use super::root::write_slot;
use super::scan::GooseMorsel;
use super::scan::SharedStripeMeta;
use super::scan::check_coalesce_whole_col;
use super::scan::slice_coalesced_paged_col;
use super::stripe::StripeOptions;
use super::stripe::StripeSizing;
use super::stripe::write_stripe;
use super::stripe::write_stripe_with_threads;
use super::write::publish_local;
use super::*;
use crate::object_store::SimulatedObjectStore;
use crate::object_store::SimulatedObjectStoreConfig;
use crate::prefetch::ObjectStoreScanMode;
use crate::sink::DriverSinkWriter;
use crate::sink::SinkConfig;
use crate::sink::SinkFormat;
use crate::sink::commit_sink;
use crate::sink::new_run_id;
use crate::sink::staging_dir_for;

fn batch(schema: &Schema, columns: &[Vec<ScalarValue>]) -> RowVector {
    let vectors = schema
        .fields
        .iter()
        .zip(columns)
        .map(|(f, col)| Arc::new(Vector::from_scalars(&f.data_type, col).unwrap()))
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

fn ints(values: &[i64]) -> RowVector {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    batch(
        &schema,
        &[values.iter().copied().map(ScalarValue::Int64).collect()],
    )
}

fn inspect(path: &Path) -> GooseDb {
    GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap()
}

fn scan(source: &GooseTableSource) -> Vec<RowVector> {
    let (morsels, _) = source.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
    morsels
        .iter()
        .flat_map(|m| source.read_morsel(m, READ_BATCH_ROWS).unwrap())
        .collect()
}

#[test]
fn opening_an_existing_database_needs_no_sibling_write_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("existing.goose");
    GooseDb::open_or_create_local(&path).unwrap();
    std::fs::create_dir(dir.path().join(".goose-lock-existing.goose")).unwrap();
    let db = GooseDb::open_or_create_local(&path).unwrap();
    assert!(db.tables().unwrap().is_empty());
}

#[test]
fn all_types_nulls_and_empty_tables() {
    let values = [
        ScalarValue::Boolean(true),
        ScalarValue::Int32(-3),
        ScalarValue::Int64(500_000_000_000),
        ScalarValue::Float32(-1.5),
        ScalarValue::Float64(3.25),
        ScalarValue::Utf8("long aligned UTF-8 🦀".into()),
        ScalarValue::Date32(5_124),
        ScalarValue::TimestampMicros(1_000_000_000_000),
        ScalarValue::Decimal128(-12_345, 8, 2),
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"a":[2,null]}"#).unwrap()),
        ScalarValue::Null(DataType::Null),
    ];
    let schema = Schema::new(
        values
            .iter()
            .enumerate()
            .map(|(i, value)| Field::new(format!("v{i}"), value.data_type(), true))
            .collect(),
    );
    let columns: Vec<_> = values
        .iter()
        .map(|v| vec![v.clone(), ScalarValue::Null(v.data_type())])
        .collect();
    let data = batch(&schema, &columns);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("types.goose");
    GooseDb::open_or_create_local(&path).unwrap();
    GooseDb::append_batches(&path, "rows", &schema, std::slice::from_ref(&data)).unwrap();
    GooseDb::create_table(&path, "empty", &schema).unwrap();
    let db = inspect(&path);
    assert_eq!(
        db.tables().unwrap(),
        [("empty".into(), schema.clone()), ("rows".into(), schema)]
    );
    assert_eq!(
        scan(&db.open_table("rows", Some("rows")).unwrap()),
        vec![data]
    );
    assert!(scan(&db.open_table("empty", Some("empty")).unwrap()).is_empty());
    let error = db.open_table("auto", None).err().unwrap();
    assert!(error.message.contains("empty, rows"));
}

#[test]
fn file_writer_replaces_an_existing_file_only_after_finish() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("atomic.goose");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let write = |values: &[i64], finish: bool| {
        let mut writer = GooseFileWriter::create(&path).unwrap();
        let mut table = writer
            .begin_table("rows", &schema, GooseWriteOptions::default(), &[])
            .unwrap();
        table.write_batch(&ints(values)).unwrap();
        table.finish().unwrap();
        if finish {
            writer.finish().unwrap();
        }
    };
    let entries = || {
        let mut names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    let rows = || scan(&inspect(&path).open_table("rows", None).unwrap());

    write(&[1, 2, 3], true);
    let original = std::fs::read(&path).unwrap();
    assert_eq!(rows(), vec![ints(&[1, 2, 3])]);
    assert_eq!(entries(), ["atomic.goose"]);

    // A writer abandoned mid-write never touches the published file.
    write(&[7; 4096], false);
    assert_eq!(std::fs::read(&path).unwrap(), original);
    assert_eq!(rows(), vec![ints(&[1, 2, 3])]);
    assert_eq!(entries(), ["atomic.goose"]);
    let mut writer = GooseFileWriter::create(&path).unwrap();
    let missing = GooseSortKey {
        column: "missing".into(),
        descending: false,
        nulls_first: false,
    };
    assert!(
        writer
            .begin_table("rows", &schema, GooseWriteOptions::default(), &[missing])
            .is_err()
    );
    drop(writer);
    assert_eq!(std::fs::read(&path).unwrap(), original);
    assert_eq!(entries(), ["atomic.goose"]);

    // A finished writer replaces the file, and readers observe the new contents.
    write(&[4, 5], true);
    assert_eq!(rows(), vec![ints(&[4, 5])]);
    assert_eq!(entries(), ["atomic.goose"]);
}

#[test]
fn projected_remote_ranges_and_stage_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote.goose");
    let key = path.to_string_lossy();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]);
    for id in [1, 8] {
        let data = batch(
            &schema,
            &[
                vec![ScalarValue::Int64(id)],
                vec![ScalarValue::Utf8("payload".repeat(10))],
            ],
        );
        GooseDb::append_batches(&path, "data", &schema, &[data]).unwrap();
    }
    let store = Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 0.0,
        ttfb_jitter_ms: 0.0,
        per_stream_mb_s: 0.0,
        total_bandwidth_mb_s: 0.0,
        ..Default::default()
    }));
    let db = GooseDb::inspect_reader(
        key.to_string(),
        LocationReader::Remote(store.clone()),
        None,
        Default::default(),
    )
    .unwrap();
    let metrics = store.metrics().unwrap();
    assert_eq!(metrics.snapshot().get_requests, 1);
    let source = db.open_table("data", None).unwrap();
    let filter = goose_ir::col("id").gt(Expr::Literal(ScalarValue::Int64(5)));
    let (morsels, plan) = source
        .plan_morsels(Some(&[0]), std::slice::from_ref(&filter), READ_BATCH_ROWS)
        .unwrap();
    assert_eq!((plan.total_files, plan.pruned_files), (2, 1));
    let before = metrics.snapshot();
    let output = source.read_morsel(&morsels[0], 1).unwrap();
    assert_eq!(output[0].get_row(0), vec![ScalarValue::Int64(8)]);
    let after = metrics.snapshot();
    assert_eq!(after.get_requests - before.get_requests, 1);
    assert_eq!(
        after.bytes_transferred - before.bytes_transferred,
        plan.bytes_scanned
    );

    let encoded = source.encode_stage_source(&[filter]).unwrap().unwrap();
    let reopened =
        crate::stage_scan::decode_stage_source("data", &schema, &encoded, vec![]).unwrap();
    let (_, stats) = reopened.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
    assert_eq!((stats.total_files, stats.pruned_files), (2, 1));
}

#[test]
fn torn_tail_slot_fallback_and_append_recovery() {
    let context = goose_ir::GlobalContext::builder_from_host().build();
    let _guard = context.enter();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("recovery.goose");
    let first = ints(&[1, 2]);
    GooseDb::append_batches(&path, "data", &first.schema, std::slice::from_ref(&first)).unwrap();
    let before = inspect(&path).root;
    let second = ints(&[3, 4]);
    GooseDb::append_batches(&path, "data", &second.schema, std::slice::from_ref(&second)).unwrap();
    let latest = inspect(&path).root;
    assert_eq!(latest.generation, before.generation + 1);
    let mut file = OpenOptions::new().write(true).open(&path).unwrap();
    file.seek(SeekFrom::End(0)).unwrap();
    file.write_all(b"partial write").unwrap();
    assert_eq!(inspect(&path).root, latest);
    file.seek(SeekFrom::Start(latest.slot())).unwrap();
    file.write_all(&[0; ROOT_BYTES]).unwrap();
    // Model a filesystem where both writes landed in the same timestamp tick.
    let cache = context.extension_or_init(|_| CatalogCache::default());
    cache.0.lock().as_mut().unwrap().version =
        crate::caching::metadata_version(&file.metadata().unwrap()).unwrap();
    assert_eq!(inspect(&path).root, before);
    let replacement = ints(&[9]);
    GooseDb::append_batches(
        &path,
        "data",
        &replacement.schema,
        std::slice::from_ref(&replacement),
    )
    .unwrap();
    let db = inspect(&path);
    assert_eq!(db.root.generation, latest.generation);
    assert_eq!(file.metadata().unwrap().len(), db.root.committed_len);
    assert_eq!(
        scan(&db.open_table("data", None).unwrap()),
        vec![first, replacement]
    );
}

#[test]
fn fragments_commit_and_compaction_preserve_named_tables() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("database.goose");
    let first = ints(&[1, 2]);
    let mut config = SinkConfig::new(&path);
    config.table_name = Some("target".into());
    config.format = SinkFormat::Goose;
    config.write_mode = SinkWriteMode::Append;
    let staging = staging_dir_for(&path, &new_run_id());
    let mut one =
        DriverSinkWriter::new(config.clone(), (*first.schema).clone(), &staging, 0, 0).unwrap();
    let mut two =
        DriverSinkWriter::new(config.clone(), (*first.schema).clone(), &staging, 1, 0).unwrap();
    one.write_batch(&first).unwrap();
    let second = ints(&[3, 4]);
    two.write_batch(&second).unwrap();
    let summary = commit_sink(
        &config,
        &first.schema,
        vec![two.finish().unwrap(), one.finish().unwrap()],
    )
    .unwrap();
    assert_eq!(summary.rows_written, 4);
    GooseDb::create_table(&path, "empty", &first.schema).unwrap();
    let prior = inspect(&path);
    let dry = compact_goose_db(&path, true).unwrap();
    assert_eq!(dry.stripes_after, 1);
    assert_eq!(inspect(&path).root, prior.root);
    let report = compact_goose_db(&path, false).unwrap();
    assert_eq!(
        (report.tables, report.stripes_before, report.stripes_after),
        (2, 2, 1)
    );
    assert!(report.bytes_reclaimed > 0);
    assert_eq!(
        scan(&prior.open_table("target", Some("target")).unwrap()),
        vec![first, second]
    );
    let compacted = inspect(&path);
    assert_eq!(
        scan(&compacted.open_table("target", Some("target")).unwrap()),
        vec![ints(&[1, 2, 3, 4])]
    );
    assert!(scan(&compacted.open_table("empty", Some("empty")).unwrap()).is_empty());
}

#[test]
fn nan_is_not_a_zone_map_bound() {
    let schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
    let values = batch(
        &schema,
        &[vec![
            ScalarValue::Float64(2.0),
            ScalarValue::Float64(f64::NAN),
        ]],
    );
    let mut out = Cursor::new(Vec::new());
    out.set_position(DATA_START);
    let (stripe, _) = write_stripe(&mut out, &schema, &values, &StripeOptions::default()).unwrap();
    assert!(stripe.columns[0].min.is_none());
    assert!(stripe.columns[0].max.is_none());
}

/// Reads and decodes the `PGI1` page index of one column chunk from a local file.
fn read_page_index(path: &Path, chunk: &ColumnChunkMeta) -> PageIndex {
    let bytes = std::fs::read(path).unwrap();
    let span = chunk.paged.page_index;
    let start = span.offset as usize;
    let raw = &bytes[start..start + span.compressed_len as usize];
    span.verify(raw).unwrap();
    PageIndex::decode(raw, chunk.paged.page_count, chunk.paged.data_len).unwrap()
}

/// Writes `data` as one `.goose` fragment with per-column `(encoding, compression)` options.
fn write_with_options(
    path: &Path,
    data: &RowVector,
    columns: &[(&str, Option<&str>, Option<&str>)],
) -> GooseDb {
    let mut fragment = GooseFragment::new(
        Cursor::new(Vec::new()),
        &data.schema,
        &GooseWriteOptions {
            column_options: columns
                .iter()
                .map(|(name, encoding, compression)| {
                    (
                        (*name).to_owned(),
                        GooseColumnWriteOptions {
                            encoding: encoding.map(str::to_owned),
                            compression: compression.map(str::to_owned),
                        },
                    )
                })
                .collect(),
            ..GooseWriteOptions::default()
        },
    )
    .unwrap();
    fragment.write_batch(data).unwrap();
    std::fs::write(path, fragment.finish().unwrap().0.into_inner()).unwrap();
    inspect(path)
}

/// Every row of the `data` table, in order.
fn table_rows(db: &GooseDb) -> Vec<Vec<ScalarValue>> {
    scan(&db.open_table("data", None).unwrap())
        .iter()
        .flat_map(|batch| {
            let batch = batch.compact();
            (0..batch.num_rows)
                .map(|row| batch.get_row(row))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn rows_of(data: &RowVector) -> Vec<Vec<ScalarValue>> {
    (0..data.num_rows).map(|row| data.get_row(row)).collect()
}

fn first_chunk(db: &GooseDb, column: usize) -> ColumnChunkMeta {
    db.catalog
        .table("data")
        .unwrap()
        .stripe(0)
        .unwrap()
        .column(column)
        .unwrap()
        .to_owned_meta()
        .unwrap()
}

#[test]
fn explicit_codecs_write_paged_pages_and_check_page_crc() {
    for (name, codec) in [
        ("uncompressed", PageCodec::None),
        ("lz4", PageCodec::Lz4),
        ("snappy", PageCodec::Snappy),
        ("zstd(1)", PageCodec::Zstd),
        ("zstd", PageCodec::Zstd),
        ("zstd(22)", PageCodec::Zstd),
    ] {
        for encoding in ["plain", "frame", "byte_stream_split"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("codec.goose");
            let data = ints(&(0..16384).map(|n| n / 8).collect::<Vec<_>>());
            let db = write_with_options(&path, &data, &[("id", Some(encoding), Some(name))]);
            let chunk = first_chunk(&db, 0);
            let index = read_page_index(&path, &chunk);
            let expected_encoding = match encoding {
                "plain" => PageEncoding::Plain,
                "frame" => PageEncoding::Frame,
                _ => PageEncoding::ByteStreamSplit,
            };
            assert_eq!(index.pages.len(), 4, "{name} {encoding}");
            for page in &index.pages {
                assert_eq!(page.encoding, expected_encoding, "{name} {encoding}");
                assert_eq!(page.codec, codec, "{name} {encoding}");
            }
            assert_eq!(table_rows(&db), rows_of(&data));

            let mut bytes = std::fs::read(&path).unwrap();
            bytes[chunk.paged.data_offset as usize] ^= 0x80;
            std::fs::write(&path, bytes).unwrap();
            let corrupted = inspect(&path).open_table("data", None).unwrap();
            let (morsels, _) = corrupted.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
            let err = corrupted
                .read_morsel(&morsels[0], READ_BATCH_ROWS)
                .unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
            assert!(err.message.contains("page checksum"), "{}", err.message);
        }
    }
    for name in ["gzip", "zstd(0)", "zstd(23)", "zstd(-1)", "zstd(2.5)"] {
        let err = CodecChoice::parse(Some(name)).err().unwrap();
        assert_eq!(err.code, goose_ir::ErrorCode::InvalidSql);
    }
}

#[test]
fn zstd_level_reaches_page_compressor() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let text: Vec<ScalarValue> = (0..8192)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ScalarValue::Utf8(format!("goose-{:x}-row", state % 50_000))
        })
        .collect();
    let data = one_column(DataType::Utf8, text);
    let sizes: Vec<u64> = ["zstd(1)", "zstd(19)"]
        .into_iter()
        .map(|codec| {
            let path = dir.path().join(format!("{codec}.goose"));
            let db = write_with_options(&path, &data, &[("v", Some("plain"), Some(codec))]);
            let chunk = first_chunk(&db, 0);
            assert!(
                read_page_index(&path, &chunk)
                    .pages
                    .iter()
                    .all(|page| page.codec == PageCodec::Zstd)
            );
            assert_eq!(table_rows(&db), rows_of(&data));
            chunk.paged.data_len
        })
        .collect();
    assert_ne!(sizes[0], sizes[1], "zstd levels must change the page bytes");
}

fn one_column(ty: DataType, data: Vec<ScalarValue>) -> RowVector {
    let schema = Schema::new(vec![Field::new("v", ty, true)]);
    batch(&schema, &[data])
}

fn mount_frame(payload: &[u8]) -> RowVector {
    GooseFrame::mount_slab(goose_vector::AlignedSlab::from_slice(payload)).unwrap()
}

#[test]
fn frame_encoding_keeps_stripe_zone_maps_for_ordered_types() {
    let dir = tempfile::tempdir().unwrap();
    let cases = [
        (
            one_column(
                DataType::Int64,
                vec![
                    ScalarValue::Int64(7),
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Int64(-3),
                ],
            ),
            Some((ScalarValue::Int64(-3), ScalarValue::Int64(7))),
        ),
        (
            one_column(
                DataType::Utf8,
                vec![ScalarValue::Utf8("b".into()), ScalarValue::Utf8("a".into())],
            ),
            Some((ScalarValue::Utf8("a".into()), ScalarValue::Utf8("b".into()))),
        ),
        (
            one_column(
                DataType::Float64,
                vec![ScalarValue::Float64(1.0), ScalarValue::Float64(f64::NAN)],
            ),
            None,
        ),
    ];
    for (data, bounds) in cases {
        let path = dir.path().join("frame.goose");
        let db = write_with_options(&path, &data, &[("v", Some("frame"), None)]);
        let chunk = first_chunk(&db, 0);
        assert!(
            read_page_index(&path, &chunk)
                .pages
                .iter()
                .all(
                    |page| page.encoding == PageEncoding::Frame && page.min_max == PageMinMax::None
                )
        );
        assert_eq!(
            chunk.min.clone().zip(chunk.max.clone()),
            bounds,
            "{}",
            data.schema.field(0).data_type
        );
        let got = RowVector::concat(
            data.schema.clone(),
            &scan(&db.open_table("data", None).unwrap()),
        )
        .unwrap();
        for row in 0..data.num_rows {
            assert_eq!(
                format!("{:?}", got.get_row(row)),
                format!("{:?}", data.get_row(row))
            );
        }
    }
}

#[test]
fn integer_encodings_only_accept_int64_backed_types() {
    for (ty, accepted) in [
        (
            DataType::Int32,
            ["for", "delta", "rle", "byte_stream_split"].as_slice(),
        ),
        (
            DataType::Decimal(12, 2),
            &["for", "delta", "rle", "byte_stream_split"],
        ),
        (DataType::UInt64, &["for", "byte_stream_split"]),
        (DataType::Float32, &["byte_stream_split"]),
        (DataType::Decimal(38, 4), &["byte_stream_split"]),
        (DataType::Utf8, &[]),
        (DataType::Binary, &[]),
        (DataType::Boolean, &[]),
    ] {
        for name in ["for", "delta", "rle", "byte_stream_split"] {
            let options = GooseWriteOptions {
                column_options: [(
                    "v".into(),
                    GooseColumnWriteOptions {
                        encoding: Some(name.into()),
                        compression: None,
                    },
                )]
                .into(),
                ..GooseWriteOptions::default()
            };
            let schema = Schema::new(vec![Field::new("v", ty.clone(), true)]);
            let result = options.validate_for_schema(&schema);
            assert_eq!(result.is_ok(), accepted.contains(&name), "{ty} {name}");
            if let Err(err) = result {
                assert_eq!(err.code, goose_ir::ErrorCode::InvalidSql);
            }
        }
    }
}

#[test]
fn explicit_integer_encodings_write_their_page_encoding() {
    let dir = tempfile::tempdir().unwrap();
    let values: Vec<i64> = (0..8192).map(|n| -1_000_000_000 - (n % 700) * 3).collect();
    let data = ints(&values);
    for (name, expected) in [
        ("for", PageEncoding::ForBitPack),
        ("delta", PageEncoding::DeltaBitPack),
        ("rle", PageEncoding::Rle),
        ("byte_stream_split", PageEncoding::ByteStreamSplit),
        ("plain", PageEncoding::Plain),
        ("dictionary", PageEncoding::DictBitPack),
    ] {
        let path = dir.path().join(format!("{name}.goose"));
        let db = write_with_options(&path, &data, &[("id", Some(name), None)]);
        let index = read_page_index(&path, &first_chunk(&db, 0));
        assert!(
            index.pages.iter().all(|page| page.encoding == expected),
            "{name}: {:?}",
            index.pages.iter().map(|p| p.encoding).collect::<Vec<_>>()
        );
        assert_eq!(table_rows(&db), rows_of(&data));
    }
}

#[test]
fn nested_variant_column_frame_reads_only_complete_payloads() {
    let value =
        goose_ir::variant::parse_json(r#"{"city":["Zürich",null],"values":[1,2]}"#).unwrap();
    let batch = one_column(DataType::Variant, vec![ScalarValue::Variant(value); 3]);
    let raw = GooseFrame::encode_batch(&batch);
    assert_eq!(mount_frame(&raw), batch);
    for size in 0..raw.len() {
        let partial = goose_vector::AlignedSlab::from_slice(&raw[..size]);
        assert_eq!(
            GooseFrame::mount_slab(partial).unwrap_err().code,
            goose_ir::ErrorCode::DataCorruption
        );
    }
}

/// Writes a two-column table whose `flag` pages follow `pages` (one entry per 4,096-row page:
/// `Some(values)` cycles the values with every 7th row NULL, `None` is an all-NULL page).
fn dict_mask_table(path: &Path, pages: &[Option<&[&str]>]) -> (GooseDb, usize) {
    let schema = Schema::new(vec![
        Field::new("flag", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]);
    let mut flags = Vec::new();
    let mut nulls = 0;
    for page in pages {
        for row in 0..paged::V2_PAGE_ROWS {
            match page {
                Some(values) if values.len() == 1 || row % 7 != 0 => {
                    flags.push(ScalarValue::Utf8(values[row % values.len()].into()));
                }
                _ => {
                    nulls += 1;
                    flags.push(ScalarValue::Null(DataType::Utf8));
                }
            }
        }
    }
    let ids = (0..flags.len() as i64).map(ScalarValue::Int64).collect();
    let data = batch(&schema, &[flags, ids]);
    (write_with_options(path, &data, &[]), nulls)
}

fn flag_column() -> Expr {
    Expr::Column {
        id: Default::default(),
        qualifier: None,
        name: "flag".into(),
        data_type: DataType::Utf8,
    }
}

fn like(pattern: &str) -> Expr {
    Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Like,
        args: vec![
            flag_column(),
            Expr::Literal(ScalarValue::Utf8(pattern.into())),
        ],
        data_type: DataType::Boolean,
    }
}

/// Scans `filter` over a remote reader and returns `(active rows, NULL flags among them,
/// bytes fetched, pruned pages)`.
fn remote_dict_scan(path: &Path, filter: Expr) -> (usize, usize, u64, u64) {
    let store = Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 0.0,
        ttfb_jitter_ms: 0.0,
        per_stream_mb_s: 0.0,
        total_bandwidth_mb_s: 0.0,
        ..Default::default()
    }));
    let db = GooseDb::inspect_reader(
        path.to_string_lossy().into_owned(),
        LocationReader::Remote(store.clone()),
        None,
        Default::default(),
    )
    .unwrap();
    // Serial reads keep speculative cross-stripe prefetch out of the measured requests.
    let source = db.open_table("data", None).unwrap().with_scan_options(
        crate::prefetch::ObjectStoreScanOptions {
            mode: crate::prefetch::ObjectStoreScanMode::NaiveSerial,
            ..Default::default()
        },
    );
    let (morsels, _) = source
        .plan_morsels(None, std::slice::from_ref(&filter), READ_BATCH_ROWS)
        .unwrap();
    let metrics = store.metrics().unwrap();
    let before = metrics.snapshot();
    let (mut rows, mut null_rows) = (0, 0);
    for morsel in &morsels {
        for batch in source.read_morsel(morsel, READ_BATCH_ROWS).unwrap() {
            let batch = batch.compact();
            rows += batch.num_rows;
            null_rows += (0..batch.num_rows)
                .filter(|&r| batch.column(0).is_null(r))
                .count();
        }
    }
    let fetched = metrics.snapshot().bytes_transferred - before.bytes_transferred;
    (rows, null_rows, fetched, source.scan_metrics().pruned_pages)
}

#[test]
fn all_false_dictionary_mask_skips_every_data_page() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dict.goose");
    let cycle: &[&str] = &["AIR", "RAIL", "SHIP"];
    let (db, nulls) = dict_mask_table(&path, &[Some(cycle); 4]);
    let flag = first_chunk(&db, 0);
    let index = read_page_index(&path, &flag);
    assert!(
        index
            .pages
            .iter()
            .all(|p| p.encoding == PageEncoding::DictBitPack)
    );
    let dict = flag.paged.dict.expect("dictionary sidecar");
    let mask = flag.page_dict_mask.expect("page dict mask");

    // No dictionary value matches, so only the dictionary, page index, and page-dict bitmap of
    // `flag` are read (zero data pages and zero bytes from adjacent unprojected columns).
    let (rows, _, fetched, pruned) = remote_dict_scan(&path, like("%X%"));
    assert_eq!((rows, pruned), (0, 4));
    assert_eq!(
        fetched,
        u64::from(dict.compressed_len)
            + u64::from(flag.paged.page_index.compressed_len)
            + u64::from(mask.compressed_len)
    );

    // Predicates that can select NULL rows never use the mask.
    let (rows, null_rows, _, _) = remote_dict_scan(&path, goose_ir::is_null(flag_column()));
    assert_eq!((rows, null_rows), (nulls, nulls));
    let not_distinct_null = Expr::BinaryExpr {
        left: Box::new(flag_column()),
        op: goose_ir::BinaryOp::IsNotDistinctFrom,
        right: Box::new(Expr::Literal(ScalarValue::Null(DataType::Utf8))),
        data_type: DataType::Boolean,
    };
    let (_, null_rows, _, _) = remote_dict_scan(&path, not_distinct_null);
    assert_eq!(null_rows, nulls);
    let air = (0..paged::V2_PAGE_ROWS)
        .filter(|row| row % 7 != 0 && row % 3 == 0)
        .count();
    let (rows, _, _, _) = remote_dict_scan(&path, like("%IR"));
    assert_eq!(rows, 4 * air);
}

#[test]
fn all_false_dictionary_mask_keeps_non_dictionary_pages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed.goose");
    let cycle: &[&str] = &["AIR", "RAIL", "SHIP"];
    let (db, nulls) = dict_mask_table(&path, &[Some(&["SHIP"]), Some(cycle), None, Some(cycle)]);
    let flag = first_chunk(&db, 0);
    let index = read_page_index(&path, &flag);
    let encodings: Vec<_> = index.pages.iter().map(|p| p.encoding).collect();
    assert_eq!(
        encodings,
        [
            PageEncoding::Constant,
            PageEncoding::DictBitPack,
            PageEncoding::Constant,
            PageEncoding::DictBitPack
        ]
    );
    assert_eq!(index.pages[2].null_count, index.pages[2].num_rows);

    // The constant page is read and evaluated; the dictionary and all-NULL pages are skipped.
    let (rows, _, fetched, pruned) = remote_dict_scan(&path, like("%X%"));
    assert_eq!((rows, pruned), (0, 3));
    let meta = u64::from(flag.paged.dict.unwrap().compressed_len)
        + u64::from(flag.paged.page_index.compressed_len)
        + u64::from(flag.page_dict_mask.unwrap().compressed_len);
    assert_eq!(fetched, meta + u64::from(index.pages[0].compressed_len));

    let (rows, _, _, _) = remote_dict_scan(&path, like("SH%"));
    assert!(rows > paged::V2_PAGE_ROWS);
    let (rows, null_rows, _, _) = remote_dict_scan(&path, goose_ir::is_null(flag_column()));
    assert_eq!((rows, null_rows), (nulls, nulls));
}

#[test]
fn compact_encodings_charge_logical_bytes_before_decode() {
    for name in ["rle", "for", "frame"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("budget.goose");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let vector = Arc::new(Vector::new_constant(ScalarValue::Int64(42), 40_000));
        let data = RowVector::new(schema.clone(), vec![vector]).unwrap();
        let mut fragment = GooseFragment::new(
            Cursor::new(Vec::new()),
            &schema,
            &GooseWriteOptions {
                column_options: [(
                    "id".into(),
                    GooseColumnWriteOptions {
                        encoding: Some(name.into()),
                        ..Default::default()
                    },
                )]
                .into(),
                compression: Some("lz4".into()),
                ..GooseWriteOptions::default()
            },
        )
        .unwrap();
        fragment.write_batch(&data).unwrap();
        std::fs::write(&path, fragment.finish().unwrap().0.into_inner()).unwrap();

        let db = inspect(&path);
        let chunk = db
            .catalog
            .table("data")
            .unwrap()
            .stripe(0)
            .unwrap()
            .column(0)
            .unwrap();
        assert!(
            chunk.uncompressed_len() < 4096,
            "{name}: {}",
            chunk.uncompressed_len()
        );
        assert_eq!(chunk.logical_bytes(), 320_000);
        let src = db.open_table("data", None).unwrap();
        let (morsels, _) = src.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
        assert!(
            src.read_morsel_streaming(&morsels[0], READ_BATCH_ROWS, 4096, &mut |_| panic!(
                "over budget"
            ))
            .is_err()
        );
        let budget = ScanByteBudget::new(Some(4096));
        let _scope = budget.enter();
        let err = src.read_morsel(&morsels[0], READ_BATCH_ROWS).unwrap_err();
        assert!(err.message.contains("max_scan_bytes"));
    }

    // Multi-page stripe whose total logical bytes exceed `max_window_bytes` must still stream
    // cleanly when each decoded page fits within the window.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("multi_page_window.goose");
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rows = 16_384usize; // 4 pages of 4,096 rows = 131,072 logical bytes, 32,768 B/page
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(Vector::Flat(goose_vector::FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&(0..rows as i64).collect::<Vec<_>>()),
            nulls: None,
        }))],
    )
    .unwrap();
    GooseDb::append_batches(&path, "t", &schema, std::slice::from_ref(&batch)).unwrap();
    let db = inspect(&path);
    let src = db.open_table("t", None).unwrap();
    let (morsels, _) = src.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
    let mut streamed_rows = 0usize;
    src.read_morsel_streaming(&morsels[0], READ_BATCH_ROWS, 65_536, &mut |b| {
        streamed_rows += b.active_rows();
        Ok(true)
    })
    .unwrap();
    assert_eq!(streamed_rows, rows);
}

#[test]
fn adaptive_stripes_use_payload_size_and_preserve_exact_row_counts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sizes.goose");
    let make_const = |ty: DataType, value, rows| {
        let schema = Arc::new(Schema::new(vec![Field::new("v", ty, false)]));
        RowVector::new(schema, vec![Arc::new(Vector::new_constant(value, rows))]).unwrap()
    };
    // Narrow rows stay far below the byte targets, so only the row ceiling closes a stripe.
    let narrow = make_const(DataType::Int32, ScalarValue::Int32(4), 2 * 1_048_576 + 9);
    GooseDb::append_batches(
        &path,
        "narrow",
        &narrow.schema,
        std::slice::from_ref(&narrow),
    )
    .unwrap();
    let wide = make_const(DataType::Utf8, ScalarValue::Utf8("a".repeat(8192)), 6000);
    GooseDb::append_batches(&path, "wide", &wide.schema, std::slice::from_ref(&wide)).unwrap();
    let huge = make_const(DataType::Utf8, ScalarValue::Utf8("b".repeat(1 << 20)), 70);
    GooseDb::append_batches(&path, "huge", &huge.schema, std::slice::from_ref(&huge)).unwrap();
    let value = goose_ir::variant::parse_json(&format!("\"{}\"", "c".repeat(8192))).unwrap();
    let variant = make_const(DataType::Variant, ScalarValue::Variant(value), 6000);
    GooseDb::append_batches(
        &path,
        "variant",
        &variant.schema,
        std::slice::from_ref(&variant),
    )
    .unwrap();
    let db = inspect(&path);
    let stripe_rows = |table: &str| {
        let tv = db.catalog.table(table).unwrap();
        (0..tv.num_stripes())
            .map(|i| tv.stripe(i).unwrap().num_rows())
            .collect::<Vec<_>>()
    };
    assert_eq!(stripe_rows("narrow"), [1_048_576, 1_048_576, 9]);
    assert_eq!(stripe_rows("wide"), [2048, 2048, 1904]);
    assert_eq!(stripe_rows("huge"), [63, 7]);
    assert_eq!(stripe_rows("variant"), [2048, 2048, 1904]);

    let mut fragment = GooseFragment::new(
        Cursor::new(Vec::new()),
        &narrow.schema,
        &GooseWriteOptions {
            stripe_rows: Some(100_000),
            ..GooseWriteOptions::default()
        },
    )
    .unwrap();
    fragment.write_batch(&narrow.slice(0, 150_000)).unwrap();
    fragment
        .write_batch(&narrow.slice(150_000, 112_153))
        .unwrap();
    let path = dir.path().join("exact.goose");
    std::fs::write(&path, fragment.finish().unwrap().0.into_inner()).unwrap();
    let db = inspect(&path);
    let tv = db.catalog.table("data").unwrap();
    let rows: Vec<_> = (0..tv.num_stripes())
        .map(|i| tv.stripe(i).unwrap().num_rows())
        .collect();
    assert_eq!(rows, [100_000, 100_000, 62_153]);
    assert!(
        StripeSizing::default()
            .with_exact_rows(Some(1_048_577))
            .is_err()
    );

    let report = compact_goose_db(dir.path().join("sizes.goose"), true).unwrap();
    assert_eq!(report.tables, 4);
    assert_eq!(report.stripes_after, 11);
}

#[test]
fn native_types_round_trip_in_goose_encodings() {
    let binary = |byte| ScalarValue::Binary(vec![byte; 17]);
    let cases = [
        (
            DataType::Int8,
            ScalarValue::Int8(-128),
            ScalarValue::Int8(127),
        ),
        (
            DataType::Int16,
            ScalarValue::Int16(-32_768),
            ScalarValue::Int16(32_767),
        ),
        (
            DataType::UInt8,
            ScalarValue::UInt8(0),
            ScalarValue::UInt8(u8::MAX),
        ),
        (
            DataType::UInt16,
            ScalarValue::UInt16(0),
            ScalarValue::UInt16(u16::MAX),
        ),
        (
            DataType::UInt32,
            ScalarValue::UInt32(0),
            ScalarValue::UInt32(u32::MAX),
        ),
        (
            DataType::UInt64,
            ScalarValue::UInt64(u64::MAX - 100),
            ScalarValue::UInt64(u64::MAX),
        ),
        (DataType::Binary, binary(255), binary(128)),
    ];
    let dir = tempfile::tempdir().unwrap();
    for (ty, min, max) in cases {
        let schema = Schema::new(vec![Field::new("v", ty.clone(), true)]);
        let mut values = vec![min; 96];
        values.extend(vec![ScalarValue::Null(ty.clone()); 64]);
        values.extend(vec![max; 96]);
        let expected = batch(&schema, &[values]);
        let encodings = [
            "plain",
            "dictionary",
            "frame",
            "rle",
            "for",
            "delta",
            "byte_stream_split",
        ]
        .into_iter()
        .filter(|name| EncodingChoice::parse(Some(name)).unwrap().compatible(&ty));
        for encoding in encodings {
            let mut fragment = GooseFragment::new(
                Cursor::new(Vec::new()),
                &schema,
                &GooseWriteOptions {
                    column_options: [(
                        "v".into(),
                        GooseColumnWriteOptions {
                            encoding: Some(encoding.into()),
                            ..Default::default()
                        },
                    )]
                    .into(),
                    ..Default::default()
                },
            )
            .unwrap();
            fragment.write_batch(&expected).unwrap();
            let path = dir.path().join("encoded.goose");
            std::fs::write(&path, fragment.finish().unwrap().0.into_inner()).unwrap();
            let src = inspect(&path).open_table("data", None).unwrap();
            assert_eq!(src.schema(), &schema);
            let (morsels, _) = src.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
            let actual = src.read_morsel(&morsels[0], READ_BATCH_ROWS).unwrap();
            for row in 0..expected.num_rows {
                assert_eq!(
                    actual[0].get_row(row),
                    expected.get_row(row),
                    "{ty} {encoding} row {row}"
                );
            }
        }
    }
}

#[test]
fn catalog_deltas_bound_history_and_checkpoint_without_rewriting_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.goose");
    GooseDb::open_or_create_local(&path).unwrap();
    let limit = catalog::MAX_CATALOG_DELTA_CHAIN;
    let keeper = ints(&[-1]);
    GooseDb::append_batches(
        &path,
        "keeper",
        &keeper.schema,
        std::slice::from_ref(&keeper),
    )
    .unwrap();
    let pinned = inspect(&path);
    for value in 0..limit + 2 {
        let rows = ints(&[value as i64]);
        GooseDb::append_batches(&path, "events", &rows.schema, std::slice::from_ref(&rows))
            .unwrap();
        let current = inspect(&path);
        let stats = current.storage_stats();
        assert_eq!(stats.generation, (value + 3) as u64);
        assert_eq!(stats.catalog_delta_depth, (value + 1) % (limit + 1));
        assert_eq!(stats.file_bytes, stats.committed_bytes);
        assert_eq!(stats.stripes, value + 2);
        assert!(stats.live_data_bytes > 0);
        assert_eq!(stats.tables, 2);
    }
    assert!(pinned.open_table("events", Some("events")).is_err());
    let events = inspect(&path).open_table("events", Some("events")).unwrap();
    assert_eq!(
        scan(&events),
        (0..limit + 2)
            .map(|value| ints(&[value as i64]))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        scan(&pinned.open_table("keeper", Some("keeper")).unwrap()),
        [keeper]
    );
}

#[test]
fn valid_root_corrupted_catalog_never_rolls_back_or_truncates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalog-no-rollback.goose");
    let first = ints(&[27]);
    GooseDb::append_batches(&path, "t", &first.schema, std::slice::from_ref(&first)).unwrap();
    let second = ints(&[42]);
    GooseDb::append_batches(&path, "t", &second.schema, std::slice::from_ref(&second)).unwrap();
    let gen2 = inspect(&path);
    let len_before = std::fs::metadata(&path).unwrap().len();

    // 1. Corrupt 1 byte of the newest generation's catalog while keeping both root slots valid.
    //    Open and subsequent append MUST fail with DataCorruption and leave file length untouched
    //    (never roll back to gen 1 and truncate gen 2's data). The corrupted copy replaces the file
    //    through a rename: an in-place rewrite of the same length can keep the file's length, inode
    //    and timestamps (which have coarse granularity) and root slots identical, so the process
    //    catalog cache would serve the catalog it verified before the corruption. `gen2` keeps the
    //    old inode open, so the replacement cannot reuse its inode number.
    let mut raw = std::fs::read(&path).unwrap();
    raw[gen2.root.catalog_offset as usize] ^= 0xFF;
    let replacement = dir.path().join("catalog-no-rollback.goose.corrupt");
    std::fs::write(&replacement, raw).unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    let open_err =
        GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default())
            .err()
            .expect("corrupted catalog on valid root must fail, never roll back");
    assert_eq!(open_err.code, ErrorCode::DataCorruption);
    let append_err =
        GooseDb::append_batches(&path, "t", &second.schema, std::slice::from_ref(&second))
            .expect_err("append onto corrupted latest catalog must fail, never truncate");
    assert_eq!(append_err.code, ErrorCode::DataCorruption);
    assert_eq!(
        std::fs::metadata(&path).unwrap().len(),
        len_before,
        "file length must remain unchanged after failed open/append"
    );

    // 2. A valid-CRC gen 2 commit with an unsupported/malformed FlatBuffers payload MUST NOT
    //    silently roll back to stale gen 1.
    let path_fatal = dir.path().join("catalog-fatal.goose");
    GooseDb::append_batches(
        &path_fatal,
        "t",
        &first.schema,
        std::slice::from_ref(&first),
    )
    .unwrap();
    let before2 = inspect(&path_fatal);
    let mut out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path_fatal)
        .unwrap();
    out.seek(SeekFrom::End(0)).unwrap();
    let mut admitted = crate::local_io::AdmittedFile::new(out).unwrap();
    publish_local(
        &mut admitted,
        before2.root.generation + 1,
        b"NOT_A_FLATBUFFER",
    )
    .unwrap();
    drop(admitted);
    let err =
        GooseDb::inspect_location(&path_fatal.to_string_lossy(), StorageCredentials::default())
            .err()
            .expect("valid-CRC invalid catalog must fail, never roll back");
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 3. Truncating a file shorter than the newest valid-CRC root's `committed_len` MUST fail
    //    fatally on open and append, leaving file length untouched (never rolling back to gen 1).
    let path_trunc = dir.path().join("truncated-gen2.goose");
    GooseDb::append_batches(
        &path_trunc,
        "t",
        &first.schema,
        std::slice::from_ref(&first),
    )
    .unwrap();
    GooseDb::append_batches(
        &path_trunc,
        "t",
        &second.schema,
        std::slice::from_ref(&second),
    )
    .unwrap();
    let trunc_len = std::fs::metadata(&path_trunc).unwrap().len() - 16;
    OpenOptions::new()
        .write(true)
        .open(&path_trunc)
        .unwrap()
        .set_len(trunc_len)
        .unwrap();
    let open_err =
        GooseDb::inspect_location(&path_trunc.to_string_lossy(), StorageCredentials::default())
            .err()
            .expect("truncated gen 2 file must fail, never roll back");
    assert_eq!(open_err.code, ErrorCode::DataCorruption);
    let append_err = GooseDb::append_batches(
        &path_trunc,
        "t",
        &second.schema,
        std::slice::from_ref(&second),
    )
    .expect_err("append onto truncated gen 2 file must fail, never truncate to gen 1");
    assert_eq!(append_err.code, ErrorCode::DataCorruption);
    assert_eq!(std::fs::metadata(&path_trunc).unwrap().len(), trunc_len);

    // 4. Writing a valid-CRC root into the wrong header slot MUST fail fatally on open and append,
    //    leaving file length untouched.
    let path_wrong_slot = dir.path().join("wrong-slot.goose");
    GooseDb::append_batches(
        &path_wrong_slot,
        "t",
        &first.schema,
        std::slice::from_ref(&first),
    )
    .unwrap();
    GooseDb::append_batches(
        &path_wrong_slot,
        "t",
        &second.schema,
        std::slice::from_ref(&second),
    )
    .unwrap();
    let ws_gen2 = inspect(&path_wrong_slot).root;
    let ws_len = std::fs::metadata(&path_wrong_slot).unwrap().len();
    let mut ws_raw = std::fs::read(&path_wrong_slot).unwrap();
    let right_slot = ws_gen2.slot() as usize;
    let wrong_slot = if right_slot == 0 { ROOT_BYTES } else { 0 };
    // Put gen 2's valid-CRC header bytes into the wrong slot and zero out the right slot + tail.
    let gen2_hdr = ws_gen2.encode(HEADER);
    ws_raw[wrong_slot..wrong_slot + ROOT_BYTES].copy_from_slice(&gen2_hdr);
    ws_raw[right_slot..right_slot + ROOT_BYTES].fill(0);
    let tail_pos = ws_raw.len() - ROOT_BYTES;
    ws_raw[tail_pos..].fill(0);
    std::fs::write(&path_wrong_slot, &ws_raw).unwrap();
    let open_err = GooseDb::inspect_location(
        &path_wrong_slot.to_string_lossy(),
        StorageCredentials::default(),
    )
    .err()
    .expect("valid-CRC root in wrong header slot must fail fatally");
    assert_eq!(open_err.code, ErrorCode::DataCorruption);
    let append_err = GooseDb::append_batches(
        &path_wrong_slot,
        "t",
        &second.schema,
        std::slice::from_ref(&second),
    )
    .expect_err("append onto wrong-slot root must fail without truncating");
    assert_eq!(append_err.code, ErrorCode::DataCorruption);
    assert_eq!(std::fs::metadata(&path_wrong_slot).unwrap().len(), ws_len);
}

/// Publishes `payload` as the next catalog generation of a local file.
fn publish_next_generation(path: &Path, payload: &[u8]) {
    let generation = inspect(path).root.generation + 1;
    let mut out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    out.seek(SeekFrom::End(0)).unwrap();
    let mut admitted = crate::local_io::AdmittedFile::new(out).unwrap();
    publish_local(&mut admitted, generation, payload).unwrap();
}

fn inspect_err(path: &Path, context: &str) -> exn::Exn<IoError> {
    match GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default()) {
        Ok(_) => panic!("{context}: opened successfully"),
        Err(err) => err,
    }
}

#[test]
fn reader_that_observed_a_shorter_file_reopens_after_a_concurrent_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = std::fs::canonicalize(dir.path())
        .unwrap()
        .join("growing.goose");
    let first = ints(&[1]);
    GooseDb::append_batches(&path, "t", &first.schema, std::slice::from_ref(&first)).unwrap();
    // The reader takes the file length, then a writer commits before it reads the root slots.
    let (reader, len) = LocationReader::open_local(&path).unwrap();
    let second = ints(&[2]);
    GooseDb::append_batches(&path, "t", &second.schema, std::slice::from_ref(&second)).unwrap();
    let location = path.to_string_lossy().into_owned();
    let stale = GooseDb::inspect_reader(location, reader.clone(), len, Default::default());
    assert_eq!(
        stale
            .err()
            .expect("the new root points past the stale length")
            .code,
        ErrorCode::DataCorruption
    );
    let db = GooseDb::inspect_local(&path, reader, len.unwrap(), Default::default()).unwrap();
    assert_eq!(db.root.generation, 2);
    assert_eq!(
        scan(&db.open_table("t", Some("t")).unwrap()),
        vec![first, second]
    );
    // A file that did not change length still fails at once. The corrupted copy gets its own
    // inode (`db` keeps the old one open) so the process catalog cache cannot serve it.
    let mut raw = std::fs::read(&path).unwrap();
    raw[db.root.catalog_offset as usize] ^= 0xFF;
    let corrupted = dir.path().join("growing.goose.corrupt");
    std::fs::write(&corrupted, raw).unwrap();
    std::fs::rename(&corrupted, &path).unwrap();
    let (reader, len) = LocationReader::open_local(&path).unwrap();
    let err = GooseDb::inspect_local(&path, reader, len.unwrap(), Default::default())
        .err()
        .expect("corrupted catalog");
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn catalog_row_counts_must_match_their_stripes() {
    let dir = tempfile::tempdir().unwrap();
    let data = ints(&[1, 2, 3]);
    let create = |name: &str| {
        let path = dir.path().join(name);
        GooseDb::append_batches(&path, "t", &data.schema, std::slice::from_ref(&data)).unwrap();
        path
    };

    // A snapshot whose table understates its rows would certify a too-small row bound.
    let path = create("snapshot.goose");
    let mut owned = inspect(&path).catalog.materialize_owned().unwrap();
    owned.tables.get_mut("t").unwrap().total_rows = 2;
    publish_next_generation(&path, &encode_snapshot_fb(&owned).unwrap());
    let err = inspect_err(&path, "understated snapshot rows");
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(err.message.contains("claims 2 rows"), "{}", err.message);

    // An append delta must add exactly the rows its stripes hold.
    let append = |path: &Path, added_rows: u64| {
        let db = inspect(path);
        let owned = db.catalog.materialize_owned().unwrap();
        let table = &owned.tables["t"];
        let mut stripe = table.stripes[0].clone();
        stripe.stripe_id = table.next_stripe_id;
        let payload = encode_delta_fb(
            (db.root, db.chain),
            DeltaMutation::AppendStripes {
                table_name: "t",
                stripes: std::slice::from_ref(&stripe),
                delta_summaries: &table.column_summaries,
                added_rows,
                added_storage_bytes: stripe.columns[0].storage_bytes(),
            },
        )
        .unwrap()
        .expect("a one-delta chain stays below the checkpoint depth");
        publish_next_generation(path, &payload);
    };
    for (name, added_rows) in [
        ("zero.goose", 0),
        ("over.goose", 4),
        ("max.goose", u64::MAX),
    ] {
        let path = create(name);
        append(&path, added_rows);
        assert_eq!(
            inspect_err(&path, name).code,
            ErrorCode::DataCorruption,
            "added_rows = {added_rows}"
        );
    }
    let path = create("exact.goose");
    append(&path, 3);
    let db = inspect(&path);
    assert_eq!(db.catalog.tables["t"].total_rows, 6);
    assert_eq!(
        scan(&db.open_table("t", Some("t")).unwrap()),
        vec![data.clone(), data]
    );
}

#[test]
fn mistyped_stripe_bounds_fail_pruning_instead_of_dropping_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bounds.goose");
    let data = ints(&[1, 2, 3]);
    GooseDb::append_batches(&path, "t", &data.schema, std::slice::from_ref(&data)).unwrap();
    let mut owned = inspect(&path).catalog.materialize_owned().unwrap();
    // An Int32 bound on an Int64 column sorts after every Int64 literal by type tag alone.
    owned.tables.get_mut("t").unwrap().stripes[0].columns[0].min = Some(ScalarValue::Int32(1));
    publish_next_generation(&path, &encode_snapshot_fb(&owned).unwrap());
    let source = inspect(&path).open_table("t", Some("t")).unwrap();
    let filter = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(2)));
    let Err(err) = source.plan_morsels(None, std::slice::from_ref(&filter), READ_BATCH_ROWS) else {
        panic!("a mistyped bound is corruption, not a reason to skip the stripe");
    };
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(
        source
            .estimated_equality_rows("id", &ScalarValue::Int64(2))
            .is_none()
    );
}

#[test]
fn auto_compaction_uses_thresholds_and_preserves_pinned_readers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("automatic.goose");
    let live = ints(&[3, 5, 8]);
    let old = ints(&(0..5_000).collect::<Vec<_>>());
    GooseDb::append_batches(&path, "keep", &live.schema, std::slice::from_ref(&live)).unwrap();
    GooseDb::append_batches(&path, "drop", &old.schema, std::slice::from_ref(&old)).unwrap();
    let pinned = inspect(&path);
    GooseDb::drop_table(&path, "drop").unwrap();
    let before = inspect(&path).storage_stats();
    assert!(before.reclaimable_bytes > 0);
    assert!(
        compact_goose_db_if_needed(&path, &GooseAutoCompactPolicy::default())
            .unwrap()
            .is_none()
    );
    let policy = GooseAutoCompactPolicy {
        min_file_bytes: 0,
        min_reclaimable_bytes: 1,
        min_reclaimable_fraction: 0.0,
    };
    let compacted = compact_goose_db_if_needed(&path, &policy).unwrap().unwrap();
    assert_eq!(compacted.bytes_before, before.file_bytes);
    assert!(compacted.bytes_after < before.file_bytes);
    let after = inspect(&path);
    assert_eq!(after.storage_stats().catalog_delta_depth, 0);
    assert_eq!(after.storage_stats().generation, before.generation + 1);
    assert_eq!(scan(&after.open_table("keep", None).unwrap()), [live]);
    assert!(after.open_table("drop", Some("drop")).is_err());
    assert!(pinned.open_table("drop", Some("drop")).is_ok());
    assert!(
        compact_goose_db_if_needed(&path, &policy)
            .unwrap()
            .is_none()
    );
}

#[test]
fn native_column_options_validate_schema() {
    let schema = Schema::new(vec![
        Field::new("text", DataType::Utf8, true),
        Field::new("n", DataType::Null, true),
    ]);
    let mut empty = SinkOptions::default();
    empty
        .column_options
        .insert("text".into(), Default::default());
    for options in [
        empty,
        SinkOptions::new().with_column_encoding("text", "delta"),
        SinkOptions::new().with_column_encoding("n", "dictionary"),
        SinkOptions::new().with_column_compression("absent", "lz4"),
        SinkOptions::new().with_column_compression("text", "bogus"),
    ] {
        let err = GooseWriteOptions::from_sink_options(&options)
            .validate_for_schema(&schema)
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::InvalidSql);
    }
}

#[test]
fn native_reads_hidden_filter_before_payload_and_reopens_changed_generation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, false),
    ]);
    let input = batch(
        &schema,
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Int64(3)],
            vec![
                ScalarValue::Utf8("a".repeat(4096)),
                ScalarValue::Utf8("b".repeat(4096)),
            ],
        ],
    );
    GooseDb::append_batches(&path, "records", &schema, std::slice::from_ref(&input)).unwrap();
    let db = inspect(&path);
    let source = db.open_table("records", None).unwrap();
    let rf = RuntimeFilter::from_i64_keys("id", &[2]);
    let (splits, _) = source
        .plan_morsels_with_runtime_filters(Some(&[1]), &[], &[rf], 1024)
        .unwrap();
    assert_eq!(splits.len(), 1);
    let staged = splits[0].downcast_custom::<GooseMorsel>().unwrap();
    let cols = source.morsel_columns(staged).unwrap();
    let limit = cols[staged.predicates[0].0].effective_bytes() as usize;
    let rejected = source.read_stripe(&splits[0], limit).unwrap();
    assert_eq!(rejected.num_rows, 0);
    let rf = RuntimeFilter::from_i64_keys("id", &[3]);
    let (splits, _) = source
        .plan_morsels_with_runtime_filters(Some(&[1]), &[], &[rf], 1024)
        .unwrap();
    let kept = source
        .read_stripe(&splits[0], usize::MAX)
        .unwrap()
        .compact();
    assert_eq!(kept.num_rows, 1);
    assert_eq!(kept.get_row(0), input.get_row(1)[1..]);
    GooseDb::append_batches(&path, "records", &schema, &[input]).unwrap();
    assert!(inspect(&path).root.generation > db.root.generation);
}

fn compat_corpus_schema_and_batch() -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k32", DataType::Int32, true),
        Field::new("d", DataType::Date32, false),
        Field::new("amt", DataType::Decimal(12, 2), true),
        Field::new("score", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, false),
        Field::new("label", DataType::Utf8, true),
        Field::new("raw", DataType::Binary, true),
    ]);
    let n = 64usize;
    let id = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let k32 = (0..n)
        .map(|i| {
            if i % 7 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((i as i32) * 3 - 50)
            }
        })
        .collect();
    let d = (0..n)
        .map(|i| ScalarValue::Date32(19_000 + i as i32))
        .collect();
    let amt = (0..n)
        .map(|i| {
            if i % 11 == 0 {
                ScalarValue::Null(DataType::Decimal(12, 2))
            } else {
                ScalarValue::Decimal128((i as i128) * 125 - 1000, 12, 2)
            }
        })
        .collect();
    let score = (0..n)
        .map(|i| {
            if i % 9 == 0 {
                ScalarValue::Null(DataType::Float64)
            } else {
                ScalarValue::Float64((i as f64) * 0.5 - 10.0)
            }
        })
        .collect();
    let flag = (0..n).map(|i| ScalarValue::Boolean(i % 2 == 0)).collect();
    let label = (0..n)
        .map(|i| {
            if i % 13 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else if i % 2 == 0 {
                ScalarValue::Utf8(format!("k{i}"))
            } else {
                ScalarValue::Utf8(format!("https://service.goose.internal/v2/items/{i:06}"))
            }
        })
        .collect();
    let raw = (0..n)
        .map(|i| {
            if i % 5 == 0 {
                ScalarValue::Null(DataType::Binary)
            } else {
                ScalarValue::Binary(vec![(i as u8), (i.wrapping_mul(7)) as u8, 0xAB, 0xCD])
            }
        })
        .collect();
    let data = batch(&schema, &[id, k32, d, amt, score, flag, label, raw]);
    (schema, data)
}

#[test]
fn root_feature_flags_prevent_rollback_and_enforce_ro_compat() {
    let dir = tempfile::tempdir().unwrap();
    let original = ints(&[10, 20, 30]);

    // 1. Latest generation (slot 1, gen 2) has unknown incompat_features -> MUST reject, NEVER
    //    silently roll back to gen 1 in slot 0!
    let incompat_path = dir.path().join("incompat.goose");
    GooseDb::append_batches(
        &incompat_path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .unwrap();
    let before = inspect(&incompat_path);
    let mut raw = std::fs::read(&incompat_path).unwrap();
    let mut gen2 = before.root;
    gen2.generation += 1;
    gen2.incompat_features = 1u64 << 0;
    let slot1 = gen2.slot() as usize;
    raw[slot1..slot1 + ROOT_BYTES].copy_from_slice(&gen2.encode(HEADER));
    std::fs::write(&incompat_path, &raw).unwrap();
    let err = GooseDb::inspect_location(
        &incompat_path.to_string_lossy(),
        StorageCredentials::default(),
    )
    .err()
    .expect("unknown incompat_features in slot 1 must fail and never roll back");
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(
        err.message
            .contains("Unsupported Goose incompatible feature"),
        "unexpected error: {}",
        err.message
    );

    // 2. Unknown version in slot 1 MUST NOT silently roll back to gen 1 in slot 0.
    let v99_slot1_path = dir.path().join("v99_slot1.goose");
    GooseDb::append_batches(
        &v99_slot1_path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .unwrap();
    let before = inspect(&v99_slot1_path);
    let mut raw = std::fs::read(&v99_slot1_path).unwrap();
    let mut gen2 = before.root;
    gen2.generation += 1;
    gen2.version = 99;
    let slot1 = gen2.slot() as usize;
    raw[slot1..slot1 + ROOT_BYTES].copy_from_slice(&gen2.encode(HEADER));
    std::fs::write(&v99_slot1_path, &raw).unwrap();
    let err = GooseDb::inspect_location(
        &v99_slot1_path.to_string_lossy(),
        StorageCredentials::default(),
    )
    .err()
    .expect("unknown version in slot 1 must fail and never roll back");
    assert!(err.message.contains("Unsupported Goose format version 99"));

    // 3. Non-zero reserved byte with valid CRC MUST fail as unsupported, never roll back.
    let resv_path = dir.path().join("reserved.goose");
    GooseDb::append_batches(
        &resv_path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .unwrap();
    let before = inspect(&resv_path);
    let mut raw = std::fs::read(&resv_path).unwrap();
    let mut gen2_hdr = before.root.encode(HEADER);
    gen2_hdr[HEADER.version + 3] = 0x01; // non-zero reserved byte
    let crc = crc32fast::hash(&gen2_hdr[..HEADER.crc]);
    gen2_hdr[HEADER.crc..HEADER.crc + 4].copy_from_slice(&crc.to_le_bytes());
    let slot1 = ROOT_BYTES;
    raw[slot1..slot1 + ROOT_BYTES].copy_from_slice(&gen2_hdr);
    std::fs::write(&resv_path, &raw).unwrap();
    let err =
        GooseDb::inspect_location(&resv_path.to_string_lossy(), StorageCredentials::default())
            .err()
            .expect("non-zero reserved bytes must fail as unsupported");
    assert!(err.message.contains("reserved bytes"));

    // 4. Unknown ro_compat_features -> read succeeds, write/append/drop rejected!
    let ro_path = dir.path().join("ro_compat.goose");
    GooseDb::append_batches(
        &ro_path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .unwrap();
    let before = inspect(&ro_path);
    let mut raw = std::fs::read(&ro_path).unwrap();
    let mut ro_root = before.root;
    ro_root.ro_compat_features = 1u64 << 3;
    let slot0 = ro_root.slot() as usize;
    let footer_start = (ro_root.committed_len - ROOT_BYTES as u64) as usize;
    raw[slot0..slot0 + ROOT_BYTES].copy_from_slice(&ro_root.encode(HEADER));
    raw[footer_start..footer_start + ROOT_BYTES].copy_from_slice(&ro_root.encode(FOOTER));
    std::fs::write(&ro_path, &raw).unwrap();
    // Reads work cleanly:
    let db_ro = inspect(&ro_path);
    assert_eq!(
        scan(&db_ro.open_table("t", None).unwrap()),
        std::slice::from_ref(&original)
    );
    // Append and drop are rejected:
    let append_err = GooseDb::append_batches(
        &ro_path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .expect_err("append to ro_compat file must be rejected");
    assert_eq!(append_err.code, ErrorCode::InvalidSql);
    assert!(append_err.message.contains("read-only-compatible"));
    let drop_err =
        GooseDb::drop_table(&ro_path, "t").expect_err("drop on ro_compat file must be rejected");
    assert_eq!(drop_err.code, ErrorCode::InvalidSql);
}

#[test]
fn v2_page_level_zone_map_pruning_skips_pages_and_saves_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pruning.goose");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]);
    let n = 65_536usize; // 16 pages of 4,096 rows inside a single stripe.
    let ks: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let payloads: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(format!("payload-row-{i:08}-{}", "x".repeat(48))))
        .collect();
    let data = batch(&schema, &[ks, payloads]);
    GooseDb::append_batches(&path, "t", &schema, std::slice::from_ref(&data)).unwrap();

    let db = inspect(&path);
    assert_eq!(db.format_version(), VERSION);
    assert!(db.page_index_bytes() > 0);

    // Full scan baseline.
    let src_full = db.open_table("t", None).unwrap();
    let (m_full, _) = src_full.plan_morsels(None, &[], 4096).unwrap();
    assert_eq!(m_full.len(), 1);
    let full_rows: usize = m_full
        .iter()
        .flat_map(|m| src_full.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(full_rows, n);
    let full_metrics = src_full.scan_metrics();
    assert_eq!(full_metrics.total_pages, 16);
    assert_eq!(full_metrics.pruned_pages, 0);

    // Selective filter touching only page 0 (k < 1000): skips 15/16 pages!
    let src_sel = db.open_table("t", None).unwrap();
    let filter = goose_ir::col("k").lt(Expr::Literal(ScalarValue::Int64(1000)));
    let (m_sel, _) = src_sel
        .plan_morsels(None, std::slice::from_ref(&filter), 4096)
        .unwrap();
    let sel_rows: usize = m_sel
        .iter()
        .flat_map(|m| src_sel.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(sel_rows, 1000);
    let sel_metrics = src_sel.scan_metrics();
    assert_eq!(sel_metrics.total_pages, 16);
    assert_eq!(sel_metrics.pruned_pages, 15);
    assert!(
        sel_metrics.bytes_read * 4 < full_metrics.bytes_read,
        "expected >4x I/O reduction from page pruning: sel={} vs full={}",
        sel_metrics.bytes_read,
        full_metrics.bytes_read
    );
}

#[test]
fn v2_fsst_encoded_domain_eq_and_prefix_like_pushdown() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fsst.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("url", DataType::Utf8, false),
    ]);
    let n = 20_480usize; // 5 pages -> eligible for FSST.
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let mut rng = 0x9E37_79B9_7F4A_7C15u64;
    let mut next_u64 = || -> u64 {
        rng = rng.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    let urls: Vec<ScalarValue> = (0..n)
        .map(|i| {
            let prefix = match i % 5 {
                0 => "aa00",
                1 => "bb11",
                2 => "cc22",
                3 => "dd33",
                _ => "ee44",
            };
            let hi = next_u64();
            let lo = next_u64();
            ScalarValue::Utf8(format!("{prefix}{hi:016x}{lo:012x}"))
        })
        .collect();
    let data = batch(&schema, &[ids, urls.clone()]);
    GooseDb::append_batches(&path, "web", &schema, std::slice::from_ref(&data)).unwrap();

    let db = inspect(&path);
    let url_col = db
        .catalog
        .table("web")
        .unwrap()
        .stripe(0)
        .unwrap()
        .column(1)
        .unwrap();
    assert!(
        url_col.paged_meta().unwrap().fsst.is_some(),
        "expected FSST table on URL column"
    );

    // 1. Exact Eq pushdown (encoded-domain compare, zero string decode for non-matches).
    let target_str = match &urls[12_345] {
        ScalarValue::Utf8(s) => s.clone(),
        _ => unreachable!(),
    };
    let src_eq = db.open_table("web", None).unwrap();
    let eq_filter = goose_ir::col("url").eq(Expr::Literal(ScalarValue::Utf8(target_str.clone())));
    let (m_eq, _) = src_eq
        .plan_morsels(None, std::slice::from_ref(&eq_filter), 4096)
        .unwrap();
    let eq_batches: Vec<RowVector> = m_eq
        .iter()
        .flat_map(|m| src_eq.read_morsel(m, 4096).unwrap())
        .map(|b| b.compact())
        .filter(|b| b.num_rows > 0)
        .collect();
    assert_eq!(eq_batches.len(), 1);
    assert_eq!(eq_batches[0].num_rows, 1);
    assert_eq!(eq_batches[0].get_row(0)[0], ScalarValue::Int64(12_345));

    // 2. Prefix LIKE pushdown (prefix-only FSST decode).
    let src_pfx = db.open_table("web", None).unwrap();
    let pfx_filter = Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Like,
        args: vec![
            Expr::Column {
                id: Default::default(),
                qualifier: None,
                name: "url".into(),
                data_type: DataType::Utf8,
            },
            Expr::Literal(ScalarValue::Utf8("dd33%".into())),
        ],
        data_type: DataType::Boolean,
    };
    let (m_pfx, _) = src_pfx
        .plan_morsels(Some(&[0]), std::slice::from_ref(&pfx_filter), 4096)
        .unwrap();
    let pfx_count: usize = m_pfx
        .iter()
        .flat_map(|m| src_pfx.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(pfx_count, n / 5);
}

#[test]
fn v2_dict_bitpack_predicate_and_page_crc_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dict_crc.goose");
    let schema = Schema::new(vec![
        Field::new("flag", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let n = 8_192usize;
    let flags: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(["AIR", "RAIL", "SHIP", "TRUCK"][i % 4].into()))
        .collect();
    let vs: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let data = batch(&schema, &[flags, vs]);
    GooseDb::append_batches(&path, "d", &schema, std::slice::from_ref(&data)).unwrap();

    let db = inspect(&path);
    let flag_paged = db
        .catalog
        .table("d")
        .unwrap()
        .stripe(0)
        .unwrap()
        .column(0)
        .unwrap()
        .paged_meta()
        .unwrap();
    assert!(flag_paged.dict.is_some());

    let src = db.open_table("d", None).unwrap();
    let filter = goose_ir::col("flag").eq(Expr::Literal(ScalarValue::Utf8("RAIL".into())));
    let (morsels, _) = src
        .plan_morsels(None, std::slice::from_ref(&filter), 4096)
        .unwrap();
    let rows: usize = morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(rows, n / 4);

    // Flip 1 bit inside the first paged payload and confirm CRC32 detects corruption.
    let mut raw = std::fs::read(&path).unwrap();
    let page_off = flag_paged.data_offset as usize;
    raw[page_off] ^= 0x40;
    std::fs::write(&path, raw).unwrap();
    let corrupted = inspect(&path).open_table("d", None).unwrap();
    let (morsels, _) = corrupted.plan_morsels(None, &[], 4096).unwrap();
    let err = corrupted.read_morsel(&morsels[0], 4096).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(err.message.contains("checksum"));
}

#[test]
fn v2_full_range_uint64_round_trips_through_plain_pages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("u64.goose");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("u", DataType::UInt64, true),
    ]);
    let n = 10_000usize;
    let value = |i: usize| match i % 7 {
        0 => ScalarValue::Null(DataType::UInt64),
        1 => ScalarValue::UInt64(u64::MAX - i as u64),
        _ => ScalarValue::UInt64(i as u64),
    };
    let ks: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let us: Vec<ScalarValue> = (0..n).map(value).collect();
    let data = batch(&schema, &[ks, us]);
    GooseDb::append_batches(&path, "t", &schema, std::slice::from_ref(&data)).unwrap();
    let src = inspect(&path).open_table("t", None).unwrap();
    let collect = |filters: &[Expr]| {
        let (morsels, _) = src.plan_morsels(None, filters, 4096).unwrap();
        let mut rows = Vec::new();
        for m in &morsels {
            for b in src.read_morsel(m, 4096).unwrap() {
                let b = b.compact();
                rows.extend(
                    (0..b.num_rows).map(|r| (b.column(0).get_scalar(r), b.column(1).get_scalar(r))),
                );
            }
        }
        rows
    };
    let all = collect(&[]);
    assert_eq!(all.len(), n);
    for (i, (k, u)) in all.iter().enumerate() {
        assert_eq!((k, u), (&ScalarValue::Int64(i as i64), &value(i)));
    }
    // A sparse filter on another column decodes the UInt64 pages selectively.
    let filter = goose_ir::col("k")
        .eq(Expr::Literal(ScalarValue::Int64(4_096 + 8)))
        .or(goose_ir::col("k").eq(Expr::Literal(ScalarValue::Int64(4_096 + 14))));
    assert_eq!(
        collect(std::slice::from_ref(&filter)),
        [4_096 + 8, 4_096 + 14].map(|i| (ScalarValue::Int64(i as i64), value(i)))
    );
}

#[test]
fn shared_v2_col_metas_reject_malformed_coalesce_windows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("coalesce.goose");
    let schema = Schema::new(vec![
        Field::new("flag", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let n = 8_192usize;
    let flags: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(["AIR", "RAIL", "SHIP", "TRUCK"][i % 4].into()))
        .collect();
    let vs: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let data = batch(&schema, &[flags, vs]);
    GooseDb::append_batches(&path, "d", &schema, std::slice::from_ref(&data)).unwrap();

    let db = inspect(&path);
    let stripe = db.catalog.table("d").unwrap().stripe(0).unwrap();
    let columns: Vec<ColumnChunkMeta> = (0..schema.len())
        .map(|i| stripe.column(i).unwrap().to_owned_meta().unwrap())
        .collect();
    let good = columns[0].paged.clone();
    assert!(good.dict.is_some());
    assert_eq!(
        check_coalesce_whole_col(&good),
        usize::try_from(good.storage_bytes()).ok()
    );
    let src = db.open_table("d", None).unwrap();
    let load = |columns: &[ColumnChunkMeta]| {
        let shared = SharedStripeMeta {
            cols: parking_lot::Mutex::new(vec![None; columns.len()]),
            remaining_morsels: std::sync::atomic::AtomicUsize::new(1),
        };
        src.load_shared_v2_col_metas(&shared, &[0], columns, &schema, true, None)
    };
    let loaded = load(&columns).unwrap();
    assert!(loaded[0].1.prefetched_data.is_some());
    assert!(loaded[0].1.dict.is_some());

    let with = |edit: &dyn Fn(&mut PagedColumnMeta)| {
        let mut columns = columns.clone();
        let p = &mut columns[0].paged;
        edit(p);
        let window = check_coalesce_whole_col(p);
        (columns, window)
    };
    // A dictionary that overlaps the data pages keeps the window length unchanged, but the
    // spans no longer tile it, so it must not be sliced out of the coalesced data.
    let (overlap, window) = with(&|p| p.dict.as_mut().unwrap().offset = p.data_offset);
    assert_eq!(window, None);
    assert_eq!(
        load(&overlap).err().unwrap().code,
        ErrorCode::DataCorruption
    );
    // A gap before the page index leaves bytes in the window that no span describes.
    let (gap, window) = with(&|p| p.page_index.offset += 1);
    assert_eq!(window, None);
    assert_eq!(load(&gap).err().unwrap().code, ErrorCode::DataCorruption);
    // Data that runs into the next span is read span by span instead of coalesced.
    let (long_data, window) = with(&|p| p.data_len += 1);
    assert_eq!(window, None);
    match load(&long_data) {
        Ok(metas) => assert!(metas[0].1.prefetched_data.is_none()),
        Err(error) => assert_eq!(error.code, ErrorCode::DataCorruption),
    }
    // Spans before the data or past the end of the address space never form a window.
    assert_eq!(with(&|p| p.data_offset -= 1).1, None);
    assert_eq!(with(&|p| p.page_index.offset = u64::MAX - 1).1, None);
    assert_eq!(with(&|p| p.data_len = u64::MAX).1, None);
    // Slicing a window that is shorter than its spans is rejected, not a panic.
    for len in [0, 3, check_coalesce_whole_col(&good).unwrap() - 1] {
        let short = Bytes::from(vec![0u8; len]);
        assert_eq!(
            slice_coalesced_paged_col(&good, &short).unwrap_err().code,
            ErrorCode::DataCorruption
        );
    }
}

#[test]
fn pgi1_forward_compat_skips_unknown_stats_and_extra_fixed_bytes() {
    use super::paged::PAGE_INDEX_MAGIC;
    use super::paged::PAGE_INDEX_VERSION;
    use super::paged::PageCodec;
    use super::paged::PageEncoding;
    use super::paged::PageEntry;
    use super::paged::PageMinMax;

    // Craft a future PGI1 index with:
    // - fixed_entry_bytes = 30 (4 extra trailing bytes per entry)
    // - compat_flags = 0x0007 (non-zero compat flags -> ignored)
    // - 2 TLV stat records: unknown stat_kind = 99, plus stat_kind = 1 with unknown min_max tag =
    //   77
    let mut buf = Vec::new();
    buf.extend_from_slice(PAGE_INDEX_MAGIC);
    buf.extend_from_slice(&PAGE_INDEX_VERSION.to_le_bytes());
    buf.extend_from_slice(&30u16.to_le_bytes()); // fixed_entry_bytes = 26 + 4
    buf.extend_from_slice(&0u16.to_le_bytes()); // incompat_flags = 0
    buf.extend_from_slice(&7u16.to_le_bytes()); // compat_flags = 7 (ignored)
    buf.extend_from_slice(&1u32.to_le_bytes()); // page_count = 1

    // Entry fixed 26 bytes + 4 extra bytes:
    buf.extend_from_slice(&0u32.to_le_bytes()); // rel_offset
    buf.extend_from_slice(&16u32.to_le_bytes()); // compressed_len
    buf.extend_from_slice(&16u32.to_le_bytes()); // uncompressed_len
    buf.extend_from_slice(&0x1234u32.to_le_bytes()); // crc32
    buf.extend_from_slice(&100u32.to_le_bytes()); // num_rows
    buf.extend_from_slice(&0u32.to_le_bytes()); // null_count
    buf.push(PageEncoding::Plain as u8);
    buf.push(PageCodec::None as u8);
    buf.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]); // future extra fixed field

    // Variable stats block: TLV1 (kind=99, len=5) + TLV2 (kind=1, len=4, unknown tag=77)
    let stats_payload: Vec<u8> = vec![
        99, 5, 0, 1, 2, 3, 4, 5, // unknown stat_kind 99
        1, 4, 0, 77, 0xAA, 0xBB, 0xCC, // minmax with unknown tag 77 -> degrades to None
    ];
    buf.extend_from_slice(&(stats_payload.len() as u16).to_le_bytes());
    buf.extend_from_slice(&stats_payload);

    let decoded = PageIndex::decode(&buf, 1, 16).unwrap();
    assert_eq!(decoded.pages.len(), 1);
    assert_eq!(decoded.pages[0].num_rows, 100);
    assert_eq!(decoded.pages[0].min_max, PageMinMax::None);

    // Unknown incompat_flags bit must fail explicitly.
    let mut bad_flags = buf.clone();
    bad_flags[8..10].copy_from_slice(&(1u16 << 15).to_le_bytes());
    let err = PageIndex::decode(&bad_flags, 1, 16).unwrap_err();
    assert!(err.message.contains("incompatible flags"));

    // Unknown version must fail explicitly.
    let mut bad_ver = buf;
    bad_ver[4..6].copy_from_slice(&2u16.to_le_bytes());
    let err = PageIndex::decode(&bad_ver, 1, 16).unwrap_err();
    assert!(err.message.contains("page index version 2"));

    // Roundtrip normal PGI1 entry with Bytes truncation flags.
    let idx = PageIndex {
        pages: vec![PageEntry {
            rel_offset: 0,
            compressed_len: 10,
            uncompressed_len: 10,
            crc32: 1,
            num_rows: 10,
            null_count: 0,
            encoding: PageEncoding::Plain,
            codec: PageCodec::None,
            min_max: PageMinMax::Bytes {
                lo: b"abc".to_vec(),
                hi: b"xyz".to_vec(),
                truncated_flags: 0,
            },
            sub_blocks: Vec::new(),
        }],
    };
    let enc = idx.encode().unwrap();
    let dec = PageIndex::decode(&enc, 1, 10).unwrap();
    assert_eq!(dec.pages[0].min_max, idx.pages[0].min_max);
}

#[test]
fn page_index_encode_rejects_oversized_stats_block_instead_of_truncating() {
    use super::paged::PageCodec;
    use super::paged::PageEncoding;
    use super::paged::PageEntry;
    use super::paged::PageMinMax;
    use super::paged::SubBlockEntry;

    let page = |sub_blocks: usize, bound_len: usize| PageEntry {
        rel_offset: 0,
        compressed_len: 0,
        uncompressed_len: 0,
        crc32: 0,
        num_rows: 0,
        null_count: 0,
        encoding: PageEncoding::SubBlocks,
        codec: PageCodec::None,
        min_max: PageMinMax::Bytes {
            lo: vec![b'a'; bound_len],
            hi: vec![b'z'; bound_len],
            truncated_flags: 0,
        },
        sub_blocks: (0..sub_blocks)
            .map(|i| SubBlockEntry {
                rel_offset: i as u32,
                compressed_len: 1,
                uncompressed_len: 1,
                crc32: 0,
                num_rows: 1,
                codec: PageCodec::None,
            })
            .collect(),
    };
    // The min/max record (4,009 bytes) and the sub-block directory (63,005 bytes) each fit a
    // `u16` length, but their 67,014-byte stats block does not.
    let fits = PageIndex {
        pages: vec![page(3_000, 0)],
    };
    assert!(fits.encode().is_ok());
    let oversized = PageIndex {
        pages: vec![page(3_000, 2_000)],
    };
    let err = oversized.encode().unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Internal);
    assert!(err.message.contains("stats block"), "{}", err.message);
    // A directory whose own record exceeds the limit is rejected rather than dropped.
    let too_many = PageIndex {
        pages: vec![page(4_000, 0)],
    };
    let err = too_many.encode().unwrap_err();
    assert!(err.message.contains("4000 sub-blocks"), "{}", err.message);
}

#[test]
fn extension_type_fallback_kv_metadata_and_advisory_write_options() {
    use super::catalog_generated::goose::format as fb;
    use super::schema::GooseField;
    use super::schema::GooseLogicalType;
    use super::schema::GooseSchema;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ext.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ]);
    let data = batch(
        &schema,
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Int64(2)],
            vec![
                ScalarValue::Binary(vec![0x01, 0x02, 0x03]),
                ScalarValue::Binary(vec![0x04, 0x05, 0x06]),
            ],
        ],
    );
    GooseDb::append_batches(&path, "geo", &schema, std::slice::from_ref(&data)).unwrap();
    let db = inspect(&path);
    let mut owned = db.catalog.materialize_owned().unwrap();
    // Attach file-, table-, field-, and column-chunk-level KV metadata, an unknown Extension
    // logical type on `payload` backed by Binary, and an unrecognized write hint!
    owned.metadata.insert("file.owner".into(), "goose".into());
    let tbl = owned.tables.get_mut("geo").unwrap();
    tbl.metadata.insert("sort_key".into(), "id".into());
    tbl.schema.fields[1].logical_type = GooseLogicalType::Extension {
        name: "geo.wkb.v99".into(),
        metadata: Some("crs=EPSG:4326".into()),
    };
    tbl.schema.fields[1]
        .metadata
        .insert("unit".into(), "wkb".into());
    tbl.stripes[0].columns[1]
        .metadata
        .insert("custom_stat".into(), "ok".into());
    tbl.options.compression = Some("future_codec_v9".into());

    let mut out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    out.seek(SeekFrom::End(0)).unwrap();
    let fb_bytes = encode_snapshot_fb(&owned).unwrap();
    let mut admitted = crate::local_io::AdmittedFile::new(out).unwrap();
    publish_local(&mut admitted, db.root.generation + 1, &fb_bytes).unwrap();
    drop(admitted);

    // Reopen: unknown write option warns & ignores, unknown Extension reads as Binary,
    // and all 3 levels of KV metadata roundtrip intact!
    let reopened = inspect(&path);
    assert_eq!(
        reopened
            .catalog
            .file_metadata
            .get("file.owner")
            .map(String::as_str),
        Some("goose")
    );
    let loc = &reopened.catalog.tables["geo"];
    assert_eq!(loc.metadata.get("sort_key").map(String::as_str), Some("id"));
    assert_eq!(
        loc.schema.fields[1]
            .metadata
            .get("unit")
            .map(String::as_str),
        Some("wkb")
    );
    let got = scan(&reopened.open_table("geo", None).unwrap());
    assert_eq!(got, [data]);

    // Reserved nested List type in schema fails explicitly as unsupported (never panics).
    let list_schema = GooseSchema {
        fields: vec![GooseField {
            id: 1,
            name: "tags".into(),
            physical_type: fb::PhysicalType::Null,
            logical_type: GooseLogicalType::List {
                element: Box::new(GooseField {
                    id: 2,
                    name: "item".into(),
                    physical_type: fb::PhysicalType::Binary,
                    logical_type: GooseLogicalType::Utf8,
                    nullable: true,
                    metadata: BTreeMap::new(),
                }),
            },
            nullable: true,
            metadata: BTreeMap::new(),
        }],
        metadata: BTreeMap::new(),
    };
    let err = list_schema.to_ir().unwrap_err();
    assert!(err.message.contains("Unsupported Goose nested type List"));
}

#[test]
fn mixed_stripe_filter_on_non_paged_column_returns_matching_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed.goose");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]);
    let n = 5_000usize;
    let ks: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let vs: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(format!("val-{i}")))
        .collect();
    let data = batch(&schema, &[ks, vs]);
    // Column `k` uses `Frame` pages, column `v` uses adaptive pages -> mixed page encodings.
    let mut fragment = GooseFragment::new(
        Cursor::new(Vec::new()),
        &schema,
        &GooseWriteOptions {
            column_options: [(
                "k".into(),
                GooseColumnWriteOptions {
                    encoding: Some("frame".into()),
                    compression: None,
                },
            )]
            .into(),
            ..GooseWriteOptions::default()
        },
    )
    .unwrap();
    fragment.write_batch(&data).unwrap();
    std::fs::write(&path, fragment.finish().unwrap().0.into_inner()).unwrap();

    let src = inspect(&path).open_table("data", None).unwrap();
    let filter = goose_ir::col("k").eq(Expr::Literal(ScalarValue::Int64(4_500)));
    let (morsels, _) = src.plan_morsels(None, &[filter], 4096).unwrap();
    let rows: Vec<RowVector> = morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 4096).unwrap())
        .map(|b| b.compact())
        .filter(|b| b.num_rows > 0)
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].num_rows, 1);
    assert_eq!(rows[0].get_row(0)[1], ScalarValue::Utf8("val-4500".into()));
}

#[test]
fn table_level_hll_merges_accurately_across_stripes_and_timestamps_store_nanos() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hll_ts.goose");
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("ts", DataType::TimestampMicros, false),
    ]);
    // Write 4 separate stripes with overlapping ranges [0..20_000) across 20_000 distinct keys
    // so per-stripe ranges overlap completely — table-level 1024-reg HLL must still estimate ~20K!
    let mut all_batches = Vec::new();
    for s in 0..4usize {
        let mut ks = Vec::with_capacity(5_000);
        let mut ts = Vec::with_capacity(5_000);
        for i in 0..5_000usize {
            let key = (i * 4 + s) as i64;
            ks.push(ScalarValue::Int64(key));
            ts.push(ScalarValue::TimestampMicros(
                1_700_000_000_000_000 + key * 100,
            ));
        }
        let b = batch(&schema, &[ks, ts]);
        GooseDb::append_batches(&path, "t", &schema, std::slice::from_ref(&b)).unwrap();
        all_batches.push(b);
    }
    let db = inspect(&path);
    let src = db.open_table("t", None).unwrap();
    let ndv = src.distinct_estimate("k").unwrap().costing_value();
    assert!(
        (16_000..=24_000).contains(&ndv),
        "expected table-level merged HLL NDV near 20,000, got {ndv}"
    );
    // Verify TimestampMicros roundtrip & pruning via Unix nanoseconds on disk!
    let expected = RowVector::concat(Arc::new(schema), &all_batches).unwrap();
    let got = RowVector::concat(Arc::new(src.schema().clone()), &scan(&src)).unwrap();
    assert_eq!(got, expected);

    let target_ts = 1_700_000_000_000_000i64 + 19_999 * 100;
    let filter = goose_ir::col("ts").eq(Expr::Literal(ScalarValue::TimestampMicros(target_ts)));
    let (morsels, _) = src.plan_morsels(None, &[filter], 4096).unwrap();
    let matched: usize = morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(matched, 1);
}

#[test]
fn decimal_scale_mismatch_and_int32_rf_never_unsoundly_prune_page() {
    use super::paged::PageCodec;
    use super::paged::PageEncoding;
    use super::paged::PageEntry;
    use super::paged::PageMinMax;
    use crate::parquet_decoder::EarlyPredicate;

    let entry = PageEntry {
        rel_offset: 0,
        compressed_len: 16,
        uncompressed_len: 16,
        crc32: 0,
        num_rows: 100,
        null_count: 0,
        encoding: PageEncoding::ForBitPack,
        codec: PageCodec::None,
        min_max: PageMinMax::I128(100, 200),
        sub_blocks: Vec::new(),
    };
    let dec_col = DataType::Decimal(18, 2);
    // Different scale (scale 0 vs column scale 2) must NOT prune.
    let mismatch_pred = EarlyPredicate::Cmp {
        op: goose_ir::BinaryOp::Eq,
        lit: ScalarValue::Decimal128(1, 18, 0),
    };
    assert!(!page_pruned_by_predicates(
        &entry,
        &dec_col,
        &[mismatch_pred]
    ));

    // Int32 RuntimeFilter on a Decimal column must NOT prune.
    let i32_rf = RuntimeFilter::from_i32_keys("amt", &[1]);
    assert!(!page_pruned_by_predicates(
        &entry,
        &dec_col,
        &[EarlyPredicate::Runtime(i32_rf)]
    ));
}

#[test]
fn fuzz_corrupted_flatbuffers_catalog_never_panics() {
    let mut seed = 0xCAFE_BABE_1234_5678u64;
    let mut next_u64 = || -> u64 {
        seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    // Build one valid FlatBuffers catalog snapshot to mutate as well as pure random payloads.
    let (schema, data) = compat_corpus_schema_and_batch();
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("seed.goose");
    GooseDb::append_batches(&seed_path, "compat", &schema, &[data]).unwrap();
    let db = inspect(&seed_path);
    let owned = db.catalog.materialize_owned().unwrap();
    let valid_fb = encode_snapshot_fb(&owned).unwrap();

    // 1. Pure random byte slices with and without the "GSDB" file identifier.
    for i in 0..200usize {
        let len = (next_u64() as usize) % 512;
        let mut buf = vec![0u8; len];
        for b in &mut buf {
            *b = (next_u64() & 0xFF) as u8;
        }
        if i % 2 == 0 && buf.len() >= 8 {
            buf[4..8].copy_from_slice(b"GSDB");
        }
        if let Err(err) = VerifiedSegment::new(Bytes::from(buf)) {
            assert_eq!(err.code, ErrorCode::DataCorruption);
        }
    }

    // 2. Single- and multi-byte mutations + truncations of a valid FlatBuffers catalog, exercising
    //    both `VerifiedSegment::new` and full `read_catalog` (never panics!).
    for i in 0..300usize {
        let mut mutated = valid_fb.clone();
        match i % 3 {
            0 => {
                // Random truncation
                let new_len = (next_u64() as usize) % mutated.len().max(1);
                mutated.truncate(new_len);
            }
            1 => {
                // Flip 1..=4 random bytes
                let flips = 1 + (next_u64() as usize % 4);
                for _ in 0..flips {
                    let pos = (next_u64() as usize) % mutated.len();
                    mutated[pos] ^= (1u8 << ((next_u64() as u8) & 7)) | 0x01;
                }
            }
            _ => {
                // Overwrite a random 4-byte offset with extreme values (0xFFFF_FFFF / 0)
                if mutated.len() >= 12 {
                    let pos = 8 + ((next_u64() as usize) % (mutated.len() - 12));
                    let v: u32 = if i % 2 == 0 { u32::MAX } else { 0 };
                    mutated[pos..pos + 4].copy_from_slice(&v.to_le_bytes());
                }
            }
        }
        let mut cursor = Cursor::new(vec![0u8; DATA_START as usize]);
        cursor.set_position(DATA_START);
        if let Ok(root) = write_footer(&mut cursor, 1, &mutated) {
            let _ = write_slot(&mut cursor, root);
            let bytes = Bytes::from(cursor.into_inner());
            let len = bytes.len() as u64;
            let res = read_committed_catalog(len, root_from_tail(&bytes, len), |off, sz| {
                let s = off as usize;
                Ok(bytes.slice(s..s + sz))
            });
            if let Err(err) = res {
                assert_eq!(err.code, ErrorCode::DataCorruption);
            }
        }
    }
}

#[test]
fn long_scalar_bounds_enclose_the_original() {
    use super::schema::decode_scalar_bound;
    use super::schema::encode_scalar_bound;

    let check = |value: ScalarValue, expected: Option<ScalarValue>| {
        let bound = |upper| {
            let encoded = encode_scalar_bound(&value, upper).unwrap();
            assert!(encoded.len() <= 65);
            decode_scalar_bound(&encoded, upper).unwrap()
        };
        assert!(bound(false).unwrap() <= value);
        assert_eq!(bound(true), expected);
        assert!(expected.is_none_or(|upper| upper > value));
    };
    for (prefix, end, successor) in [
        (
            "a".repeat(61),
            "\u{d7ff}",
            Some(format!("{}\u{e000}", "a".repeat(61))),
        ),
        ("a".repeat(63), "é", Some(format!("{}b", "a".repeat(62)))),
        (
            "a".repeat(63),
            "\u{7f}",
            Some(format!("{}b", "a".repeat(62))),
        ),
        (
            "a".repeat(60),
            "\u{10ffff}",
            Some(format!("{}b", "a".repeat(59))),
        ),
        ("\u{10ffff}".repeat(16), "", None),
    ] {
        check(
            ScalarValue::Utf8(format!("{prefix}{end}tail")),
            successor.map(ScalarValue::Utf8),
        );
    }
    let mut bytes = vec![0xff; 65];
    check(ScalarValue::Binary(bytes.clone()), None);
    bytes[60] = 7;
    let mut upper = bytes[..61].to_vec();
    upper[60] = 8;
    check(ScalarValue::Binary(bytes), Some(ScalarValue::Binary(upper)));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("binary.goose");
    let schema = Schema::new(vec![Field::new("b", DataType::Binary, false)]);
    let value = ScalarValue::Binary(vec![7; 65]);
    let data = batch(&schema, &[vec![value.clone()]]);
    GooseDb::append_batches(&path, "t", &schema, &[data]).unwrap();
    let src = inspect(&path).open_table("t", None).unwrap();
    let eq = |v| goose_ir::col("b").eq(Expr::Literal(v));
    assert_eq!(
        scan_values(&src, &[eq(ScalarValue::Binary(vec![8]))], 0)
            .1
            .pruned_files,
        1
    );
    assert_eq!(scan_values(&src, &[eq(value.clone())], 0).0, [value]);
    // Legacy upper tags contain unincremented prefixes.
    for tag in [19, 20] {
        assert_eq!(decode_scalar_bound(&[tag, b'z'], true).unwrap(), None);
    }
}

#[test]
fn truncated_string_bounds_unknown_scalar_tag_and_nan_summary_completeness() {
    use super::schema::MAX_SCALAR_BYTES_LEN;
    use super::schema::decode_scalar_bound;
    use super::schema::encode_scalar_bound;

    // 1. Unknown future scalar tag returns Ok(None) (conservative skip-pruning) instead of error.
    assert_eq!(decode_scalar_bound(&[0xEE, 1, 2, 3], false).unwrap(), None);
    assert_eq!(decode_scalar_bound(&[0xEE, 1, 2, 3], true).unwrap(), None);

    // 2. Strings > 64 bytes cap encoded bound length at <= 65 bytes (1 tag + 64B prefix), preserve
    //    a sound lower bound on min, and round max up.
    let long_a = "a".repeat(200);
    let long_z = "z".repeat(200);
    let enc_min = encode_scalar_bound(&ScalarValue::Utf8(long_a.clone()), false).unwrap();
    let enc_max = encode_scalar_bound(&ScalarValue::Utf8(long_z.clone()), true).unwrap();
    assert!(enc_min.len() <= 1 + MAX_SCALAR_BYTES_LEN);
    assert!(enc_max.len() <= 1 + MAX_SCALAR_BYTES_LEN);
    assert_eq!(
        decode_scalar_bound(&enc_min, false).unwrap(),
        Some(ScalarValue::Utf8("a".repeat(MAX_SCALAR_BYTES_LEN)))
    );
    let expected_max = Some(ScalarValue::Utf8(format!("{}{{", "z".repeat(63))));
    assert_eq!(decode_scalar_bound(&enc_max, true).unwrap(), expected_max);

    // 3. Multi-stripe delta append with long max followed by short max must NOT overwrite max!
    let dir = tempfile::tempdir().unwrap();
    let spath = dir.path().join("long_str.goose");
    let sschema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let b1 = batch(
        &sschema,
        &[vec![
            ScalarValue::Utf8(long_a),
            ScalarValue::Utf8(long_z.clone()),
        ]],
    );
    let b2 = batch(
        &sschema,
        &[vec![
            ScalarValue::Utf8("b".into()),
            ScalarValue::Utf8("c".into()),
        ]],
    );
    GooseDb::append_batches(&spath, "t", &sschema, &[b1]).unwrap();
    GooseDb::append_batches(&spath, "t", &sschema, &[b2]).unwrap();
    let db = inspect(&spath);
    let summary = &db.catalog.tables["t"].column_summaries[0];
    assert!(summary.min.is_some());
    assert_eq!(summary.max, expected_max);
    let src = db.open_table("t", None).unwrap();
    assert_eq!(src.column_stats("s").unwrap().max_value, expected_max);
    let (_, stats) = scan_values(&src, &[goose_ir::col("s").eq(utf8_lit("zzzz~"))], 0);
    assert_eq!(stats.pruned_files, 2);

    // 4. NaN stripe poisons table-level min/max so optimizer never prunes valid values on that
    //    stripe, and non-all-null NaN column must never report Exact(0) distinct count.
    let fpath = dir.path().join("nan_summary.goose");
    let fschema = Schema::new(vec![Field::new("f", DataType::Float64, false)]);
    let fb1 = batch(
        &fschema,
        &[vec![ScalarValue::Float64(1.0), ScalarValue::Float64(2.0)]],
    );
    let fb2 = batch(
        &fschema,
        &[vec![
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(100.0),
        ]],
    );
    GooseDb::append_batches(&fpath, "t", &fschema, &[fb1]).unwrap();
    GooseDb::append_batches(&fpath, "t", &fschema, &[fb2]).unwrap();
    let fsrc = inspect(&fpath).open_table("t", None).unwrap();
    let fst = fsrc.column_stats("f").unwrap();
    assert!(fst.min_value.is_none());
    assert!(fst.max_value.is_none());
    assert!(
        !matches!(
            fst.distinct_count,
            Some(goose_ir::stats::Estimate::Exact { value: 0, .. })
        ),
        "non-all-null NaN column must never report Exact(0)"
    );
    let filt = goose_ir::col("f").gt(Expr::Literal(ScalarValue::Float64(50.0)));
    let (morsels, _) = fsrc.plan_morsels(None, &[filt], 4096).unwrap();
    let mut found = Vec::new();
    for m in &morsels {
        for rv in fsrc.read_morsel(m, 4096).unwrap() {
            for r in 0..rv.num_rows {
                found.push(rv.column(0).get_scalar(r));
            }
        }
    }
    assert!(
        found.contains(&ScalarValue::Float64(100.0)),
        "stripe with NaN must not be pruned when querying f > 50.0 (got {found:?})"
    );
}

#[test]
fn large_binary_sub_blocks_byte_capped_stripes_pruning_and_projection() {
    use goose_vector::BinaryViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large_blobs.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("blob", DataType::Binary, false),
    ]));
    // 70 rows x 1 MiB binary (70 MiB total) -> auto-splits into byte-capped stripes (63 + 7 <= 64
    // MiB) and `PageEncoding::SubBlocks` (each sub-block ~1 MiB).
    let n_rows = 70usize;
    let blob_len = 1 << 20;
    let mut ids = goose_vector::MutableBuffer::<i64>::with_capacity(n_rows);
    ids.resize(n_rows, 0);
    let mut bv = BinaryViewBuilder::with_capacity_and_bytes(n_rows, n_rows * blob_len);
    let mut blob_buf = vec![0u8; blob_len];
    for i in 0..n_rows {
        ids.as_mut_slice()[i] = i as i64;
        // Deterministic incompressible-ish pattern with row tag at start & end.
        for (j, byte) in blob_buf.iter_mut().enumerate() {
            *byte = ((i * 31 + j * 17) & 0xFF) as u8;
        }
        blob_buf[0..8].copy_from_slice(&(i as u64).to_le_bytes());
        bv.try_append(&blob_buf).unwrap();
    }
    let rv = RowVector::new(
        schema.clone(),
        vec![
            Arc::new(goose_vector::Vector::Flat(
                goose_vector::FlatVector::Int64 {
                    values: ids.freeze(),
                    nulls: None,
                },
            )),
            Arc::new(goose_vector::Vector::Flat(bv.finish())),
        ],
    )
    .unwrap();
    GooseDb::append_batches(&path, "blobs", &schema, &[rv]).unwrap();

    let db = inspect(&path);
    let tv = db.catalog.table("blobs").unwrap();
    assert!(
        tv.num_stripes() >= 2,
        "40 MiB large-binary table should auto-split into multiple byte-capped stripes (got {})",
        tv.num_stripes()
    );

    // Verify PGI1 contains `PageEncoding::SubBlocks` with <= ~1 MiB (+ header) sub-blocks.
    let sv0 = tv.stripe(0).unwrap();
    let blob_pm = sv0.column(1).unwrap().paged_meta().unwrap();
    let file_bytes = std::fs::read(&path).unwrap();
    let pi_s = blob_pm.page_index.offset as usize;
    let pi_e = pi_s + blob_pm.page_index.compressed_len as usize;
    let pi = PageIndex::decode(
        &file_bytes[pi_s..pi_e],
        blob_pm.page_count,
        blob_pm.data_len,
    )
    .unwrap();
    assert_eq!(pi.pages[0].encoding, PageEncoding::SubBlocks);
    assert!(pi.pages[0].sub_blocks.len() > 1);
    for sb in &pi.pages[0].sub_blocks {
        assert!(sb.num_rows >= 1);
        assert!(sb.uncompressed_len <= (2 << 20));
    }

    // 1. Point lookup `WHERE id = 23` reads ONLY the single matching ~1 MiB sub-block!
    let src = db.open_table("blobs", None).unwrap();
    let pred = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(23)));
    let (morsels, _) = src.plan_morsels(None, &[pred], 4096).unwrap();
    assert_eq!(morsels.len(), 1);
    let out = src.read_morsel(&morsels[0], 4096).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].num_rows, 1);
    assert_eq!(out[0].column(0).get_scalar(0), ScalarValue::Int64(23));
    if let ScalarValue::Binary(got_blob) = out[0].column(1).get_scalar(0) {
        assert_eq!(got_blob.len(), blob_len);
        assert_eq!(&got_blob[0..8], &23u64.to_le_bytes());
    } else {
        panic!("expected binary scalar");
    }
    let pt_metrics = src.scan_metrics();
    assert!(
        pt_metrics.bytes_read < (4 << 20),
        "point lookup on 40 MiB blob table should read ~1 MiB, got {} bytes",
        pt_metrics.bytes_read
    );

    // 2. Projection excluding `blob` (`SELECT id`) never reads the blob column at all!
    let src_proj = db.open_table("blobs", None).unwrap();
    let (pmorsels, _) = src_proj.plan_morsels(Some(&[0]), &[], 4096).unwrap();
    let mut count = 0usize;
    for m in &pmorsels {
        for b in src_proj.read_morsel(m, 4096).unwrap() {
            count += b.num_rows;
        }
    }
    assert_eq!(count, n_rows);
    let proj_metrics = src_proj.scan_metrics();
    assert!(
        proj_metrics.bytes_read < (512 << 10),
        "id-only projection should never read blobs, got {} bytes",
        proj_metrics.bytes_read
    );
}

#[test]
fn overlapping_stripes_report_true_bounds_and_corrupt_lz4_root_never_overflows() {
    // 1. Corrupt LZ4 root with `uncompressed_len = u64::MAX` must return Invalid (no overflow!).
    let bad_root = Root {
        version: VERSION,
        catalog_codec: CATALOG_CODEC_LZ4,
        incompat_features: 0,
        ro_compat_features: 0,
        generation: 1,
        committed_len: DATA_START + ROOT_BYTES as u64 + 16,
        catalog_offset: DATA_START,
        compressed_len: 16,
        uncompressed_len: u64::MAX,
        catalog_crc32: 0,
    };
    let encoded = bad_root.encode(HEADER);
    assert!(matches!(
        Root::decode_checked(&encoded, HEADER, bad_root.committed_len),
        RootDecode::Unsupported(_)
    ));

    // 2. Overlapping stripes expose their true overlapping bounds so grouping/ranges detects
    //    overlap and falls back cleanly instead of assuming disjointness.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("overlap.goose");
    let s1 = ints(&(1..=100).collect::<Vec<_>>());
    let s2 = ints(&(50..=150).collect::<Vec<_>>());
    GooseDb::append_batches(&path, "k", &s1.schema, std::slice::from_ref(&s1)).unwrap();
    GooseDb::append_batches(&path, "k", &s2.schema, std::slice::from_ref(&s2)).unwrap();
    let src = inspect(&path).open_table("k", None).unwrap();
    let (morsels, _) = src.plan_morsels(None, &[], 4096).unwrap();
    assert_eq!(morsels.len(), 2);
    let b0 = src.replayable_integer_bounds(&morsels[0], 0).unwrap();
    let b1 = src.replayable_integer_bounds(&morsels[1], 0).unwrap();
    assert_eq!(b0, (1, 100));
    assert_eq!(b1, (50, 150));
    assert!(
        b1.0 <= b0.1,
        "overlapping stripes must retain overlapping bounds"
    );
}

#[test]
fn minimal_64bit_physical_types_and_sort_keys_roundtrip() {
    use super::catalog::SortKey;
    use super::catalog_generated::goose::format as fb;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("minimal_types.goose");
    let schema = Schema::new(vec![
        Field::new("i8", DataType::Int8, false),
        Field::new("i16", DataType::Int16, false),
        Field::new("i32", DataType::Int32, false),
        Field::new("i64", DataType::Int64, false),
        Field::new("u8", DataType::UInt8, false),
        Field::new("u16", DataType::UInt16, false),
        Field::new("u32", DataType::UInt32, false),
        Field::new("u64", DataType::UInt64, false),
        Field::new("f32", DataType::Float32, false),
        Field::new("f64", DataType::Float64, false),
        Field::new("d", DataType::Date32, false),
        Field::new("ts", DataType::TimestampMicros, false),
        Field::new("dec64", DataType::Decimal(12, 2), false),
        Field::new("dec128", DataType::Decimal(30, 4), false),
        Field::new("b", DataType::Boolean, false),
        Field::new("s", DataType::Utf8, false),
        Field::new("bin", DataType::Binary, false),
    ]);
    let data = batch(
        &schema,
        &[
            vec![ScalarValue::Int8(-5), ScalarValue::Int8(120)],
            vec![ScalarValue::Int16(-1000), ScalarValue::Int16(2000)],
            vec![ScalarValue::Int32(-100_000), ScalarValue::Int32(200_000)],
            vec![
                ScalarValue::Int64(-1_000_000_000),
                ScalarValue::Int64(9_000_000_000),
            ],
            vec![ScalarValue::UInt8(0), ScalarValue::UInt8(255)],
            vec![ScalarValue::UInt16(0), ScalarValue::UInt16(65_535)],
            vec![ScalarValue::UInt32(0), ScalarValue::UInt32(u32::MAX)],
            vec![ScalarValue::UInt64(0), ScalarValue::UInt64(u64::MAX)],
            vec![ScalarValue::Float32(-1.5), ScalarValue::Float32(3.25)],
            vec![ScalarValue::Float64(-1e12), ScalarValue::Float64(2.5e12)],
            vec![ScalarValue::Date32(19_000), ScalarValue::Date32(19_500)],
            vec![
                ScalarValue::TimestampMicros(1_700_000_000_000_000),
                ScalarValue::TimestampMicros(1_700_000_001_000_000),
            ],
            vec![
                ScalarValue::Decimal128(12345, 12, 2),
                ScalarValue::Decimal128(-99999, 12, 2),
            ],
            vec![
                ScalarValue::Decimal128(10i128.pow(25), 30, 4),
                ScalarValue::Decimal128(-10i128.pow(25), 30, 4),
            ],
            vec![ScalarValue::Boolean(false), ScalarValue::Boolean(true)],
            vec![
                ScalarValue::Utf8("alpha".into()),
                ScalarValue::Utf8("omega".into()),
            ],
            vec![
                ScalarValue::Binary(vec![0, 1, 2]),
                ScalarValue::Binary(vec![3, 4, 5]),
            ],
        ],
    );
    let opts = GooseWriteOptions {
        page_rows: Some(1024),
        ..Default::default()
    };
    {
        let _lock = lock_sink_target(&path).unwrap();
        write_table_local_locked(
            &path,
            "all_types",
            &schema,
            SinkWriteMode::Append,
            Some(&opts),
            |file, target| {
                let mut writer = StripeWriter::new(&schema, target.prepare_options(&schema)?);
                target.push_batch(file, &mut writer, &data)?;
                target.flush_writer(file, &mut writer)
            },
        )
        .unwrap();
    }
    let db = inspect(&path);
    let mut owned = db.catalog.materialize_owned().unwrap();
    owned.tables.get_mut("all_types").unwrap().sort_keys = vec![SortKey {
        field_id: 4,
        descending: false,
        nulls_first: false,
    }];
    let fb_bytes = encode_snapshot_fb(&owned).unwrap();
    let mut out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    out.seek(SeekFrom::End(0)).unwrap();
    let mut admitted = crate::local_io::AdmittedFile::new(out).unwrap();
    publish_local(&mut admitted, db.root.generation + 1, &fb_bytes).unwrap();
    drop(admitted);

    let reopened = inspect(&path);
    let loc = &reopened.catalog.tables["all_types"];
    assert_eq!(loc.options.page_rows, Some(1024));
    assert_eq!(
        loc.sort_keys,
        vec![SortKey {
            field_id: 4,
            descending: false,
            nulls_first: false
        }]
    );
    // Every field uses only the 7 minimal physical types!
    for f in &loc.schema.fields {
        assert!(matches!(
            f.physical_type,
            fb::PhysicalType::Null
                | fb::PhysicalType::Boolean
                | fb::PhysicalType::Int64
                | fb::PhysicalType::UInt64
                | fb::PhysicalType::Float64
                | fb::PhysicalType::Int128
                | fb::PhysicalType::Binary
        ));
    }
    let got = scan(&reopened.open_table("all_types", None).unwrap());
    assert_eq!(got, std::slice::from_ref(&data));

    // Compaction must preserve `sort_keys`, `schema`, and `metadata`.
    let report = compact_goose_db(&path, false).unwrap();
    assert_eq!(report.tables, 1);
    let after_compact = inspect(&path);
    assert_eq!(
        after_compact.catalog.tables["all_types"].sort_keys,
        vec![SortKey {
            field_id: 4,
            descending: false,
            nulls_first: false
        }]
    );
    assert_eq!(
        scan(&after_compact.open_table("all_types", None).unwrap()),
        [data]
    );
}

#[test]
fn sub_blocks_reject_aliasing_duplicates_and_oom_and_delta_rejects_sibling_stripes() {
    use super::catalog_generated::goose::format as fb;
    use super::paged::PageCodec;
    use super::paged::PageEncoding;
    use super::paged::PageEntry;
    use super::paged::PageMinMax;
    use super::paged::SubBlockEntry;

    // 1. SubBlocks with aliased/overlapping offsets must be rejected by PageIndex::decode.
    let aliased = PageIndex {
        pages: vec![PageEntry {
            rel_offset: 0,
            compressed_len: 32,
            uncompressed_len: 64,
            crc32: 0,
            num_rows: 4,
            null_count: 0,
            encoding: PageEncoding::SubBlocks,
            codec: PageCodec::None,
            min_max: PageMinMax::None,
            sub_blocks: vec![
                SubBlockEntry {
                    rel_offset: 0,
                    compressed_len: 32,
                    uncompressed_len: 32,
                    crc32: 0,
                    num_rows: 2,
                    codec: PageCodec::None,
                },
                SubBlockEntry {
                    rel_offset: 0, // overlaps sub-block 0!
                    compressed_len: 32,
                    uncompressed_len: 32,
                    crc32: 0,
                    num_rows: 2,
                    codec: PageCodec::None,
                },
            ],
        }],
    };
    let err = PageIndex::decode(&aliased.encode().unwrap(), 1, 32).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 2. SubBlocks exceeding total uncompressed cap (> 128 MiB) must be rejected.
    let oom_bomb = PageIndex {
        pages: vec![PageEntry {
            rel_offset: 0,
            compressed_len: 96,
            uncompressed_len: u32::MAX,
            crc32: 0,
            num_rows: 3,
            null_count: 0,
            encoding: PageEncoding::SubBlocks,
            codec: PageCodec::None,
            min_max: PageMinMax::None,
            sub_blocks: vec![
                SubBlockEntry {
                    rel_offset: 0,
                    compressed_len: 32,
                    uncompressed_len: 60 << 20,
                    crc32: 0,
                    num_rows: 1,
                    codec: PageCodec::Zstd,
                },
                SubBlockEntry {
                    rel_offset: 32,
                    compressed_len: 32,
                    uncompressed_len: 60 << 20,
                    crc32: 0,
                    num_rows: 1,
                    codec: PageCodec::Zstd,
                },
                SubBlockEntry {
                    rel_offset: 64,
                    compressed_len: 32,
                    uncompressed_len: 60 << 20,
                    crc32: 0,
                    num_rows: 1,
                    codec: PageCodec::Zstd,
                },
            ],
        }],
    };
    let err = PageIndex::decode(&oom_bomb.encode().unwrap(), 1, 96).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 3. Duplicate STAT_KIND_SUB_BLOCKS TLV record must be rejected.
    let valid_sb = PageIndex {
        pages: vec![PageEntry {
            rel_offset: 0,
            compressed_len: 16,
            uncompressed_len: 16,
            crc32: 0,
            num_rows: 2,
            null_count: 0,
            encoding: PageEncoding::SubBlocks,
            codec: PageCodec::None,
            min_max: PageMinMax::None,
            sub_blocks: vec![SubBlockEntry {
                rel_offset: 0,
                compressed_len: 16,
                uncompressed_len: 16,
                crc32: 0,
                num_rows: 2,
                codec: PageCodec::None,
            }],
        }],
    }
    .encode()
    .unwrap();
    let stats_len_off = 16 + 26;
    let orig_tlv = &valid_sb[stats_len_off + 2..];
    let mut dup_sb = valid_sb[..stats_len_off].to_vec();
    dup_sb.extend_from_slice(&((orig_tlv.len() * 2) as u16).to_le_bytes());
    dup_sb.extend_from_slice(orig_tlv);
    dup_sb.extend_from_slice(orig_tlv);
    let err = PageIndex::decode(&dup_sb, 1, 16).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 4. A PutTable delta op carrying both `table` and sibling `stripes` must fail on open.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("put_table_sibling.goose");
    let first = ints(&[1, 2]);
    GooseDb::append_batches(&path, "t", &first.schema, std::slice::from_ref(&first)).unwrap();
    let base = inspect(&path).root;
    let mut fbb = flatbuffers::FlatBufferBuilder::new();
    let tname = fbb.create_string("t");
    let fname = fbb.create_string("x");
    let f = fb::Field::create(
        &mut fbb,
        &fb::FieldArgs {
            id: 1,
            name: Some(fname),
            physical_type: fb::PhysicalType::Int64,
            logical_type_type: fb::LogicalType::NONE,
            logical_type: None,
            nullable: false,
            metadata: None,
        },
    );
    let fields_v = fbb.create_vector(&[f]);
    let schema_fb = fb::Schema::create(
        &mut fbb,
        &fb::SchemaArgs {
            fields: Some(fields_v),
            metadata: None,
        },
    );
    let tbl_fb = fb::TableEntry::create(
        &mut fbb,
        &fb::TableEntryArgs {
            name: Some(tname),
            schema: Some(schema_fb),
            next_stripe_id: 0,
            total_rows: 0,
            total_storage_bytes: 0,
            stripes: None,
            column_summaries: None,
            options: None,
            metadata: None,
            sort_keys: None,
        },
    );
    let bad_batch = fb::StripeBatch::create(
        &mut fbb,
        &fb::StripeBatchArgs {
            num_columns: 1,
            ..Default::default()
        },
    );
    let tname2 = fbb.create_string("t");
    let op = fb::CatalogDeltaOp::create(
        &mut fbb,
        &fb::CatalogDeltaOpArgs {
            kind: fb::DeltaOpKind::PutTable,
            table_name: Some(tname2),
            table: Some(tbl_fb),
            stripes: Some(bad_batch),
            column_summaries: None,
            added_rows: 0,
            added_storage_bytes: 0,
        },
    );
    let ops_v = fbb.create_vector(&[op]);
    let base_ref = fb::CatalogSegmentRef::new(
        base.catalog_offset,
        base.compressed_len,
        base.uncompressed_len,
        base.catalog_crc32,
        base.catalog_codec,
        0,
        0,
    );
    let seg = fb::CatalogSegment::create(
        &mut fbb,
        &fb::CatalogSegmentArgs {
            version: VERSION,
            metadata: None,
            tables: None,
            base: Some(&base_ref),
            ops: Some(ops_v),
        },
    );
    fb::finish_catalog_segment_buffer(&mut fbb, seg);
    let mut out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    out.seek(SeekFrom::End(0)).unwrap();
    let mut admitted = crate::local_io::AdmittedFile::new(out).unwrap();
    publish_local(&mut admitted, base.generation + 1, fbb.finished_data()).unwrap();
    drop(admitted);
    let err = GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default())
        .err()
        .expect("PutTable delta with sibling stripes must be rejected");
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
#[ignore = "4 GiB (4096 x 1 MiB) large-binary RSS/sub-block verification — run manually with --ignored --nocapture"]
fn bench_4096_x_1mib_large_binary_sub_blocks() {
    use goose_vector::BinaryViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blobs_4096_1mib.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("blob", DataType::Binary, false),
    ]));
    let total_rows = 4_096usize;
    let batch_rows = 64usize;
    let blob_len = 1 << 20;
    let mut blob_buf = vec![0u8; blob_len];
    {
        let _lock = lock_sink_target(&path).unwrap();
        write_table_local_locked(
            &path,
            "blobs",
            &schema,
            SinkWriteMode::Append,
            None,
            |file, target| {
                let mut writer = StripeWriter::new(&schema, target.prepare_options(&schema)?);
                for chunk_start in (0..total_rows).step_by(batch_rows) {
                    let n = (total_rows - chunk_start).min(batch_rows);
                    let mut ids = goose_vector::MutableBuffer::<i64>::with_capacity(n);
                    ids.resize(n, 0);
                    let mut bv = BinaryViewBuilder::with_capacity_and_bytes(n, n * blob_len);
                    for j in 0..n {
                        let i = chunk_start + j;
                        ids.as_mut_slice()[j] = i as i64;
                        blob_buf[0..8].copy_from_slice(&(i as u64).to_le_bytes());
                        blob_buf[blob_len - 8..blob_len].copy_from_slice(&(i as u64).to_le_bytes());
                        bv.try_append(&blob_buf).unwrap();
                    }
                    let rv = RowVector::new(
                        schema.clone(),
                        vec![
                            Arc::new(goose_vector::Vector::Flat(
                                goose_vector::FlatVector::Int64 {
                                    values: ids.freeze(),
                                    nulls: None,
                                },
                            )),
                            Arc::new(goose_vector::Vector::Flat(bv.finish())),
                        ],
                    )
                    .unwrap();
                    target.push_batch(file, &mut writer, &rv)?;
                }
                target.flush_writer(file, &mut writer)
            },
        )
        .unwrap();
    }

    let db = inspect(&path);
    let tv = db.catalog.table("blobs").unwrap();
    let file_len = std::fs::metadata(&path).unwrap().len();
    let src = db.open_table("blobs", None).unwrap();
    let pred = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(2048)));
    let (morsels, _) = src.plan_morsels(None, &[pred], 4096).unwrap();
    assert_eq!(morsels.len(), 1);
    let out = src.read_morsel(&morsels[0], 4096).unwrap();
    assert_eq!(out[0].num_rows, 1);
    let pt = src.scan_metrics();

    let src_id = db.open_table("blobs", None).unwrap();
    let (id_morsels, _) = src_id.plan_morsels(Some(&[0]), &[], 4096).unwrap();
    let mut rows_seen = 0usize;
    for m in &id_morsels {
        for b in src_id.read_morsel(m, 4096).unwrap() {
            rows_seen += b.num_rows;
        }
    }
    assert_eq!(rows_seen, total_rows);
    let id_m = src_id.scan_metrics();
    eprintln!(
        "4096x1MiB: file={} MiB, stripes={}, point_lookup_bytes_read={} KiB, id_proj_bytes_read={} KiB",
        file_len >> 20,
        tv.num_stripes(),
        pt.bytes_read >> 10,
        id_m.bytes_read >> 10,
    );
    assert!(pt.bytes_read < (4 << 20));
    assert!(id_m.bytes_read < (2 << 20));
}

#[test]
fn high_selectivity_scan_preserves_selection_and_utf8_dict_while_flattening_decimal() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("high_sel.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("dt", DataType::Int32, false),
        Field::new("flag", DataType::Utf8, false),
        Field::new("disc", DataType::Decimal(15, 2), false),
    ]));
    let rows = 8_192usize;
    let dts: Vec<i32> = (0..rows as i32).map(|i| i % 100).collect();
    let mut flags = StringViewBuilder::with_capacity(rows);
    let mut discs = Vec::with_capacity(rows);
    for i in 0..rows {
        flags
            .try_append_str(match i % 3 {
                0 => "A",
                1 => "N",
                _ => "R",
            })
            .unwrap();
        discs.push(i128::from((i % 11) as i64));
    }
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&dts),
                nulls: None,
            })),
            Arc::new(Vector::Flat(flags.finish())),
            Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&discs),
                precision: 15,
                scale: 2,
                nulls: None,
            })),
        ],
    )
    .unwrap();
    GooseDb::append_batches(&path, "lineitem", &schema, &[batch]).unwrap();

    let db = inspect(&path);
    let src = db.open_table("lineitem", Some("lineitem")).unwrap();
    // 95% selectivity (dt < 95): must emit zero-copy SelectionVector, keep Utf8 as Dictionary,
    // and materialize Decimal128 to Flat so fused_decimal kernels stay on their dense fast path.
    let filter_high = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "dt".into(),
            data_type: DataType::Int32,
        }),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int32(95))),
        data_type: DataType::Boolean,
    };
    let (morsels, _) = src
        .plan_morsels(Some(&[1, 2]), &[filter_high], READ_BATCH_ROWS)
        .unwrap();
    let mut high_batches = Vec::new();
    for m in &morsels {
        src.read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
            high_batches.push(b);
            Ok(true)
        })
        .unwrap();
    }
    assert!(!high_batches.is_empty());
    let high_rows: usize = high_batches.iter().map(RowVector::active_rows).sum();
    let expected_high = dts.iter().filter(|&&v| v < 95).count();
    assert_eq!(high_rows, expected_high);
    assert!(
        high_batches.iter().any(|b| b.selection.is_some()),
        "high-selectivity filtered scan should preserve SelectionVector without compacting"
    );
    for b in &high_batches {
        assert!(
            matches!(b.column(0).as_ref(), Vector::Dictionary(_)),
            "low-cardinality Utf8 column should stay DictionaryVector"
        );
        assert!(
            matches!(
                b.column(1).as_ref(),
                Vector::Flat(FlatVector::Decimal128 { .. })
            ),
            "Decimal128 column should materialize to FlatVector::Decimal128"
        );
    }

    // 5% selectivity (dt < 5): sparse pages (<25%) must still compact and produce exact rows.
    let filter_low = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "dt".into(),
            data_type: DataType::Int32,
        }),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int32(5))),
        data_type: DataType::Boolean,
    };
    let (morsels_low, _) = src
        .plan_morsels(Some(&[1, 2]), &[filter_low], READ_BATCH_ROWS)
        .unwrap();
    let mut low_batches = Vec::new();
    for m in &morsels_low {
        src.read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
            low_batches.push(b);
            Ok(true)
        })
        .unwrap();
    }
    let low_rows: usize = low_batches.iter().map(RowVector::active_rows).sum();
    let expected_low = dts.iter().filter(|&&v| v < 5).count();
    assert_eq!(low_rows, expected_low);
    assert!(low_batches.iter().all(|b| b.selection.is_none()));
}

#[test]
fn sparse_selective_decode_matches_full_decode_across_encodings_and_nulls() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::MutableBitmap;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sparse_sel.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("filter_key", DataType::Int32, false),
        Field::new("filter_dict", DataType::Utf8, false),
        Field::new("for_i64", DataType::Int64, true),
        Field::new("for_dec", DataType::Decimal(15, 2), true),
        Field::new("for_u64", DataType::UInt64, false),
        Field::new("dict_str", DataType::Utf8, true),
        Field::new("dict_dec", DataType::Decimal(15, 2), false),
        Field::new("fsst_str", DataType::Utf8, true),
        Field::new("plain_f64", DataType::Float64, true),
        Field::new("plain_bool", DataType::Boolean, true),
        Field::new("const_i64", DataType::Int64, false),
    ]));
    let rows = 8_500usize;
    let mut filter_keys = Vec::with_capacity(rows);
    let mut filter_dicts = StringViewBuilder::with_capacity(rows);
    let mut for_i64s = Vec::with_capacity(rows);
    let mut for_i64_nulls = MutableBitmap::with_capacity(rows);
    let mut for_decs = Vec::with_capacity(rows);
    let mut for_dec_nulls = MutableBitmap::with_capacity(rows);
    let mut for_u64s = Vec::with_capacity(rows);
    let mut dict_strs = StringViewBuilder::with_capacity(rows);
    let mut dict_decs = Vec::with_capacity(rows);
    let mut fsst_strs = StringViewBuilder::with_capacity(rows);
    let mut plain_f64s = Vec::with_capacity(rows);
    let mut plain_f64_nulls = MutableBitmap::with_capacity(rows);
    let mut plain_bools = MutableBitmap::with_capacity(rows);
    let mut plain_bool_nulls = MutableBitmap::with_capacity(rows);
    let mut const_i64s = Vec::with_capacity(rows);

    for i in 0..rows {
        filter_keys.push((i % 100) as i32);
        filter_dicts
            .try_append_str(match i % 3 {
                0 => "MAIL",
                1 => "SHIP",
                _ => "AIR",
            })
            .unwrap();
        let is_valid = i % 7 != 0;
        for_i64_nulls.push(is_valid);
        for_i64s.push(10_000 + ((i * 37) % 50_000) as i64);
        for_dec_nulls.push(i % 11 != 0);
        for_decs.push(i128::from(100_000 + ((i * 19) % 90_000) as i64));
        for_u64s.push(1_000_000 + ((i * 13) % 40_000) as u64);
        if i % 9 == 0 {
            dict_strs.append_null();
        } else {
            dict_strs
                .try_append_str(match i % 4 {
                    0 => "URGENT",
                    1 => "HIGH",
                    2 => "MEDIUM",
                    _ => "LOW",
                })
                .unwrap();
        }
        dict_decs.push(i128::from((i % 11) as i64));
        if i % 13 == 0 {
            fsst_strs.append_null();
        } else if i % 5 == 0 {
            fsst_strs.try_append_str("tiny").unwrap();
        } else if i % 17 == 0 {
            fsst_strs
                .try_append_str(&format!("café résumé special order comment #{i:05}"))
                .unwrap();
        } else {
            fsst_strs
                .try_append_str(&format!(
                    "furiously regular packages wake carefully along special requests #{i:05}"
                ))
                .unwrap();
        }
        plain_f64_nulls.push(i % 5 != 0);
        plain_f64s.push((i as f64) * 1.25 + 0.5);
        plain_bool_nulls.push(i % 6 != 0);
        plain_bools.push(i % 2 == 0);
        const_i64s.push(42);
    }

    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&filter_keys),
                nulls: None,
            })),
            Arc::new(Vector::Flat(filter_dicts.finish())),
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&for_i64s),
                nulls: Some(for_i64_nulls.freeze()),
            })),
            Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&for_decs),
                precision: 15,
                scale: 2,
                nulls: Some(for_dec_nulls.freeze()),
            })),
            Arc::new(Vector::Flat(FlatVector::UInt64 {
                values: AlignedBuffer::from_slice(&for_u64s),
                nulls: None,
            })),
            Arc::new(Vector::Flat(dict_strs.finish())),
            Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&dict_decs),
                precision: 15,
                scale: 2,
                nulls: None,
            })),
            Arc::new(Vector::Flat(fsst_strs.finish())),
            Arc::new(Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&plain_f64s),
                nulls: Some(plain_f64_nulls.freeze()),
            })),
            Arc::new(Vector::Flat(FlatVector::Boolean {
                values: plain_bools.freeze(),
                nulls: Some(plain_bool_nulls.freeze()),
                len: rows,
            })),
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&const_i64s),
                nulls: None,
            })),
        ],
    )
    .unwrap();
    GooseDb::append_batches(&path, "mixed", &schema, std::slice::from_ref(&batch)).unwrap();

    let db = inspect(&path);
    let src = db.open_table("mixed", Some("mixed")).unwrap();
    // ~1.3% selectivity across two predicates (filter_key < 4 AND filter_dict = 'MAIL'),
    // projecting BOTH a filter column (`filter_dict`) and every payload encoding.
    let f1 = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "filter_key".into(),
            data_type: DataType::Int32,
        }),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int32(4))),
        data_type: DataType::Boolean,
    };
    let f2 = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "filter_dict".into(),
            data_type: DataType::Utf8,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Utf8("MAIL".into()))),
        data_type: DataType::Boolean,
    };
    let proj: Vec<usize> = (1..schema.len()).collect();
    let (morsels, _) = src
        .plan_morsels(Some(&proj), &[f1, f2], READ_BATCH_ROWS)
        .unwrap();
    let mut out_batches = Vec::new();
    for m in &morsels {
        src.read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
            assert!(
                b.selection.is_none(),
                "sparse selective decode should emit dense batches directly"
            );
            out_batches.push(b);
            Ok(true)
        })
        .unwrap();
    }
    let expected_indices: Vec<usize> = (0..rows)
        .filter(|&i| filter_keys[i] < 4 && i % 3 == 0)
        .collect();
    let mut actual_row = 0usize;
    for b in &out_batches {
        for r in 0..b.num_rows {
            let src_idx = expected_indices[actual_row];
            for (out_c, &src_c) in proj.iter().enumerate() {
                assert_eq!(
                    b.column(out_c).get_scalar(r),
                    batch.column(src_c).get_scalar(src_idx),
                    "mismatch at filtered row {actual_row} (src={src_idx}) col={src_c}"
                );
            }
            actual_row += 1;
        }
    }
    assert_eq!(actual_row, expected_indices.len());
}

#[test]
fn fsst_zero_alloc_deserialize_and_direct_like_not_like_pushdown() {
    use goose_ir::Expr;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fsst_like.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_comment", DataType::Utf8, true),
    ]));
    let rows = 4_500usize;
    let mut keys = Vec::with_capacity(rows);
    let mut comments = StringViewBuilder::with_capacity(rows);
    let mut expected_like = Vec::new();
    let mut expected_not_like = Vec::new();
    for i in 0..rows {
        let k = (i as i64) + 1;
        keys.push(k);
        if i % 29 == 0 {
            comments.append_null();
        } else if i % 17 == 0 {
            let s = format!("unusual special pending requests for order #{i:05}");
            comments.try_append_str(&s).unwrap();
            expected_like.push(k);
        } else if i % 23 == 0 {
            let s = format!("café special naïve requests #{i:05}");
            comments.try_append_str(&s).unwrap();
            expected_like.push(k);
        } else if i % 31 == 0 {
            comments.try_append_str("short").unwrap();
            expected_not_like.push(k);
        } else {
            let s = format!("regularly slyly ironic accounts wake carefully #{i:05}");
            comments.try_append_str(&s).unwrap();
            expected_not_like.push(k);
        }
    }
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&keys),
                nulls: None,
            })),
            Arc::new(Vector::Flat(comments.finish())),
        ],
    )
    .unwrap();
    GooseDb::append_batches(&path, "orders", &schema, &[batch]).unwrap();

    let db = inspect(&path);
    let src = db.open_table("orders", Some("orders")).unwrap();
    let col_expr = || Expr::Column {
        id: Default::default(),
        qualifier: None,
        name: "o_comment".into(),
        data_type: DataType::Utf8,
    };

    // Unprojected LIKE '%special%requests%' hits eval_fsst_like_page (negated=false).
    let like = Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Like,
        args: vec![
            col_expr(),
            Expr::Literal(ScalarValue::Utf8("%special%requests%".into())),
        ],
        data_type: DataType::Boolean,
    };
    // Unprojected NOT LIKE '%special%requests%' (Q13 pattern) hits eval_fsst_like_page.
    let not_like = Expr::UnaryExpr {
        op: goose_ir::UnaryOp::Not,
        expr: Box::new(like.clone()),
        data_type: DataType::Boolean,
    };
    let (morsels, _) = src
        .plan_morsels(Some(&[0]), &[not_like], READ_BATCH_ROWS)
        .unwrap();
    let mut got_not_like = Vec::new();
    for m in &morsels {
        for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                if let ScalarValue::Int64(v) = b.column(0).get_scalar(r) {
                    got_not_like.push(v);
                }
            }
        }
    }
    assert_eq!(got_not_like, expected_not_like);

    let (morsels_like, _) = src
        .plan_morsels(Some(&[0]), std::slice::from_ref(&like), READ_BATCH_ROWS)
        .unwrap();
    let mut got_like = Vec::new();
    for m in &morsels_like {
        for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                if let ScalarValue::Int64(v) = b.column(0).get_scalar(r) {
                    got_like.push(v);
                }
            }
        }
    }
    assert_eq!(got_like, expected_like);

    // Projected LIKE '%special%requests%' verifies full decode + residual evaluation parity.
    let (morsels_proj, _) = src
        .plan_morsels(Some(&[0, 1]), &[like], READ_BATCH_ROWS)
        .unwrap();
    let mut got_proj = Vec::new();
    for m in &morsels_proj {
        for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                if let ScalarValue::Int64(v) = b.column(0).get_scalar(r) {
                    got_proj.push(v);
                }
            }
        }
    }
    assert_eq!(got_proj, expected_like);

    // Direct FsstTable::deserialize roundtrip without encoder tables: encode_one +
    // eval_fsst_eq_page and invalid UTF-8 corruption rejection.
    let samples: Vec<&[u8]> = (0..128)
        .map(|i| {
            if i % 2 == 0 {
                b"regularly slyly ironic accounts wake carefully".as_slice()
            } else {
                b"unusual special pending requests for order".as_slice()
            }
        })
        .collect();
    let trained = fsst::FsstTable::train(&samples).expect("FSST train");
    let raw_tbl = trained.serialize();
    let deser = fsst::FsstTable::deserialize(&raw_tbl).expect("FSST deserialize");
    let mut body = Vec::new();
    let rows_in = [
        b"unusual special pending requests for order".as_slice(),
        b"regularly slyly ironic accounts wake carefully".as_slice(),
    ];
    fsst::encode_utf8_fsst_rows(rows_in.len(), |i| Some(rows_in[i]), &trained, &mut body);
    let mut tmp = Vec::new();
    let eq_sel = fsst::eval_fsst_eq_page(
        &body,
        rows_in.len(),
        None,
        None,
        &deser,
        rows_in[0],
        &mut tmp,
    )
    .unwrap();
    assert!(eq_sel.is_selected(0));
    assert!(!eq_sel.is_selected(1));

    // Invalid UTF-8 bytes encoded in FSST must return DataCorruption on decode & LIKE.
    let mut bad_body = Vec::new();
    let bad_rows = [b"\xFF\xFEinvalid".as_slice()];
    fsst::encode_utf8_fsst_rows(1, |i| Some(bad_rows[i]), &trained, &mut bad_body);
    let err = fsst::decode_utf8_fsst_to_vector(&bad_body, 1, None, &deser, &mut tmp)
        .expect_err("invalid UTF-8 must error");
    assert_eq!(err.code, ErrorCode::DataCorruption);
    let mut slab = Vec::new();
    let mut spans = Vec::new();
    let like_err = fsst::eval_fsst_like_page(
        &bad_body,
        1,
        None,
        None,
        &deser,
        "%invalid%",
        false,
        &mut tmp,
        &mut slab,
        &mut spans,
    )
    .expect_err("invalid UTF-8 in LIKE must error");
    assert_eq!(like_err.code, ErrorCode::DataCorruption);
}

#[test]
fn sub_stripe_page_morsels_preserve_exact_rows_metrics_and_bounds() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sub_stripe.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    // 65,536 rows = 1 stripe of 16 aligned 4,096-row pages.
    let rows = 65_536usize;
    let keys: Vec<i64> = (0..rows as i64).collect();
    let mut tags = StringViewBuilder::with_capacity(rows);
    for i in 0..rows {
        tags.try_append_str(&format!("row-payload-{i:06}-alpha"))
            .unwrap();
    }
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&keys),
                nulls: None,
            })),
            Arc::new(Vector::Flat(tags.finish())),
        ],
    )
    .unwrap();
    GooseDb::append_batches(&path, "items", &schema, std::slice::from_ref(&batch)).unwrap();

    let db = inspect(&path);
    // 1. Unfiltered 8-driver scan splits the 16-page stripe across drivers with exact rows &
    //    non-double-counted `total_pages`, and suppresses `replayable_integer_bounds`.
    let src_1 = db.open_table("items", Some("items")).unwrap();
    let (m1, _) = src_1
        .plan_morsels_for_drivers(None, &[], &[], READ_BATCH_ROWS, 1)
        .unwrap();
    assert_eq!(m1.len(), 1);
    assert!(src_1.replayable_integer_bounds(&m1[0], 0).is_some());

    let src_1_unfiltered = db.open_table("items", Some("items")).unwrap();
    let (m1_u, _) = src_1_unfiltered
        .plan_morsels_for_drivers(None, &[], &[], READ_BATCH_ROWS, 1)
        .unwrap();
    for m in &m1_u {
        let _ = src_1_unfiltered.read_morsel(m, READ_BATCH_ROWS).unwrap();
    }
    let bytes_1_unfiltered = src_1_unfiltered.scan_metrics().bytes_read;

    let src_8 = db.open_table("items", Some("items")).unwrap();
    let (m8, _) = src_8
        .plan_morsels_for_drivers(None, &[], &[], READ_BATCH_ROWS, 8)
        .unwrap();
    assert!(
        m8.len() >= 8,
        "expected sub-stripe splitting for 8 drivers, got {} morsels",
        m8.len()
    );
    for m in &m8 {
        assert!(
            src_8.replayable_integer_bounds(m, 0).is_none(),
            "sub-stripe morsels must not report overlapping stripe integer bounds"
        );
    }
    let mut got_keys = Vec::with_capacity(rows);
    let mut got_len_sum = 0usize;
    for m in &m8 {
        for b in src_8.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            for r in 0..b.num_rows {
                if let ScalarValue::Int64(v) = b.column(0).get_scalar(r) {
                    got_keys.push(v);
                }
                if let ScalarValue::Utf8(s) = b.column(1).get_scalar(r) {
                    got_len_sum += s.len();
                }
            }
        }
    }
    assert_eq!(got_keys, keys);
    assert_eq!(got_len_sum, rows * "row-payload-000000-alpha".len());
    assert_eq!(src_8.scan_metrics().total_pages, 16);
    assert!(
        src_8.scan_metrics().bytes_read <= bytes_1_unfiltered,
        "sub-stripe morsels must share stripe metadata without I/O amplification: 8d={} > 1d={}",
        src_8.scan_metrics().bytes_read,
        bytes_1_unfiltered
    );
    // Verify the last sibling morsel clears `SharedStripeMeta` eagerly so prefetched column
    // buffers are released before the full scan's morsel vector drops.
    if let Some(gm) = m8[0].downcast_custom::<GooseMorsel>()
        && let Some(shared) = &gm.shared_meta
    {
        assert_eq!(shared.remaining_morsels.load(Ordering::Acquire), 0);
        assert!(
            shared.cols.lock().iter().all(|slot| slot.is_none()),
            "SharedStripeMeta should release cached columns once all sibling morsels finish"
        );
    }

    // 2. Filtered range scan (`k < 10_000`) splits and preserves exact rows & pruned_pages.
    let range_pred = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "k".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(10_000))),
        data_type: DataType::Boolean,
    };
    let src_f1 = db.open_table("items", Some("items")).unwrap();
    let (mf1, _) = src_f1
        .plan_morsels_for_drivers(
            None,
            std::slice::from_ref(&range_pred),
            &[],
            READ_BATCH_ROWS,
            1,
        )
        .unwrap();
    let mut rows_f1 = 0usize;
    for m in &mf1 {
        for b in src_f1.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            rows_f1 += b.active_rows();
        }
    }
    let src_f8 = db.open_table("items", Some("items")).unwrap();
    let (mf8, _) = src_f8
        .plan_morsels_for_drivers(
            None,
            std::slice::from_ref(&range_pred),
            &[],
            READ_BATCH_ROWS,
            8,
        )
        .unwrap();
    assert!(mf8.len() >= 8);
    let mut got_f8 = Vec::new();
    for m in &mf8 {
        for b in src_f8.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                if let ScalarValue::Int64(v) = b.column(0).get_scalar(r) {
                    got_f8.push(v);
                }
            }
        }
    }
    assert_eq!(rows_f1, 10_000);
    assert_eq!(got_f8, (0..10_000i64).collect::<Vec<_>>());
    assert_eq!(src_f8.scan_metrics().total_pages, 16);
    assert_eq!(
        src_f8.scan_metrics().pruned_pages,
        src_f1.scan_metrics().pruned_pages
    );
    assert!(
        src_f8.scan_metrics().bytes_read <= src_f1.scan_metrics().bytes_read,
        "filtered sub-stripe morsels must not amplify metadata reads: 8d={} > 1d={}",
        src_f8.scan_metrics().bytes_read,
        src_f1.scan_metrics().bytes_read
    );

    // 3. Single-stripe equality point lookup stays 1 morsel even with 8 drivers.
    let eq_pred = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "k".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(12_345))),
        data_type: DataType::Boolean,
    };
    let src_eq = db.open_table("items", Some("items")).unwrap();
    let (meq, _) = src_eq
        .plan_morsels_for_drivers(None, &[eq_pred], &[], READ_BATCH_ROWS, 8)
        .unwrap();
    assert_eq!(
        meq.len(),
        1,
        "single-stripe equality point lookup should not multiply metadata reads across drivers"
    );
}

#[test]
fn plain_bytes_zero_copy_owned_and_selective_decode_handles_utf8_nulls_and_corruption() {
    use goose_ir::BinaryOp;
    use goose_vector::BinaryViewBuilder;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("strings.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("fixed_ascii", DataType::Utf8, false),
        Field::new("fixed_inline", DataType::Utf8, false),
        Field::new("var_utf8", DataType::Utf8, false),
        Field::new("nullable_utf8", DataType::Utf8, true),
        Field::new("bin_col", DataType::Binary, true),
    ]));

    // Exceeds MAX_DICT_CARD (4096) so every string/binary column encodes as Plain + Zstd.
    let rows = 10_000usize;
    let ids: Vec<i64> = (0..rows as i64).collect();
    let mut fixed_ascii = StringViewBuilder::with_capacity(rows);
    let mut fixed_inline = StringViewBuilder::with_capacity(rows);
    let mut var_utf8 = StringViewBuilder::with_capacity(rows);
    let mut nullable_utf8 = StringViewBuilder::with_capacity(rows);
    let mut bin_col = BinaryViewBuilder::with_capacity(rows);

    let mut exp_fixed_ascii = Vec::with_capacity(rows);
    let mut exp_fixed_inline = Vec::with_capacity(rows);
    let mut exp_var_utf8 = Vec::with_capacity(rows);
    let mut exp_nullable_utf8 = Vec::with_capacity(rows);
    let mut exp_bin = Vec::with_capacity(rows);

    for i in 0..rows {
        let fa = format!("Clerk#{i:09}"); // fixed 15 bytes (> INLINE_MAX)
        let fi = format!("K{i:06}"); // fixed 7 bytes (<= INLINE_MAX)
        let vu = if i % 3 == 0 {
            format!("short-{i}")
        } else if i % 3 == 1 {
            format!("日本語-café-🚀-row-{i:06}-payload")
        } else {
            format!("ascii-long-comment-row-{i:06}-extra-text")
        };
        fixed_ascii.try_append_str(&fa).unwrap();
        fixed_inline.try_append_str(&fi).unwrap();
        var_utf8.try_append_str(&vu).unwrap();
        exp_fixed_ascii.push(fa);
        exp_fixed_inline.push(fi);
        exp_var_utf8.push(vu);

        if i % 7 == 0 {
            nullable_utf8.append_null();
            exp_nullable_utf8.push(None);
            bin_col.append_null();
            exp_bin.push(None);
        } else {
            let nu = format!("über-nullable-row-{i:05}");
            nullable_utf8.try_append_str(&nu).unwrap();
            exp_nullable_utf8.push(Some(nu));
            let b = vec![
                (i & 0xff) as u8,
                0xff,
                0xfe,
                0x00,
                ((i >> 8) & 0xff) as u8,
                1,
                2,
                3,
                4,
                5,
                6,
                7,
                8,
                9,
            ];
            bin_col.try_append(&b).unwrap();
            exp_bin.push(Some(b));
        }
    }

    let batch = RowVector::new_with_rows(
        schema.clone(),
        vec![
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: ids.into(),
                nulls: None,
            })),
            Arc::new(Vector::Flat(fixed_ascii.finish())),
            Arc::new(Vector::Flat(fixed_inline.finish())),
            Arc::new(Vector::Flat(var_utf8.finish())),
            Arc::new(Vector::Flat(nullable_utf8.finish())),
            Arc::new(Vector::Flat(bin_col.finish())),
        ],
        rows,
    )
    .unwrap();

    GooseDb::append_batches(&path, "t", &schema, &[batch]).unwrap();

    // 1. Full scan exercises zero-copy `decode_v2_plain_bytes_owned` + pooled `V2StripeDecomp`.
    let db = inspect(&path);
    let src = db.open_table("t", Some("t")).unwrap();
    let (morsels, _) = src.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
    let mut seen = 0usize;
    for m in &morsels {
        for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            for r in 0..b.num_rows {
                let idx = seen;
                assert_eq!(
                    b.column(1).get_scalar(r),
                    ScalarValue::Utf8(exp_fixed_ascii[idx].clone())
                );
                assert_eq!(
                    b.column(2).get_scalar(r),
                    ScalarValue::Utf8(exp_fixed_inline[idx].clone())
                );
                assert_eq!(
                    b.column(3).get_scalar(r),
                    ScalarValue::Utf8(exp_var_utf8[idx].clone())
                );
                match &exp_nullable_utf8[idx] {
                    Some(s) => assert_eq!(b.column(4).get_scalar(r), ScalarValue::Utf8(s.clone())),
                    None => assert!(b.column(4).is_null(r)),
                }
                match &exp_bin[idx] {
                    Some(v) => {
                        assert_eq!(b.column(5).get_scalar(r), ScalarValue::Binary(v.clone()))
                    }
                    None => assert!(b.column(5).is_null(r)),
                }
                seen += 1;
            }
        }
    }
    assert_eq!(seen, rows);

    // 2. Sparse (<25%) filtered scan exercises `decode_plain_bytes_selected_to_vector`.
    let sparse_pred = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "id".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(250))),
        data_type: DataType::Boolean,
    };
    let (fmorsels, _) = src
        .plan_morsels(None, &[sparse_pred], READ_BATCH_ROWS)
        .unwrap();
    let mut sparse_seen = 0usize;
    for m in &fmorsels {
        for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                let ScalarValue::Int64(id) = b.column(0).get_scalar(r) else {
                    panic!("expected Int64 id");
                };
                let idx = id as usize;
                assert_eq!(
                    b.column(1).get_scalar(r),
                    ScalarValue::Utf8(exp_fixed_ascii[idx].clone())
                );
                assert_eq!(
                    b.column(2).get_scalar(r),
                    ScalarValue::Utf8(exp_fixed_inline[idx].clone())
                );
                assert_eq!(
                    b.column(3).get_scalar(r),
                    ScalarValue::Utf8(exp_var_utf8[idx].clone())
                );
                match &exp_nullable_utf8[idx] {
                    Some(s) => assert_eq!(b.column(4).get_scalar(r), ScalarValue::Utf8(s.clone())),
                    None => assert!(b.column(4).is_null(r)),
                }
                match &exp_bin[idx] {
                    Some(v) => {
                        assert_eq!(b.column(5).get_scalar(r), ScalarValue::Binary(v.clone()))
                    }
                    None => assert!(b.column(5).is_null(r)),
                }
                sparse_seen += 1;
            }
        }
    }
    assert_eq!(sparse_seen, 250);

    // 3. Whole-page valid UTF-8 whose row boundary splits a multi-byte char must be rejected.
    // "é" is [0xC3, 0xA9]; split into two 1-byte rows [0xC3] and [0xA9].
    let mut bad_raw = Vec::new();
    bad_raw.push(0u8); // null header: no nulls
    bad_raw.extend_from_slice(&1u32.to_le_bytes()); // min_l = 1
    bad_raw.push(0u8); // bw = 0 (fixed length 1)
    bad_raw.extend_from_slice("é".as_bytes());
    let mut scratch = PageDecodeScratch::new();
    let err = decode_v2_plain_bytes_owned(bad_raw, 2, &DataType::Utf8, &mut scratch).unwrap_err();
    assert!(
        err.to_string().contains("Invalid UTF-8"),
        "expected split multi-byte UTF-8 rejection, got: {err}"
    );
}

#[test]
fn ndv_exact_parity_and_sorted_stripe_binary_search_pruning() {
    use goose_ir::BinaryOp;
    use goose_ir::stats::Estimate;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    // 1. Single-stripe small dimension table: unique Int64 reports Upper(25), unique Utf8 reports
    //    None (matching Parquet without HLL Capped(24,25) undercount), and low-cardinality column
    //    reports Exact(5).
    let dir = tempfile::tempdir().unwrap();
    let dim_path = dir.path().join("dim.goose");
    let dim_schema = Arc::new(Schema::new(vec![
        Field::new("n_key", DataType::Int64, false),
        Field::new("n_name", DataType::Utf8, false),
        Field::new("n_region", DataType::Utf8, false),
    ]));
    let mut names = StringViewBuilder::with_capacity(25);
    let mut regions = StringViewBuilder::with_capacity(25);
    for i in 0..25 {
        names.try_append_str(&format!("NATION_{i:02}")).unwrap();
        regions
            .try_append_str(&format!("REGION_{}", i % 5))
            .unwrap();
    }
    let dim_batch = RowVector::new_with_rows(
        dim_schema.clone(),
        vec![
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: (0..25i64).collect::<Vec<_>>().into(),
                nulls: None,
            })),
            Arc::new(Vector::Flat(names.finish())),
            Arc::new(Vector::Flat(regions.finish())),
        ],
        25,
    )
    .unwrap();
    GooseDb::append_batches(&dim_path, "nation", &dim_schema, &[dim_batch]).unwrap();
    let dim_src = inspect(&dim_path)
        .open_table("nation", Some("nation"))
        .unwrap();
    assert!(
        matches!(
            dim_src.distinct_estimate("n_key"),
            Some(Estimate::Upper { limit: 25, .. })
        ),
        "expected Upper(25) for unique n_key, got {:?}",
        dim_src.distinct_estimate("n_key")
    );
    assert!(
        dim_src.distinct_estimate("n_name").is_none(),
        "expected None for unique non-dict string n_name, got {:?}",
        dim_src.distinct_estimate("n_name")
    );
    assert!(
        matches!(
            dim_src.distinct_estimate("n_region"),
            Some(Estimate::Exact { value: 5, .. })
        ),
        "expected Exact(5) for single-stripe dict n_region, got {:?}",
        dim_src.distinct_estimate("n_region")
    );

    // 2. Multi-stripe table (12 stripes): sorted key with boundary-shared value, full-domain FK,
    //    and near-unique string column.
    let fact_path = dir.path().join("fact.goose");
    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("fk", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let num_stripes = 12usize;
    let rows_per_stripe = 1_000usize;
    for s in 0..num_stripes {
        // Deliberately overlap the boundary value `s * 1000` between stripe s-1 and stripe s.
        let mut ks = Vec::with_capacity(rows_per_stripe);
        let mut fks = Vec::with_capacity(rows_per_stripe);
        let mut tags = StringViewBuilder::with_capacity(rows_per_stripe);
        for r in 0..rows_per_stripe {
            let k = if r == 0 && s > 0 {
                (s * rows_per_stripe - 1) as i64
            } else {
                (s * rows_per_stripe + r) as i64
            };
            ks.push(k);
            fks.push((r % 25) as i64);
            tags.try_append_str(&format!("unique-payload-{s:02}-{r:04}"))
                .unwrap();
        }
        let b = RowVector::new_with_rows(
            fact_schema.clone(),
            vec![
                Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: ks.into(),
                    nulls: None,
                })),
                Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: fks.into(),
                    nulls: None,
                })),
                Arc::new(Vector::Flat(tags.finish())),
            ],
            rows_per_stripe,
        )
        .unwrap();
        GooseDb::append_batches(&fact_path, "fact", &fact_schema, &[b]).unwrap();
    }

    let fact_src = inspect(&fact_path)
        .open_table("fact", Some("fact"))
        .unwrap();
    // Multi-stripe FK in 0..25 reports Exact(25) or Capped(25,25); near-unique string returns None.
    assert!(
        matches!(
            fact_src.distinct_estimate("fk"),
            Some(
                Estimate::Exact { value: 25, .. }
                    | Estimate::Capped {
                        point: 25,
                        limit: 25,
                        ..
                    }
            )
        ),
        "expected Exact(25) or Capped(25,25) for full-span multi-stripe fk, got {:?}",
        fact_src.distinct_estimate("fk")
    );
    assert!(
        fact_src.distinct_estimate("tag").is_none(),
        "expected None for near-unique multi-stripe string tag, got {:?}",
        fact_src.distinct_estimate("tag")
    );
    assert!(
        fact_src.sorted_stripe_bounds(0).is_some(),
        "expected SortedStripeBounds for monotonic key column k"
    );
    assert!(
        fact_src.sorted_stripe_bounds(1).is_none(),
        "expected no SortedStripeBounds for unsorted cyclic fk column"
    );

    let k_col = || {
        Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "k".into(),
            data_type: DataType::Int64,
        })
    };
    let count_rows = |filters: &[Expr]| -> (usize, usize) {
        let src = inspect(&fact_path)
            .open_table("fact", Some("fact"))
            .unwrap();
        let (ms, stats) = src
            .plan_morsels(Some(&[0]), filters, READ_BATCH_ROWS)
            .unwrap();
        let mut rows = 0usize;
        for m in &ms {
            for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
                rows += b.active_rows();
            }
        }
        (rows, stats.pruned_files)
    };

    // Interior point lookup: hits exactly 1 stripe, prunes 11.
    let eq_mid = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(5_500))),
        data_type: DataType::Boolean,
    };
    assert_eq!(count_rows(&[eq_mid]), (1, 11));

    // Boundary-shared key (appears as last row of stripe 2 AND first row of stripe 3):
    // binary search must retain BOTH stripes and return 2 matching rows.
    let eq_boundary = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(2_999))),
        data_type: DataType::Boolean,
    };
    assert_eq!(count_rows(&[eq_boundary]), (2, 10));

    // Out-of-range point lookup & contradictory predicates prune all 12 stripes in O(log S).
    let eq_oob = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(999_999))),
        data_type: DataType::Boolean,
    };
    assert_eq!(count_rows(&[eq_oob]), (0, 12));

    let gt_500 = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(500))),
        data_type: DataType::Boolean,
    };
    let lt_400 = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(400))),
        data_type: DataType::Boolean,
    };
    assert_eq!(count_rows(&[gt_500, lt_400]), (0, 12));

    // Range lookup spanning 2 stripes.
    let ge_4500 = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::GtEq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(4_500))),
        data_type: DataType::Boolean,
    };
    let lt_5500 = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(5_500))),
        data_type: DataType::Boolean,
    };
    assert_eq!(count_rows(&[ge_4500, lt_5500]), (1_000, 10));
}

#[tokio::test]
async fn inspect_with_store_reads_s3_and_tracks_metrics() {
    use std::collections::HashMap;

    use goose_vector::FlatVector;

    use crate::ObjectStore;
    use crate::OpenDalObjectStore;

    let dir = tempfile::tempdir().unwrap();
    let local_path = dir.path().join("events.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let batch = RowVector::new(
        schema.clone(),
        vec![
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_slice(&(0..512_i64).collect::<Vec<_>>()),
                nulls: None,
            })),
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_slice(
                    &(0..512_i64).map(|i| i * 3).collect::<Vec<_>>(),
                ),
                nulls: None,
            })),
        ],
    )
    .unwrap();
    GooseDb::append_batches(&local_path, "events", &schema, &[batch]).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let config = s1::Config {
        bucket: "fixture-bucket".into(),
        root: dir.path().to_path_buf(),
        min_part_size: s1::DEFAULT_MIN_PART_SIZE,
        faults: Default::default(),
    };
    let server = tokio::spawn(s1::serve(config, listener, Arc::new(s1::Stats::new())));
    let uri = "s3://fixture-bucket/events.goose".to_owned();
    let uri_clone = uri.clone();
    tokio::task::spawn_blocking(move || {
        let creds = StorageCredentials::from_properties(
            "s3://fixture-bucket",
            HashMap::from([
                ("s3.endpoint".into(), endpoint),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.access-key-id".into(), "fixture".into()),
                ("s3.secret-access-key".into(), "fixture".into()),
            ]),
        )
        .unwrap();
        let store: Arc<dyn ObjectStore> =
            Arc::new(OpenDalObjectStore::from_uri(&uri_clone, creds).unwrap());
        let db = GooseDb::inspect_with_store(&uri_clone, Arc::clone(&store)).unwrap();
        assert_eq!(
            db.storage_stats().file_bytes,
            std::fs::metadata(&local_path).unwrap().len()
        );
        let open_snap = store.metrics().unwrap().snapshot();
        assert!(
            open_snap.get_requests >= 1,
            "open must perform at least one GET"
        );
        assert!(open_snap.bytes_transferred > 0);

        store.metrics().unwrap().reset();
        let src = db.open_table("events", Some("events")).unwrap();
        let (morsels, _) = src.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
        let mut rows = 0usize;
        for m in &morsels {
            src.read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
                rows += b.active_rows();
                Ok(true)
            })
            .unwrap();
        }
        assert_eq!(rows, 512);
        let scan_snap = store.metrics().unwrap().snapshot();
        assert!(
            scan_snap.get_requests >= 1,
            "scan must perform at least one GET"
        );
        assert!(scan_snap.bytes_transferred > 0);
    })
    .await
    .unwrap();
    server.abort();
}

struct CountingDelayStore {
    bytes: Bytes,
    delay: std::time::Duration,
    get_requests: std::sync::atomic::AtomicUsize,
    bytes_transferred: std::sync::atomic::AtomicU64,
    in_flight: std::sync::atomic::AtomicUsize,
    peak_inflight: std::sync::atomic::AtomicUsize,
}

impl CountingDelayStore {
    fn from_path(path: &Path, delay: std::time::Duration) -> Arc<Self> {
        Arc::new(Self {
            bytes: Bytes::from(std::fs::read(path).unwrap()),
            delay,
            get_requests: std::sync::atomic::AtomicUsize::new(0),
            bytes_transferred: std::sync::atomic::AtomicU64::new(0),
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            peak_inflight: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn reset(&self) {
        self.get_requests.store(0, Ordering::SeqCst);
        self.bytes_transferred.store(0, Ordering::SeqCst);
        self.peak_inflight.store(0, Ordering::SeqCst);
    }

    fn gets(&self) -> usize {
        self.get_requests.load(Ordering::SeqCst)
    }

    fn bytes_read(&self) -> u64 {
        self.bytes_transferred.load(Ordering::SeqCst)
    }

    fn peak_concurrency(&self) -> usize {
        self.peak_inflight.load(Ordering::SeqCst)
    }
}

impl ObjectStore for CountingDelayStore {
    fn file_len<'a>(
        &'a self,
        _key: &'a str,
    ) -> crate::object_store::BoxFuture<'a, exn::Result<u64, IoError>> {
        let len = self.bytes.len() as u64;
        Box::pin(async move { Ok(len) })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        start: u64,
        len: usize,
    ) -> crate::object_store::BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            let mut prev = self.peak_inflight.load(Ordering::SeqCst);
            while cur > prev {
                match self.peak_inflight.compare_exchange_weak(
                    prev,
                    cur,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => break,
                    Err(actual) => prev = actual,
                }
            }
            struct InFlightGuard<'a>(&'a std::sync::atomic::AtomicUsize);
            impl Drop for InFlightGuard<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::SeqCst);
                }
            }
            let _guard = InFlightGuard(&self.in_flight);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            self.get_requests.fetch_add(1, Ordering::SeqCst);
            self.bytes_transferred
                .fetch_add(len as u64, Ordering::SeqCst);
            let s = start as usize;
            Ok(self.bytes.slice(s..s + len))
        })
    }
}

fn build_multi_stripe_remote_fixture(
    path: &Path,
    stripes: usize,
    rows_per_stripe: usize,
    page_rows: usize,
) -> (Arc<Schema>, Vec<RowVector>) {
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    let schema = Arc::new(Schema::new(vec![
        Field::new("c_id", DataType::Int64, false),
        Field::new("c_part", DataType::Int32, false),
        Field::new("c_tag", DataType::Utf8, false),
        Field::new("c_shipdate", DataType::Date32, false),
        Field::new("c_amount", DataType::Int64, false),
        Field::new("c_comment", DataType::Utf8, false),
    ]));
    let opts = GooseWriteOptions {
        stripe_rows: Some(rows_per_stripe),
        page_rows: Some(page_rows),
        ..GooseWriteOptions::default()
    };
    let mut batches = Vec::with_capacity(stripes);
    for s in 0..stripes {
        let mut ids = Vec::with_capacity(rows_per_stripe);
        let mut parts = Vec::with_capacity(rows_per_stripe);
        let mut tags = StringViewBuilder::with_capacity(rows_per_stripe);
        let mut dates = Vec::with_capacity(rows_per_stripe);
        let mut amounts = Vec::with_capacity(rows_per_stripe);
        let mut comments = StringViewBuilder::with_capacity(rows_per_stripe);
        for r in 0..rows_per_stripe {
            let global = s * rows_per_stripe + r;
            // Interleave `c_id` across stripes (`r * stripes + s`) so every stripe's min/max
            // spans nearly the full key range (unordered high-NDV lookup test).
            ids.push((r * stripes + s) as i64);
            parts.push(((global * 7) % 1000) as i32);
            tags.try_append_str(match global % 4 {
                0 => "RAIL",
                1 => "AIR",
                2 => "SHIP",
                _ => "TRUCK",
            })
            .unwrap();
            // Unsorted shipdate across [8000, 10000) in every stripe (multi-page column in middle).
            dates.push(8000 + ((global * 31 + s * 17) % 2000) as i32);
            amounts.push((global as i64) * 10 + 5);
            comments
                .try_append_str(&format!(
                    "regularly carefully ironic packages wake along stripe {s:02} row {r:05}"
                ))
                .unwrap();
        }
        let batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&ids),
                    nulls: None,
                })),
                Arc::new(Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&parts),
                    nulls: None,
                })),
                Arc::new(Vector::Flat(tags.finish())),
                Arc::new(Vector::Flat(FlatVector::Date32 {
                    values: AlignedBuffer::from_slice(&dates),
                    nulls: None,
                })),
                Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&amounts),
                    nulls: None,
                })),
                Arc::new(Vector::Flat(comments.finish())),
            ],
        )
        .unwrap();
        batches.push(batch);
    }
    let _lock = lock_sink_target(path).unwrap();
    write_table_local_locked(
        path,
        "orders",
        &schema,
        SinkWriteMode::Append,
        Some(&opts),
        |file, target| {
            let mut writer = StripeWriter::new(&schema, target.prepare_options(&schema)?);
            for b in &batches {
                target.push_batch(file, &mut writer, b)?;
            }
            target.flush_writer(file, &mut writer)
        },
    )
    .unwrap();
    (schema, batches)
}

fn collect_rows_and_id_sum(
    src: &GooseTableSource,
    projection: Option<&[usize]>,
    filters: &[goose_ir::Expr],
    drivers: usize,
) -> (usize, i64) {
    let (morsels, _) = src
        .plan_morsels_for_drivers(projection, filters, &[], READ_BATCH_ROWS, drivers)
        .unwrap();
    src.arm_morsels(&morsels);
    let mut rows = 0usize;
    let mut sum = 0i64;
    for m in &morsels {
        src.read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
            let dense = b.compact();
            rows += dense.num_rows;
            for r in 0..dense.num_rows {
                if let ScalarValue::Int64(v) = dense.column(0).get_scalar(r) {
                    sum = sum.wrapping_add(v);
                }
            }
            Ok(true)
        })
        .unwrap();
    }
    (rows, sum)
}

#[test]
fn remote_prefetch_coalesces_selective_scan_to_one_get_per_stripe() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_coalesce.goose");
    let stripes = 8usize;
    let rows_per_stripe = 4_096usize;
    let page_rows = 1_024usize;
    build_multi_stripe_remote_fixture(&path, stripes, rows_per_stripe, page_rows);

    let local_db = inspect(&path);
    let local_src = local_db.open_table("orders", Some("orders")).unwrap();
    let store = CountingDelayStore::from_path(&path, std::time::Duration::ZERO);
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db =
        GooseDb::inspect_with_store("s3://test/remote_coalesce.goose", obj_store).unwrap();
    let remote_src = remote_db.open_table("orders", Some("orders")).unwrap();

    // 1. Full scan: 1 coalesced GET per stripe.
    store.reset();
    let local_full = collect_rows_and_id_sum(&local_src, None, &[], 1);
    let remote_full = collect_rows_and_id_sum(&remote_src, None, &[], 1);
    let full_gets = store.gets();
    assert_eq!(remote_full, local_full);
    assert_eq!(remote_full.0, stripes * rows_per_stripe);
    assert_eq!(
        full_gets, stripes,
        "full scan should coalesce all columns into 1 GET per stripe"
    );

    // 2. Selective scans (~10% and ~1% on unsorted middle column `c_shipdate`) projecting all
    //    columns must also issue <= full_gets (1 GET/stripe, never 4 GETs/stripe).
    for threshold in [8200_i32, 8020_i32] {
        let filter = Expr::BinaryExpr {
            left: Box::new(Expr::Column {
                id: Default::default(),
                qualifier: None,
                name: "c_shipdate".into(),
                data_type: DataType::Date32,
            }),
            op: BinaryOp::Lt,
            right: Box::new(Expr::Literal(ScalarValue::Date32(threshold))),
            data_type: DataType::Boolean,
        };
        let local_sel = collect_rows_and_id_sum(&local_src, None, std::slice::from_ref(&filter), 1);
        store.reset();
        let remote_sel = collect_rows_and_id_sum(&remote_src, None, &[filter], 1);
        let sel_gets = store.gets();
        assert_eq!(remote_sel, local_sel);
        assert!(remote_sel.0 > 0);
        assert!(
            sel_gets <= full_gets,
            "selective scan (threshold={threshold}) issued {sel_gets} GETs, exceeding full scan {full_gets}"
        );
    }
}

#[test]
fn remote_prefetch_overlaps_cross_stripe_io_with_configurable_concurrency() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_conc.goose");
    let stripes = 12usize;
    build_multi_stripe_remote_fixture(&path, stripes, 2_048, 1_024);

    let store = CountingDelayStore::from_path(&path, std::time::Duration::from_millis(25));
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db = GooseDb::inspect_with_store("s3://test/remote_conc.goose", obj_store).unwrap();

    // High concurrency: even with 1 consumer thread, async lookahead overlaps multiple stripes.
    let src_async = remote_db
        .open_table("orders", Some("orders"))
        .unwrap()
        .with_scan_options(ObjectStoreScanOptions {
            io_concurrency: 8,
            prefetch_morsels: 12,
            ..ObjectStoreScanOptions::default()
        });
    store.reset();
    let (rows_async, sum_async) = collect_rows_and_id_sum(&src_async, None, &[], 1);
    let peak_async = store.peak_concurrency();
    assert_eq!(rows_async, stripes * 2_048);
    assert!(
        peak_async >= 3,
        "expected cross-stripe async prefetch concurrency >= 3, got {peak_async}"
    );
    assert!(
        peak_async <= 8,
        "peak concurrency {peak_async} exceeded configured io_concurrency=8"
    );

    // Tighter cap: `io_concurrency = 2` is respected strictly.
    let src_capped = remote_db
        .open_table("orders", Some("orders"))
        .unwrap()
        .with_scan_options(ObjectStoreScanOptions {
            io_concurrency: 2,
            prefetch_morsels: 12,
            ..ObjectStoreScanOptions::default()
        });
    store.reset();
    let (rows_cap, sum_cap) = collect_rows_and_id_sum(&src_capped, None, &[], 1);
    let peak_cap = store.peak_concurrency();
    assert_eq!((rows_cap, sum_cap), (rows_async, sum_async));
    assert!(
        peak_cap <= 2,
        "peak concurrency {peak_cap} exceeded configured io_concurrency=2"
    );

    // NaiveSerial mode disables cross-stripe prefetch (`peak_inflight == 1`).
    let src_serial = remote_db
        .open_table("orders", Some("orders"))
        .unwrap()
        .with_scan_options(ObjectStoreScanOptions {
            mode: ObjectStoreScanMode::NaiveSerial,
            ..ObjectStoreScanOptions::default()
        });
    store.reset();
    let (rows_serial, sum_serial) = collect_rows_and_id_sum(&src_serial, None, &[], 1);
    assert_eq!((rows_serial, sum_serial), (rows_async, sum_async));
    assert_eq!(store.peak_concurrency(), 1);
}

#[test]
fn remote_prefetch_withholds_payload_on_ultra_selective_unordered_eq() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_point.goose");
    let stripes = 10usize;
    let rows_per_stripe = 4_096usize;
    build_multi_stripe_remote_fixture(&path, stripes, rows_per_stripe, 1_024);

    let store = CountingDelayStore::from_path(&path, std::time::Duration::ZERO);
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db = GooseDb::inspect_with_store("s3://test/remote_point.goose", obj_store).unwrap();
    let remote_src = remote_db.open_table("orders", Some("orders")).unwrap();

    store.reset();
    let _ = collect_rows_and_id_sum(&remote_src, None, &[], 1);
    let full_bytes = store.bytes_read();

    // `c_id` is interleaved across all 10 stripes so every stripe's min/max contains `target_id`,
    // yet expected surviving rows per stripe is 1 / 4096 < 1.0 -> prefetch predicate column only.
    let target_id = (2_048 * stripes + 3) as i64;
    let eq_filter = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "c_id".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(target_id))),
        data_type: DataType::Boolean,
    };
    store.reset();
    let (rows, sum) = collect_rows_and_id_sum(&remote_src, None, &[eq_filter], 1);
    let eq_bytes = store.bytes_read();
    assert_eq!(rows, 1);
    assert_eq!(sum, target_id);
    assert!(
        eq_bytes * 2 < full_bytes,
        "ultra-selective point lookup read {eq_bytes}B vs full scan {full_bytes}B; payload columns should not be speculatively prefetched on non-matching stripes"
    );
}

#[test]
fn remote_prefetch_split_sub_stripe_morsels_and_early_limit_release_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_split.goose");
    let stripes = 2usize;
    let rows_per_stripe = 8_192usize;
    build_multi_stripe_remote_fixture(&path, stripes, rows_per_stripe, 1_024);

    let local_db = inspect(&path);
    let local_src = local_db.open_table("orders", Some("orders")).unwrap();
    let expected = collect_rows_and_id_sum(&local_src, None, &[], 1);

    let store = CountingDelayStore::from_path(&path, std::time::Duration::ZERO);
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db = GooseDb::inspect_with_store("s3://test/remote_split.goose", obj_store).unwrap();
    // Tight `prefetch_morsels = 1` catches any missing slot release across sibling morsels.
    let remote_src = remote_db
        .open_table("orders", Some("orders"))
        .unwrap()
        .with_scan_options(ObjectStoreScanOptions {
            io_concurrency: 2,
            prefetch_morsels: 1,
            ..ObjectStoreScanOptions::default()
        });

    // 1. Sub-stripe split (`drivers = 8` on 2 stripes -> 4 morsels) shares 1 GET per stripe.
    store.reset();
    let (morsels, _) = remote_src
        .plan_morsels_for_drivers(None, &[], &[], READ_BATCH_ROWS, 8)
        .unwrap();
    assert!(
        morsels.len() > stripes,
        "expected sub-stripe splitting to produce > {stripes} morsels, got {}",
        morsels.len()
    );
    remote_src.arm_morsels(&morsels);
    let mut rows = 0usize;
    let mut sum = 0i64;
    for m in &morsels {
        remote_src
            .read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
                let dense = b.compact();
                rows += dense.num_rows;
                for r in 0..dense.num_rows {
                    if let ScalarValue::Int64(v) = dense.column(0).get_scalar(r) {
                        sum = sum.wrapping_add(v);
                    }
                }
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!((rows, sum), expected);
    assert_eq!(
        store.gets(),
        stripes,
        "split sub-stripe morsels should share 1 coalesced GET per stripe"
    );

    // 2. Early LIMIT stop + unread morsel drop must release tickets without hanging.
    let (limit_morsels, _) = remote_src
        .plan_morsels_for_drivers(None, &[], &[], READ_BATCH_ROWS, 8)
        .unwrap();
    remote_src.arm_morsels(&limit_morsels);
    let mut seen_batches = 0usize;
    remote_src
        .read_morsel_streaming(&limit_morsels[0], 128, usize::MAX, &mut |_| {
            seen_batches += 1;
            Ok(false)
        })
        .unwrap();
    assert_eq!(seen_batches, 1);
    drop(limit_morsels);
}

#[test]
fn remote_prefetch_decimal38_extreme_span_does_not_overflow() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_dec38.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", DataType::Decimal(38, 0), false),
        Field::new("v", DataType::Int64, false),
    ]));
    // Span exceeds `i128::MAX` (~1.7e38): `max - min` = 2e38 - 2.
    let extreme_max: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
    let extreme_min: i128 = -extreme_max;
    let mut ds = Vec::with_capacity(2_048);
    let mut vs = Vec::with_capacity(2_048);
    for i in 0..2_048_i64 {
        ds.push(match i % 4 {
            0 => extreme_min,
            1 => extreme_max,
            2 => 0,
            _ => i128::from(i),
        });
        vs.push(i);
    }
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&ds),
                precision: 38,
                scale: 0,
                nulls: None,
            })),
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&vs),
                nulls: None,
            })),
        ],
    )
    .unwrap();
    GooseDb::append_batches(&path, "dec38", &schema, &[batch]).unwrap();

    let store = CountingDelayStore::from_path(&path, std::time::Duration::ZERO);
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db = GooseDb::inspect_with_store("s3://test/remote_dec38.goose", obj_store).unwrap();
    let remote_src = remote_db.open_table("dec38", Some("dec38")).unwrap();
    let filter = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "d".into(),
            data_type: DataType::Decimal(38, 0),
        }),
        op: BinaryOp::GtEq,
        right: Box::new(Expr::Literal(ScalarValue::Decimal128(0, 38, 0))),
        data_type: DataType::Boolean,
    };
    let (morsels, _) = remote_src
        .plan_morsels(None, &[filter], READ_BATCH_ROWS)
        .unwrap();
    remote_src.arm_morsels(&morsels);
    let mut rows = 0usize;
    for m in &morsels {
        remote_src
            .read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
                rows += b.active_rows();
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!(rows, 1_536);
}

/// Serves one object from memory and counts length requests (HEAD) and GETs separately.
/// A suffix read counts as one GET, as it does on stores that serve `Range: bytes=-N`.
struct RootOpenStore {
    bytes: Bytes,
    suffix_reads: bool,
    heads: std::sync::atomic::AtomicUsize,
    gets: std::sync::atomic::AtomicUsize,
}

impl RootOpenStore {
    fn requests(&self) -> (usize, usize) {
        (
            self.heads.load(Ordering::SeqCst),
            self.gets.load(Ordering::SeqCst),
        )
    }
}

impl ObjectStore for RootOpenStore {
    fn file_len<'a>(
        &'a self,
        _key: &'a str,
    ) -> crate::object_store::BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move {
            self.heads.fetch_add(1, Ordering::SeqCst);
            Ok(self.bytes.len() as u64)
        })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        start: u64,
        len: usize,
    ) -> crate::object_store::BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            self.gets.fetch_add(1, Ordering::SeqCst);
            let start = start as usize;
            Ok(self.bytes.slice(start..start + len))
        })
    }

    fn try_read_suffix<'a>(
        &'a self,
        _key: &'a str,
        max_bytes: usize,
    ) -> crate::object_store::BoxFuture<'a, exn::Result<Option<(u64, Bytes)>, IoError>> {
        Box::pin(async move {
            if !self.suffix_reads {
                return Ok(None);
            }
            self.gets.fetch_add(1, Ordering::SeqCst);
            let start = self.bytes.len().saturating_sub(max_bytes);
            Ok(Some((self.bytes.len() as u64, self.bytes.slice(start..))))
        })
    }
}

fn hex_label(row: u64) -> String {
    // SplitMix64 keeps the strings deterministic and poorly compressible.
    let mut state = row.wrapping_add(0x9e37_79b9_7f4a_7c15);
    (0..4)
        .map(|_| {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            format!("{:016x}", z ^ (z >> 31))
        })
        .collect()
}

/// Writes table `t(id, label)` and returns its rows in write order.
fn write_hex_table(path: &Path, rows: usize, stripe_rows: Option<usize>) -> Vec<Vec<ScalarValue>> {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]);
    let ids: Vec<_> = (0..rows as i64).map(ScalarValue::Int64).collect();
    let labels: Vec<_> = (0..rows as u64)
        .map(|row| ScalarValue::Utf8(hex_label(row)))
        .collect();
    let data = batch(&schema, &[ids.clone(), labels.clone()]);
    let opts = GooseWriteOptions {
        stripe_rows,
        ..GooseWriteOptions::default()
    };
    let _lock = lock_sink_target(path).unwrap();
    write_table_local_locked(
        path,
        "t",
        &schema,
        SinkWriteMode::Append,
        Some(&opts),
        |file, target| {
            let mut writer = StripeWriter::new(&schema, target.prepare_options(&schema)?);
            target.push_batch(file, &mut writer, &data)?;
            target.flush_writer(file, &mut writer)
        },
    )
    .unwrap();
    ids.into_iter()
        .zip(labels)
        .map(|(id, label)| vec![id, label])
        .collect()
}

fn scanned_rows(source: &GooseTableSource) -> Vec<Vec<ScalarValue>> {
    scan(source)
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|row| dense.get_row(row))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Opens `path` through a counting store and returns the (HEAD, GET) requests of the open.
fn remote_open_requests(
    path: &Path,
    suffix_reads: bool,
    expected: &[Vec<ScalarValue>],
) -> (usize, usize) {
    let store = Arc::new(RootOpenStore {
        bytes: Bytes::from(std::fs::read(path).unwrap()),
        suffix_reads,
        heads: Default::default(),
        gets: Default::default(),
    });
    let db = GooseDb::inspect_with_store("s3://bucket/root_open.goose", store.clone()).unwrap();
    let requests = store.requests();
    let source = db.open_table("t", None).unwrap();
    assert_eq!(scanned_rows(&source), expected);
    requests
}

#[test]
fn remote_open_reads_root_with_one_suffix_get() {
    let dir = tempfile::tempdir().unwrap();
    let footer_root = |path: &Path| {
        let bytes = std::fs::read(path).unwrap();
        match root_from_tail(&bytes, bytes.len() as u64) {
            RootDecode::Valid(root) => root,
            other => panic!("unexpected footer {other:?}"),
        }
    };

    // A file shorter than the tail: the suffix holds the whole object.
    let small = dir.path().join("small.goose");
    let small_rows = write_hex_table(&small, 16, None);
    assert!(std::fs::metadata(&small).unwrap().len() < REMOTE_TAIL_BYTES);
    // A file longer than the tail whose footer and catalog fit inside it.
    let large = dir.path().join("large.goose");
    let large_rows = write_hex_table(&large, 24_576, Some(512));
    assert_eq!(footer_root(&large).generation, 1);
    assert_eq!(inspect(&large).chain.depth, 0);
    assert!(std::fs::metadata(&large).unwrap().len() > REMOTE_TAIL_BYTES);
    assert!(footer_root(&large).compressed_len + (ROOT_BYTES as u64) < REMOTE_TAIL_BYTES);
    // The first table of a previously published empty file also opens from one tail.
    let wide = dir.path().join("wide_catalog.goose");
    GooseDb::open_or_create_local(&wide).unwrap();
    let wide_rows = write_hex_table(&wide, 2_000, Some(2));
    assert_eq!(footer_root(&wide).generation, 2);
    assert_eq!(inspect(&wide).chain.depth, 0);
    assert!(footer_root(&wide).compressed_len > 64 << 10);
    assert_eq!(remote_open_requests(&wide, true, &wide_rows), (0, 1));
    // Once the catalog exceeds the tail it needs one extra range GET.
    let mut catalog = inspect(&wide).catalog.materialize_owned().unwrap();
    catalog
        .metadata
        .insert("padding".into(), (0..10_000).map(hex_label).collect());
    publish_next_generation(&wide, &encode_snapshot_fb(&catalog).unwrap());
    assert!(footer_root(&wide).compressed_len > REMOTE_TAIL_BYTES);

    for (path, rows, catalog_gets) in [
        (&small, &small_rows, 0),
        (&large, &large_rows, 0),
        (&wide, &wide_rows, 1),
    ] {
        assert_eq!(
            local_rows_of(path),
            *rows,
            "local parity for {}",
            path.display()
        );
        assert_eq!(
            remote_open_requests(path, true, rows),
            (0, 1 + catalog_gets),
            "suffix open of {}",
            path.display()
        );
        assert_eq!(
            remote_open_requests(path, false, rows),
            (1, 1 + catalog_gets),
            "HEAD + range open of {}",
            path.display()
        );
    }
}

fn local_rows_of(path: &Path) -> Vec<Vec<ScalarValue>> {
    scanned_rows(&inspect(path).open_table("t", None).unwrap())
}

/// Scans `filters` and returns the selected values of output column `col` and the plan stats.
fn scan_values(
    src: &GooseTableSource,
    filters: &[Expr],
    col: usize,
) -> (Vec<ScalarValue>, ScanPlanStats) {
    let (morsels, stats) = src.plan_morsels(None, filters, 4096).unwrap();
    let mut out = Vec::new();
    for b in morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 4096).unwrap())
    {
        for r in 0..b.num_rows {
            if b.selection.as_ref().is_none_or(|s| s.is_selected(r)) {
                out.push(b.column(col).get_scalar(r));
            }
        }
    }
    (out, stats)
}

/// Rewrites the latest catalog with every column chunk passed through `edit`.
fn rewrite_chunk_metas(path: &Path, edit: impl Fn(&mut ColumnChunkMeta)) {
    let db = inspect(path);
    let mut owned = db.catalog.materialize_owned().unwrap();
    for table in owned.tables.values_mut() {
        for stripe in &mut table.stripes {
            for col in &mut stripe.columns {
                edit(col);
            }
        }
    }
    let fb_bytes = encode_snapshot_fb(&owned).unwrap();
    let mut out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    out.seek(SeekFrom::End(0)).unwrap();
    let mut admitted = crate::local_io::AdmittedFile::new(out).unwrap();
    publish_local(&mut admitted, db.root.generation + 1, &fb_bytes).unwrap();
}

fn utf8_lit(s: &str) -> Expr {
    Expr::Literal(ScalarValue::Utf8(s.into()))
}

/// 8 pages of 4,096 rows. `cat` cycles through 16 dictionary values in every page, except that
/// rows `i % 64 == 5` of page 2 hold `c07x`, and rows `i % 97 == 3` are NULL.
fn page_dict_batch() -> (Schema, RowVector, Vec<Option<String>>) {
    let schema = Schema::new(vec![
        Field::new("cat", DataType::Utf8, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let n = 8 * 4_096;
    let cats: Vec<Option<String>> = (0..n)
        .map(|i| {
            if i % 97 == 3 {
                None
            } else if i / 4_096 == 2 && i % 64 == 5 {
                Some("c07x".to_string())
            } else {
                Some(format!("c{:02}", i % 16))
            }
        })
        .collect();
    let cat_values = cats
        .iter()
        .map(|c| match c {
            Some(s) => ScalarValue::Utf8(s.clone()),
            None => ScalarValue::Null(DataType::Utf8),
        })
        .collect();
    let vs = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let data = batch(&schema, &[cat_values, vs]);
    (schema, data, cats)
}

/// One stripe holding `page_dict_batch`.
fn page_dict_table(path: &Path) -> (Schema, Vec<Option<String>>) {
    let (schema, data, cats) = page_dict_batch();
    GooseDb::append_batches(path, "t", &schema, std::slice::from_ref(&data)).unwrap();
    (schema, cats)
}

/// Scans table `t` of `db` with `filters` through `read_morsel`, or through the morsel cursor
/// when `cursor`, and returns the number of selected rows and the scan's metrics.
fn dict_scan(
    db: &GooseDb,
    projection: Option<&[usize]>,
    filters: &[Expr],
    cursor: bool,
) -> (usize, GooseScanMetrics) {
    let src = db.open_table("t", None).unwrap();
    let (morsels, _) = src.plan_morsels(projection, filters, 4096).unwrap();
    let mut rows = 0;
    for m in &morsels {
        if !cursor {
            let batches = src.read_morsel(m, 4096).unwrap();
            rows += batches.iter().map(RowVector::active_rows).sum::<usize>();
            continue;
        }
        let mut cur = src
            .open_morsel_cursor(m, 4096, usize::MAX)
            .unwrap()
            .unwrap();
        loop {
            match cur.poll_next_batch().unwrap() {
                goose_vector::MorselPoll::Batch(b) => rows += b.active_rows(),
                goose_vector::MorselPoll::PendingIo { .. } => panic!("local cursor must not pend"),
                goose_vector::MorselPoll::Done => break,
            }
        }
    }
    (rows, src.scan_metrics())
}

#[test]
fn page_dict_bitmap_reads_only_pages_holding_selected_codes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("page_dict.goose");
    let (_, cats) = page_dict_table(&path);
    let needle_rows: Vec<ScalarValue> = (0..cats.len())
        .filter(|&i| cats[i].as_deref() == Some("c07x"))
        .map(|i| ScalarValue::Int64(i as i64))
        .collect();
    assert!(!needle_rows.is_empty());

    let db = inspect(&path);
    let col = db
        .catalog
        .table("t")
        .unwrap()
        .stripe(0)
        .unwrap()
        .column(0)
        .unwrap();
    let paged = col.paged_meta().unwrap();
    assert!(paged.dict.is_some());
    assert_eq!(paged.page_count, 8);
    // 17 dictionary codes x one byte per code for 8 pages.
    assert_eq!(
        col.page_dict_mask_span().map(|s| s.compressed_len),
        Some(17)
    );
    assert!(col.bloom_span().is_none());

    // Every page's zone map spans `c07x`, so only the bitmap can skip pages 0, 1 and 3..=7.
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    let src = db.open_table("t", None).unwrap();
    let (rows, _) = scan_values(&src, std::slice::from_ref(&eq), 1);
    assert_eq!(rows, needle_rows);
    let metrics = src.scan_metrics();
    assert_eq!((metrics.total_pages, metrics.pruned_pages), (8, 7));

    let in_list = Expr::InList {
        expr: Box::new(goose_ir::col("cat")),
        list: vec![utf8_lit("c07x"), utf8_lit("c99")],
        negated: false,
    };
    let src = db.open_table("t", None).unwrap();
    let (rows, _) = scan_values(&src, std::slice::from_ref(&in_list), 1);
    assert_eq!(rows, needle_rows);
    assert_eq!(src.scan_metrics().pruned_pages, 7);

    // A value present in every page skips nothing.
    let src = db.open_table("t", None).unwrap();
    let (rows, _) = scan_values(&src, &[goose_ir::col("cat").eq(utf8_lit("c03"))], 0);
    let expected = cats.iter().filter(|c| c.as_deref() == Some("c03")).count();
    assert_eq!(rows.len(), expected);
    assert_eq!(src.scan_metrics().pruned_pages, 0);
}

#[test]
fn null_selecting_predicates_never_skip_dictionary_pages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("page_dict_nulls.goose");
    let (_, cats) = page_dict_table(&path);
    let db = inspect(&path);
    let null_rows = cats.iter().filter(|c| c.is_none()).count();
    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();

    // `IS NULL` reads every page that holds a NULL and returns every NULL row.
    let src = db.open_table("t", None).unwrap();
    let is_null = goose_ir::is_null(goose_ir::col("cat"));
    let (rows, _) = scan_values(&src, std::slice::from_ref(&is_null), 0);
    assert_eq!(rows.len(), null_rows);
    assert!(rows.iter().all(ScalarValue::is_null));
    assert_eq!(src.scan_metrics().pruned_pages, 0);

    // Predicates that can select NULL are evaluated above the scan, which must return every row
    // they could select.
    let not_distinct = goose_ir::binary(
        goose_ir::col("cat"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        utf8_lit("c07x"),
    );
    let not_distinct_null = goose_ir::binary(
        goose_ir::col("cat"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        Expr::Literal(ScalarValue::Null(DataType::Utf8)),
    );
    let or_null = goose_ir::binary(
        goose_ir::col("cat").eq(utf8_lit("c07x")),
        goose_ir::BinaryOp::Or,
        goose_ir::is_null(goose_ir::col("cat")),
    );
    for filter in [not_distinct, not_distinct_null, or_null] {
        let src = db.open_table("t", None).unwrap();
        let (rows, _) = scan_values(&src, std::slice::from_ref(&filter), 0);
        let nulls = rows.iter().filter(|v| v.is_null()).count();
        let needles = rows
            .iter()
            .filter(|v| **v == ScalarValue::Utf8("c07x".into()))
            .count();
        assert_eq!((nulls, needles), (null_rows, needle_rows), "{filter:?}");
        assert_eq!(src.scan_metrics().pruned_pages, 0, "{filter:?}");
    }

    // `= c07x AND IS NOT NULL` rejects NULL and still skips the seven pages without the code.
    let src = db.open_table("t", None).unwrap();
    let filters = [
        goose_ir::col("cat").eq(utf8_lit("c07x")),
        Expr::IsNotNull(Box::new(goose_ir::col("cat"))),
    ];
    let (rows, _) = scan_values(&src, &filters, 0);
    assert_eq!(rows.len(), needle_rows);
    assert_eq!(src.scan_metrics().pruned_pages, 7);
}

/// Four stripes of 4,096 rows; stripe `s` holds `id = 8 * i + s` and `name = user-{id:06}`, so
/// every stripe's zone map spans the same range. Rows `i % 50 == 7` have a NULL name.
fn bloom_table(path: &Path) -> Schema {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    for s in 0..4i64 {
        let ids: Vec<i64> = (0..4_096).map(|i| 8 * i + s).collect();
        let names = ids
            .iter()
            .map(|&id| {
                if (id / 8) % 50 == 7 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("user-{id:06}"))
                }
            })
            .collect();
        let ids = ids.into_iter().map(ScalarValue::Int64).collect();
        let data = batch(&schema, &[ids, names]);
        GooseDb::append_batches(path, "u", &schema, std::slice::from_ref(&data)).unwrap();
    }
    schema
}

#[test]
fn full_size_unique_and_dictionary_stripe_blooms() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("full-stripe.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("cat", DataType::Utf8, false),
    ]);
    let rows = 131_072;
    let data = batch(
        &schema,
        &[
            (0..rows).map(|i| ScalarValue::Int64(i * 2)).collect(),
            (0..rows)
                .map(|i| ScalarValue::Utf8(format!("k{:02}", i % 32)))
                .collect(),
        ],
    );
    GooseDb::append_batches(&path, "t", &schema, &[data]).unwrap();
    let db = inspect(&path);
    let table = db.catalog.table("t").unwrap();
    assert_eq!(table.num_stripes(), 1);
    let stripe = table.stripe(0).unwrap();
    assert!(
        stripe
            .column(0)
            .unwrap()
            .bloom_span()
            .unwrap()
            .compressed_len
            > 32 << 10
    );
    let cat = stripe.column(1).unwrap();
    assert!(cat.paged_meta().unwrap().dict.is_some());
    assert_eq!(cat.bloom_span().unwrap().compressed_len, 8 + 2 * 32);
    let src = db.open_table("t", None).unwrap();
    for (name, present, absent) in [
        ("id", ScalarValue::Int64(2), ScalarValue::Int64(1)),
        (
            "cat",
            ScalarValue::Utf8("k01".into()),
            ScalarValue::Utf8("k00x".into()),
        ),
    ] {
        let eq = |v| goose_ir::col(name).eq(Expr::Literal(v));
        assert_eq!(scan_values(&src, &[eq(absent)], 0).1.pruned_files, 1);
        assert!(!scan_values(&src, &[eq(present)], 0).0.is_empty());
    }
}

#[test]
fn stripe_bloom_filters_skip_stripes_without_probed_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bloom.goose");
    bloom_table(&path);
    let db = inspect(&path);
    let table = db.catalog.table("u").unwrap();
    assert_eq!(table.num_stripes(), 4);
    for s in 0..4 {
        let stripe = table.stripe(s).unwrap();
        for c in 0..2 {
            let col = stripe.column(c).unwrap();
            assert!(col.paged_meta().unwrap().dict.is_none());
            assert!(col.bloom_span().is_some(), "stripe {s} column {c}");
            assert!(col.page_dict_mask_span().is_none());
        }
    }

    let id = |v: i64| Expr::Literal(ScalarValue::Int64(v));
    let cases = [
        (goose_ir::col("id").eq(id(8 * 100 + 2)), vec![802], 3),
        (
            Expr::InList {
                expr: Box::new(goose_ir::col("id")),
                list: vec![id(8 * 100 + 2), id(8 * 7 + 1), id(8 * 9 + 5)],
                negated: false,
            },
            vec![57, 802],
            2,
        ),
        (
            goose_ir::col("name").eq(utf8_lit("user-000803")),
            vec![803],
            3,
        ),
        (
            Expr::InList {
                expr: Box::new(goose_ir::col("name")),
                list: vec![utf8_lit("user-000016"), utf8_lit("user-000017")],
                negated: false,
            },
            vec![16, 17],
            2,
        ),
        // Inside every zone map but absent from all stripes.
        (goose_ir::col("id").eq(id(8 * 10 + 5)), vec![], 4),
    ];
    for (filter, expected, pruned) in cases {
        let src = db.open_table("u", None).unwrap();
        let (mut rows, stats) = scan_values(&src, std::slice::from_ref(&filter), 0);
        rows.sort_by_key(|v| v.as_integer());
        let expected: Vec<ScalarValue> = expected.into_iter().map(ScalarValue::Int64).collect();
        assert_eq!(rows, expected, "{filter:?}");
        assert_eq!(
            (stats.total_files, stats.pruned_files),
            (4, pruned),
            "{filter:?}"
        );
    }

    // NULL-selecting predicates never prune stripes by Bloom filter.
    let null_names = 4 * (0..4_096).filter(|i| i % 50 == 7).count();
    let or_null = goose_ir::binary(
        goose_ir::col("name").eq(utf8_lit("user-000803")),
        goose_ir::BinaryOp::Or,
        goose_ir::is_null(goose_ir::col("name")),
    );
    let not_distinct_null = goose_ir::binary(
        goose_ir::col("name"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        Expr::Literal(ScalarValue::Null(DataType::Utf8)),
    );
    for filter in [
        goose_ir::is_null(goose_ir::col("name")),
        or_null,
        not_distinct_null,
    ] {
        let src = db.open_table("u", None).unwrap();
        let (rows, stats) = scan_values(&src, std::slice::from_ref(&filter), 1);
        assert_eq!(
            rows.iter().filter(|v| v.is_null()).count(),
            null_names,
            "{filter:?}"
        );
        assert_eq!(stats.pruned_files, 0, "{filter:?}");
    }
}

/// Overwrites the bytes of every external Bloom filter in `path` with `corrupt` and, when
/// `reseal`, records the checksum of the new bytes in the catalog.
fn corrupt_bloom_bytes(path: &Path, corrupt: fn(&mut [u8]), reseal: bool) {
    let db = inspect(path);
    let mut image = std::fs::read(path).unwrap();
    let mut crcs = BTreeMap::new();
    let tv = db.catalog.table("u").unwrap();
    for s in 0..tv.num_stripes() {
        let stripe = tv.stripe(s).unwrap();
        for c in 0..stripe.num_columns() {
            let span = stripe.column(c).unwrap().bloom_span().unwrap();
            let bytes = &mut image
                [span.offset as usize..span.offset as usize + span.compressed_len as usize];
            corrupt(bytes);
            crcs.insert(span.offset, crc32fast::hash(bytes));
        }
    }
    std::fs::write(path, image).unwrap();
    if reseal {
        rewrite_chunk_metas(path, |col| {
            if let Some(span) = &mut col.bloom {
                span.crc32 = crcs[&span.offset];
            }
        });
    }
}

#[test]
fn disordered_skip_index_spans_fail_open() {
    use super::catalog_generated::goose::format as fb;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unordered.goose");
    let (schema, data, _) = page_dict_batch();
    for _ in 0..2 {
        GooseDb::append_batches(&path, "t", &schema, std::slice::from_ref(&data)).unwrap();
    }
    let catalog = inspect(&path).catalog.materialize_owned().unwrap();
    for bloom in [true, false] {
        let mut payload = encode_snapshot_fb(&catalog).unwrap();
        let seg = fb::root_as_catalog_segment(&payload).unwrap();
        let batch = seg.tables().unwrap().get(0).stripes().unwrap();
        let spans = if bloom {
            batch.bloom_spans()
        } else {
            batch.page_dict_mask_spans()
        }
        .unwrap();
        assert_eq!(spans.len(), 2);
        let start = spans.bytes().as_ptr() as usize - payload.as_ptr() as usize;
        let len = spans.bytes().len();
        payload[start..start + len].rotate_left(len / 2);
        publish_next_generation(&path, &payload);
        let db = inspect(&path);
        let table = db.catalog.table("t").unwrap();
        for s in 0..2 {
            let stripe = table.stripe(s).unwrap();
            if bloom {
                assert!(stripe.column(1).unwrap().bloom_span().is_none());
            } else {
                assert!(stripe.column(0).unwrap().page_dict_mask_span().is_none());
            }
        }
        let eq = goose_ir::col("v").eq(Expr::Literal(ScalarValue::Int64(42)));
        let src = db.open_table("t", None).unwrap();
        assert_eq!(
            scan_values(&src, &[eq], 1).0,
            vec![ScalarValue::Int64(42); 2]
        );
    }
}

#[test]
fn corrupt_skip_indexes_fail_open_without_dropping_rows() {
    /// Applies `edit` to the chunk's Bloom filter and page-level dictionary bitmap spans.
    fn spans(col: &mut ColumnChunkMeta, edit: impl Fn(&mut BlockSpan)) {
        for span in [&mut col.bloom, &mut col.page_dict_mask]
            .into_iter()
            .flatten()
        {
            edit(span);
        }
    }
    type Edit = fn(&mut ColumnChunkMeta);
    let edits: [(&str, Edit); 7] = [
        ("truncated", |c| {
            spans(c, |s| {
                s.compressed_len -= 1;
                s.uncompressed_len -= 1;
            })
        }),
        ("extended", |c| {
            spans(c, |s| {
                s.compressed_len += 32;
                s.uncompressed_len += 32;
            })
        }),
        ("shifted", |c| spans(c, |s| s.offset += 8)),
        ("bad-checksum", |c| spans(c, |s| s.crc32 ^= 1)),
        ("past-committed-data", |c| spans(c, |s| s.offset = 1 << 40)),
        ("offset-overflow", |c| spans(c, |s| s.offset = u64::MAX - 4)),
        ("removed", |c| {
            c.page_dict_mask = None;
            c.bloom = None;
        }),
    ];
    let check_bloom = |path: &Path, label: &str| {
        let db = inspect(path);
        let src = db.open_table("u", None).unwrap();
        let filter = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(802)));
        let (rows, stats) = scan_values(&src, std::slice::from_ref(&filter), 0);
        assert_eq!(rows, vec![ScalarValue::Int64(802)], "{label}");
        assert_eq!(stats.pruned_files, 0, "{label}");
    };
    for (label, edit) in edits {
        let dir = tempfile::tempdir().unwrap();
        let dict_path = dir.path().join("dict_corrupt.goose");
        let (_, cats) = page_dict_table(&dict_path);
        let bloom_path = dir.path().join("bloom_corrupt.goose");
        bloom_table(&bloom_path);
        rewrite_chunk_metas(&dict_path, edit);
        rewrite_chunk_metas(&bloom_path, edit);

        // Every edit leaves the bitmap absent, so no page is skipped and no row is lost.
        let db = inspect(&dict_path);
        let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
        let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
        for cursor in [false, true] {
            let (rows, metrics) = dict_scan(&db, None, std::slice::from_ref(&eq), cursor);
            assert_eq!(rows, needle_rows, "{label} cursor={cursor}");
            assert_eq!(metrics.pruned_pages, 0, "{label} cursor={cursor}");
        }
        check_bloom(&bloom_path, label);
    }

    // Bitmap bytes that no longer match their checksum read as absent. Trusted, the cleared
    // bitmap would skip every page and drop the matching rows.
    let dir = tempfile::tempdir().unwrap();
    let dict_path = dir.path().join("dict_bytes.goose");
    let (_, cats) = page_dict_table(&dict_path);
    let span = inspect(&dict_path)
        .catalog
        .table("t")
        .unwrap()
        .stripe(0)
        .unwrap()
        .column(0)
        .unwrap()
        .page_dict_mask_span()
        .unwrap();
    let mut image = std::fs::read(&dict_path).unwrap();
    image[span.offset as usize..][..span.compressed_len as usize].fill(0);
    std::fs::write(&dict_path, image).unwrap();
    let db = inspect(&dict_path);
    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    for cursor in [false, true] {
        let (rows, metrics) = dict_scan(&db, None, std::slice::from_ref(&eq), cursor);
        assert_eq!(rows, needle_rows, "cleared-bitmap cursor={cursor}");
        assert_eq!(metrics.pruned_pages, 0, "cleared-bitmap cursor={cursor}");
    }

    // Filter bytes that no longer match their checksum, and resealed bytes in an unknown format,
    // both read as absent filters. Either kind of filter with all bits clear would otherwise
    // reject every literal.
    type Corrupt = fn(&mut [u8]);
    let corruptions: [(&str, Corrupt, bool); 2] = [
        ("cleared-blocks", |b| b[8..].fill(0), false),
        (
            "resealed-unknown-version",
            |b| {
                b[0] = 0xEE;
                b[8..].fill(0);
            },
            true,
        ),
    ];
    for (label, corrupt, reseal) in corruptions {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bloom_bytes.goose");
        bloom_table(&path);
        corrupt_bloom_bytes(&path, corrupt, reseal);
        check_bloom(&path, label);
    }
}

/// Eight stripes of 8,192 rows. Row `i` of stripe `s` holds `v = 8 * i + s` as `id` (Int64),
/// `k32` (Int32), `day` (Date32) and `note = n{v:07}` (Utf8), so every stripe's zone maps span
/// the same range and each value lives in exactly one stripe.
fn external_bloom_table(path: &Path) -> GooseWriteSummary {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k32", DataType::Int32, false),
        Field::new("day", DataType::Date32, false),
        Field::new("note", DataType::Utf8, false),
    ]);
    let mut writer = GooseFileWriter::create(path).unwrap();
    let options = GooseWriteOptions {
        stripe_rows: Some(8_192),
        ..GooseWriteOptions::default()
    };
    let mut table = writer.begin_table("b", &schema, options, &[]).unwrap();
    for s in 0..8i64 {
        let values: Vec<i64> = (0..8_192).map(|i| 8 * i + s).collect();
        let small = |make: fn(i32) -> ScalarValue| {
            values.iter().map(|&v| make(v as i32)).collect::<Vec<_>>()
        };
        let columns = [
            values.iter().copied().map(ScalarValue::Int64).collect(),
            small(ScalarValue::Int32),
            small(ScalarValue::Date32),
            values
                .iter()
                .map(|v| ScalarValue::Utf8(format!("n{v:07}")))
                .collect(),
        ];
        table.write_batch(&batch(&schema, &columns)).unwrap();
    }
    table.finish().unwrap();
    writer.finish().unwrap()
}

#[test]
fn bloom_filters_live_in_the_data_area_after_their_stripe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("external_bloom.goose");
    let summary = external_bloom_table(&path);
    let db = inspect(&path);
    let tv = db.catalog.table("b").unwrap();
    assert_eq!(tv.num_stripes(), 8);
    let mut bloom_bytes = 0u64;
    for s in 0..tv.num_stripes() {
        let stripe = tv
            .stripe(s)
            .unwrap()
            .to_owned_meta(&tv.loc.ir_schema)
            .unwrap();
        // The stripe's filters are contiguous, in column order, right after its column chunks.
        let chunks_end = stripe
            .columns
            .iter()
            .flat_map(|c| {
                let p = &c.paged;
                [Some(p.page_index), p.dict, p.fsst, p.zstd_dict]
                    .into_iter()
                    .flatten()
                    .map(|b| b.offset + u64::from(b.compressed_len))
                    .chain([p.data_offset + p.data_len])
            })
            .max()
            .unwrap();
        let mut next = chunks_end;
        for (c, col) in stripe.columns.iter().enumerate() {
            let span = col.bloom.unwrap_or_else(|| panic!("stripe {s} column {c}"));
            assert_eq!(span.offset, next, "stripe {s} column {c}");
            assert!(col.paged.bloom_filter.is_none());
            next += u64::from(span.compressed_len);
            bloom_bytes += u64::from(span.compressed_len);
            assert_eq!(
                col.storage_bytes(),
                col.paged.storage_bytes() + u64::from(span.compressed_len)
            );
        }
        assert!(next <= db.root.catalog_offset);
    }
    // The catalog carries only the 32-byte spans.
    assert!(bloom_bytes > 250_000, "{bloom_bytes}");
    assert!(
        summary.catalog_uncompressed_bytes * 20 < bloom_bytes,
        "{} catalog bytes vs {bloom_bytes} Bloom bytes",
        summary.catalog_uncompressed_bytes
    );
}

#[test]
fn only_equality_and_in_predicates_read_bloom_filters() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lazy_bloom.goose");
    external_bloom_table(&path);
    let db = inspect(&path);
    let tv = db.catalog.table("b").unwrap();
    let column_bloom_bytes = |c: usize| -> u64 {
        (0..tv.num_stripes())
            .map(|s| {
                let span = tv
                    .stripe(s)
                    .unwrap()
                    .column(c)
                    .unwrap()
                    .bloom_span()
                    .unwrap();
                u64::from(span.compressed_len)
            })
            .sum()
    };

    // `COUNT(*)`, unfiltered and range-only scans plan without reading any filter.
    let lit = |v: ScalarValue| Expr::Literal(v);
    let range = goose_ir::binary(
        goose_ir::col("id"),
        goose_ir::BinaryOp::Lt,
        lit(ScalarValue::Int64(1_000)),
    );
    let not_eq = goose_ir::binary(
        goose_ir::col("k32"),
        goose_ir::BinaryOp::NotEq,
        lit(ScalarValue::Int32(3)),
    );
    for (projection, filters) in [
        (Some(&[][..]), vec![]),
        (None, vec![]),
        (None, vec![range]),
        (None, vec![not_eq]),
    ] {
        let src = db.open_table("b", None).unwrap();
        let (_, stats) = src.plan_morsels(projection, &filters, 4096).unwrap();
        assert_eq!(stats.pruned_files, 0, "{filters:?}");
        assert_eq!(src.scan_metrics().bytes_read, 0, "{filters:?}");
    }

    // Each probed literal lives in one stripe: the other seven are pruned after reading only
    // the probed column's filters.
    let v = 8 * 1_234 + 5;
    let in_list = |column: &str, values: Vec<ScalarValue>| Expr::InList {
        expr: Box::new(goose_ir::col(column)),
        list: values.into_iter().map(lit).collect(),
        negated: false,
    };
    let cases = [
        (goose_ir::col("id").eq(lit(ScalarValue::Int64(v))), 0, 7),
        (
            goose_ir::col("k32").eq(lit(ScalarValue::Int32(v as i32))),
            1,
            7,
        ),
        (
            goose_ir::col("day").eq(lit(ScalarValue::Date32(v as i32))),
            2,
            7,
        ),
        (
            goose_ir::col("note").eq(lit(ScalarValue::Utf8(format!("n{v:07}")))),
            3,
            7,
        ),
        (
            in_list(
                "k32",
                vec![ScalarValue::Int32(v as i32), ScalarValue::Int32(8 * 77 + 2)],
            ),
            1,
            6,
        ),
        (
            in_list(
                "day",
                vec![
                    ScalarValue::Date32(v as i32),
                    ScalarValue::Date32(8 * 77 + 2),
                ],
            ),
            2,
            6,
        ),
    ];
    for (filter, column, pruned) in cases {
        let src = db.open_table("b", None).unwrap();
        let (rows, stats) = scan_values(&src, std::slice::from_ref(&filter), column);
        assert_eq!(stats.pruned_files, pruned, "{filter:?}");
        assert_eq!(rows.len(), 8 - pruned, "{filter:?}");
        let planned = src.scan_metrics().bytes_read;
        assert!(planned >= column_bloom_bytes(column), "{filter:?}");
        // Planning reads filters; the surviving stripes add their column data.
        let src = db.open_table("b", None).unwrap();
        src.plan_morsels(None, std::slice::from_ref(&filter), 4096)
            .unwrap();
        assert_eq!(
            src.scan_metrics().bytes_read,
            column_bloom_bytes(column),
            "{filter:?}"
        );
    }

    // An equality on a value outside every zone map reads no filter.
    let src = db.open_table("b", None).unwrap();
    let (_, stats) = src
        .plan_morsels(
            None,
            &[goose_ir::col("id").eq(lit(ScalarValue::Int64(-5)))],
            4096,
        )
        .unwrap();
    assert_eq!(stats.pruned_files, 8);
    assert_eq!(src.scan_metrics().bytes_read, 0);
}

#[test]
fn page_dict_masks_live_in_the_data_area_after_their_stripe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("external_page_dict.goose");
    page_dict_table(&path);
    let db = inspect(&path);
    let tv = db.catalog.table("t").unwrap();
    let stripe = tv
        .stripe(0)
        .unwrap()
        .to_owned_meta(&tv.loc.ir_schema)
        .unwrap();
    let (cat, v) = (&stripe.columns[0], &stripe.columns[1]);
    let span = cat.page_dict_mask.expect("bitmap span");
    assert!(v.page_dict_mask.is_none());
    assert!(cat.paged.page_dict_masks.is_none());

    // The bitmap immediately follows the column's page index (contiguous with `[dict ..
    // page_index]` for single-GET filtered metadata reads, yet outside the `[data ..
    // page_index]` window an unfiltered whole-column read covers) and matches its checksum.
    assert_eq!(
        span.offset,
        cat.paged.page_index.offset + u64::from(cat.paged.page_index.compressed_len)
    );
    assert!(span.offset + u64::from(span.compressed_len) <= v.paged.data_offset);
    assert!(span.offset + u64::from(span.compressed_len) <= db.root.catalog_offset);
    assert_eq!(
        check_coalesce_whole_col(&cat.paged),
        usize::try_from(cat.paged.storage_bytes()).ok()
    );
    assert_eq!(
        cat.storage_bytes(),
        cat.paged.storage_bytes() + u64::from(span.compressed_len)
    );
    let image = std::fs::read(&path).unwrap();
    let bitmap = &image[span.offset as usize..][..span.compressed_len as usize];
    span.verify(bitmap).unwrap();

    // The catalog carries the span but none of the bitmap bytes.
    let catalog = encode_snapshot_fb(&db.catalog.materialize_owned().unwrap()).unwrap();
    assert!(!catalog.windows(bitmap.len()).any(|w| w == bitmap));
}

#[test]
fn only_null_rejecting_dictionary_filters_read_page_dict_masks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lazy_page_dict.goose");
    let (_, cats) = page_dict_table(&path);
    // The same data without bitmap spans: a scan that never reads the bitmap reads the same
    // bytes from both files.
    let bare = dir.path().join("bare_page_dict.goose");
    std::fs::copy(&path, &bare).unwrap();
    rewrite_chunk_metas(&bare, |c| c.page_dict_mask = None);
    let (db, bare_db) = (inspect(&path), inspect(&bare));
    assert!(
        db.catalog
            .table("t")
            .unwrap()
            .stripe(0)
            .unwrap()
            .column(0)
            .unwrap()
            .page_dict_mask_span()
            .is_some()
    );

    let not_distinct = goose_ir::binary(
        goose_ir::col("cat"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        utf8_lit("c07x"),
    );
    let or_null = goose_ir::binary(
        goose_ir::col("cat").eq(utf8_lit("c07x")),
        goose_ir::BinaryOp::Or,
        goose_ir::is_null(goose_ir::col("cat")),
    );
    let v_range = goose_ir::binary(
        goose_ir::col("v"),
        goose_ir::BinaryOp::Lt,
        Expr::Literal(ScalarValue::Int64(10_000)),
    );
    // `COUNT(*)`, unfiltered scans, NULL-selecting predicates and filters on columns without a
    // dictionary never read the bitmap.
    let cases: [(Option<&[usize]>, Vec<Expr>); 6] = [
        (Some(&[][..]), vec![]),
        (None, vec![]),
        (None, vec![goose_ir::is_null(goose_ir::col("cat"))]),
        (None, vec![not_distinct]),
        (None, vec![or_null]),
        (None, vec![v_range]),
    ];
    for (projection, filters) in &cases {
        for cursor in [false, true] {
            let (rows, metrics) = dict_scan(&db, *projection, filters, cursor);
            let (bare_rows, bare_metrics) = dict_scan(&bare_db, *projection, filters, cursor);
            let label = format!("{filters:?} cursor={cursor}");
            assert_eq!(rows, bare_rows, "{label}");
            assert_eq!(metrics.bytes_read, bare_metrics.bytes_read, "{label}");
            assert_eq!(metrics.pruned_pages, bare_metrics.pruned_pages, "{label}");
        }
    }
    // `COUNT(*)` reads no column data at all.
    assert_eq!(dict_scan(&db, Some(&[][..]), &[], false).1.bytes_read, 0);

    // A NULL-rejecting equality or `IN` on the dictionary column loads the bitmap with the
    // column's metadata and skips the seven pages without a selected code.
    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    let in_list = Expr::InList {
        expr: Box::new(goose_ir::col("cat")),
        list: vec![utf8_lit("c07x"), utf8_lit("c99")],
        negated: false,
    };
    for filter in [eq, in_list] {
        for cursor in [false, true] {
            let label = format!("{filter:?} cursor={cursor}");
            let filters = std::slice::from_ref(&filter);
            let (rows, metrics) = dict_scan(&db, None, filters, cursor);
            assert_eq!(rows, needle_rows, "{label}");
            assert_eq!(
                (metrics.total_pages, metrics.pruned_pages),
                (8, 7),
                "{label}"
            );
            let (bare_rows, bare_metrics) = dict_scan(&bare_db, None, filters, cursor);
            assert_eq!(bare_rows, needle_rows, "{label}");
            assert_eq!(bare_metrics.pruned_pages, 0, "{label}");
        }
    }
}

#[test]
fn fragment_commit_relocates_page_dict_masks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fragments.goose");
    let (schema, data, cats) = page_dict_batch();
    let mut config = SinkConfig::new(&path);
    config.table_name = Some("t".into());
    config.format = SinkFormat::Goose;
    config.write_mode = SinkWriteMode::Append;
    config.goose_options = Some(GooseWriteOptions::default());
    let staging = staging_dir_for(&path, &new_run_id());
    let mut outcomes = Vec::new();
    for worker in 0..2 {
        let mut writer =
            DriverSinkWriter::new(config.clone(), schema.clone(), &staging, worker, 0).unwrap();
        writer.write_batch(&data).unwrap();
        outcomes.push(writer.finish().unwrap());
    }
    let summary = commit_sink(&config, &schema, outcomes).unwrap();
    assert_eq!(summary.rows_written, 2 * cats.len() as u64);

    // Each fragment stripe keeps a bitmap that matches its checksum at its new offset, right
    // after its column's relocated page index.
    let db = inspect(&path);
    let image = std::fs::read(&path).unwrap();
    let tv = db.catalog.table("t").unwrap();
    assert!(tv.num_stripes() >= 2);
    for s in 0..tv.num_stripes() {
        let stripe = tv
            .stripe(s)
            .unwrap()
            .to_owned_meta(&tv.loc.ir_schema)
            .unwrap();
        let span = stripe.columns[0]
            .page_dict_mask
            .unwrap_or_else(|| panic!("stripe {s}"));
        assert!(stripe.columns[1].page_dict_mask.is_none());
        let page_index = stripe.columns[0].paged.page_index;
        assert_eq!(
            span.offset,
            page_index.offset + u64::from(page_index.compressed_len),
            "stripe {s}"
        );
        span.verify(&image[span.offset as usize..][..span.compressed_len as usize])
            .unwrap();
    }

    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    for cursor in [false, true] {
        let (rows, metrics) = dict_scan(&db, None, std::slice::from_ref(&eq), cursor);
        assert_eq!(rows, 2 * needle_rows, "cursor={cursor}");
        assert!(metrics.pruned_pages > 0, "cursor={cursor}");
    }
}

#[test]
fn parallel_stripe_encoding_matches_sequential_bytes_and_round_trips() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int32, true),
        Field::new("day", DataType::Date32, false),
        Field::new("price", DataType::Decimal(12, 2), false),
        Field::new("name", DataType::Utf8, true),
        Field::new("cat", DataType::Utf8, false),
        Field::new("flag", DataType::Boolean, false),
        Field::new("score", DataType::Float64, false),
    ]);
    let rows = 20_000i64;
    let columns: Vec<Vec<ScalarValue>> = vec![
        (0..rows).map(ScalarValue::Int64).collect(),
        (0..rows)
            .map(|i| {
                if i % 13 == 0 {
                    ScalarValue::Null(DataType::Int32)
                } else {
                    ScalarValue::Int32((i * 7_919 % 100_003) as i32)
                }
            })
            .collect(),
        (0..rows)
            .map(|i| ScalarValue::Date32(9_000 + (i / 10) as i32))
            .collect(),
        (0..rows)
            .map(|i| ScalarValue::Decimal128(i128::from(i * 37 % 1_000_000), 12, 2))
            .collect(),
        (0..rows)
            .map(|i| {
                if i % 17 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("customer-{:09}", i * 31 % 50_000))
                }
            })
            .collect(),
        (0..rows)
            .map(|i| ScalarValue::Utf8(["AIR", "RAIL", "SHIP", "TRUCK"][(i % 4) as usize].into()))
            .collect(),
        (0..rows)
            .map(|i| ScalarValue::Boolean(i % 3 == 0))
            .collect(),
        (0..rows)
            .map(|i| ScalarValue::Float64(i as f64 * 0.25))
            .collect(),
    ];
    let data = batch(&schema, &columns);
    let options = StripeOptions::default();
    let encode = |schema: &Schema, threads: usize| {
        let mut out = Cursor::new(Vec::new());
        out.seek(SeekFrom::Start(DATA_START)).unwrap();
        write_stripe_with_threads(&mut out, schema, &data, &options, threads).map(|(meta, hlls)| {
            let hlls: Vec<_> = hlls.into_iter().map(|h| h.map(|h| h.regs)).collect();
            (out.into_inner(), format!("{meta:?}"), hlls)
        })
    };
    let sequential = encode(&schema, 1).unwrap();
    assert!(sequential.1.contains("bloom: Some"));
    for threads in [2, 3, 8, 64] {
        assert!(encode(&schema, threads).unwrap() == sequential, "{threads}");
    }

    // The first failing column in column order reports the error.
    let mut bad = schema.clone();
    bad.fields[2].data_type = DataType::Int64;
    bad.fields[6].data_type = DataType::Int64;
    let message = |threads| encode(&bad, threads).unwrap_err().message.clone();
    let expected = message(1);
    assert!(expected.contains("'day'"), "{expected}");
    for threads in [2, 8] {
        assert_eq!(message(threads), expected);
    }

    // Stripes encoded on four threads read back every row.
    let ctx = goose_ir::GlobalContext::builder_from_host()
        .parallelism(4)
        .build();
    let _guard = ctx.enter();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("parallel.goose");
    let mut writer = GooseFileWriter::create(&path).unwrap();
    let options = GooseWriteOptions {
        stripe_rows: Some(8_192),
        ..GooseWriteOptions::default()
    };
    let mut table = writer.begin_table("t", &schema, options, &[]).unwrap();
    for start in (0..rows as usize).step_by(5_000) {
        let len = 5_000.min(rows as usize - start);
        table.write_batch(&data.slice(start, len)).unwrap();
    }
    table.finish().unwrap();
    writer.finish().unwrap();
    let db = inspect(&path);
    assert_eq!(db.catalog.table("t").unwrap().num_stripes(), 3);
    let expected: Vec<Vec<ScalarValue>> = (0..data.num_rows).map(|r| data.get_row(r)).collect();
    assert_eq!(scanned_rows(&db.open_table("t", None).unwrap()), expected);
}

#[test]
fn wide_decimal_tables_narrow_fitting_chunks_and_keep_exact_values() {
    use super::catalog_generated::goose::format as fb;

    let dir = tempfile::tempdir().unwrap();
    let ty = DataType::Decimal(38, 2);
    let schema = Schema::new(vec![Field::new("amount", ty.clone(), true)]);
    let dec = |v: i128| ScalarValue::Decimal128(v, 38, 2);
    let fitting: Vec<ScalarValue> = (0..10_000i128)
        .map(|r| {
            if r % 89 == 0 {
                ScalarValue::Null(ty.clone())
            } else {
                dec((r * 7_919) % 1_000_000)
            }
        })
        .collect();
    let mut overflowing = fitting.clone();
    overflowing[1] = dec(-(10i128.pow(30)));
    let column = Expr::Column {
        id: Default::default(),
        qualifier: None,
        name: "amount".into(),
        data_type: ty.clone(),
    };
    let cmp = |op, v| Expr::BinaryExpr {
        left: Box::new(column.clone()),
        op,
        right: Box::new(Expr::Literal(dec(v))),
        data_type: DataType::Boolean,
    };
    for (name, values, physical_type) in [
        ("fitting", &fitting, fb::PhysicalType::Int64),
        ("overflowing", &overflowing, fb::PhysicalType::Int128),
    ] {
        let path = dir.path().join(format!("{name}.goose"));
        GooseDb::append_batches(
            &path,
            "data",
            &schema,
            &[batch(&schema, std::slice::from_ref(values))],
        )
        .unwrap();
        let db = inspect(&path);
        assert_eq!(
            first_chunk(&db, 0).paged.physical_type,
            physical_type,
            "{name}"
        );
        let src = db.open_table("data", None).unwrap();
        let rows: Vec<ScalarValue> = scanned_rows(&src)
            .into_iter()
            .map(|mut row| row.remove(0))
            .collect();
        assert_eq!(rows, *values, "{name}");
        let matching = |keep: fn(i128) -> bool| -> Vec<ScalarValue> {
            values
                .iter()
                .filter(|v| match v {
                    ScalarValue::Decimal128(d, ..) => keep(d.to_owned()),
                    _ => false,
                })
                .cloned()
                .collect()
        };
        // Literals beyond `i64` must not be truncated against narrowed chunks.
        const BIG: i128 = 10i128.pow(30);
        type Keep = fn(i128) -> bool;
        let cases: [(Expr, Keep); 4] = [
            (cmp(goose_ir::BinaryOp::GtEq, 500_000), |v| v >= 500_000),
            (cmp(goose_ir::BinaryOp::Lt, BIG), |v| v < BIG),
            (cmp(goose_ir::BinaryOp::Gt, -BIG), |v| v > -BIG),
            (cmp(goose_ir::BinaryOp::Gt, BIG), |_| false),
        ];
        for (filter, keep) in cases {
            let (got, _) = scan_values(&src, std::slice::from_ref(&filter), 0);
            assert_eq!(got, matching(keep), "{name}: {filter:?}");
        }
    }
}

#[test]
fn goose_fragments_count_buffered_rows_toward_their_size() {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let mut fragment = GooseFragment::new(
        Cursor::new(Vec::new()),
        &schema,
        &GooseWriteOptions::default(),
    )
    .unwrap();
    let start = fragment.estimated_bytes_written();
    fragment
        .write_batch(&ints(&(0..10_000).collect::<Vec<_>>()))
        .unwrap();
    assert_eq!(fragment.stripe_count(), 0);
    assert_eq!(fragment.pending_bytes(), 80_000);
    assert_eq!(fragment.estimated_bytes_written(), start + 80_000);
    fragment.flush_stripe().unwrap();
    assert_eq!((fragment.stripe_count(), fragment.pending_bytes()), (1, 0));
    assert_eq!(
        fragment.estimated_bytes_written(),
        fragment.output().get_ref().len() as u64
    );
}
