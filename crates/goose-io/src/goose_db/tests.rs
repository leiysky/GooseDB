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

mod catalog_recovery;
mod format_bounds;
mod pages;
mod remote;
mod selective_scan;
mod skip_indexes;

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

fn utf8_lit(s: &str) -> Expr {
    Expr::Literal(ScalarValue::Utf8(s.into()))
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
