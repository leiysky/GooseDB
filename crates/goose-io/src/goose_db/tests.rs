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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::Vector;

use super::stripe::write_stripe;
use super::*;
use crate::object_store::SimulatedObjectStore;
use crate::object_store::SimulatedObjectStoreConfig;
use crate::sink::commit_sink;
use crate::sink::staging_dir_for;
use crate::sink::DriverSinkWriter;
use crate::sink::SinkConfig;
use crate::sink::SinkFormat;

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("goose-db-test-{}", new_run_id()));
        std::fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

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
    let dir = TestDir::new();
    let path = dir.0.join("existing.goose");
    GooseDb::open_or_create_local(&path).unwrap();
    std::fs::create_dir(dir.0.join(".goose-lock-existing.goose")).unwrap();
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
    let dir = TestDir::new();
    let path = dir.0.join("types.goose");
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
fn projected_remote_ranges_and_stage_pruning() {
    let dir = TestDir::new();
    let path = dir.0.join("remote.goose");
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
    let dir = TestDir::new();
    let path = dir.0.join("recovery.goose");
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
    cache.0.lock().unwrap().as_mut().unwrap().version =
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
    let dir = TestDir::new();
    let path = dir.0.join("database.goose");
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
    let stripe = write_stripe(&mut out, &schema, &values, &StripeOptions::default()).unwrap();
    assert!(stripe.columns[0].stats().unwrap().min.is_none());
    assert!(stripe.columns[0].stats().unwrap().max.is_none());
}

#[test]
fn explicit_codecs_roundtrip_and_check_block_crc() {
    use crate::adaptive_encoder::EncoderProfile;
    for (name, codec) in [
        ("uncompressed", ColumnCodec::Uncompressed),
        ("lz4", ColumnCodec::Lz4),
        ("snappy", ColumnCodec::Snappy),
        ("zstd(1)", ColumnCodec::Zstd { level: 1 }),
        ("zstd(2)", ColumnCodec::Zstd { level: 2 }),
        ("zstd", ColumnCodec::Zstd { level: 3 }),
        ("zstd(22)", ColumnCodec::Zstd { level: 22 }),
    ] {
        let dir = TestDir::new();
        let path = dir.0.join("blocks.goose");
        let data = ints(&(0..16384).map(|n| n / 8).collect::<Vec<_>>());
        let mut fragment = GooseFragment::new(
            Cursor::new(Vec::new()),
            &data.schema,
            &GooseWriteOptions {
                compression: Some(name.into()),
                format_version: Some(VERSION_V1),
                ..GooseWriteOptions::default()
            },
        )
        .unwrap();
        fragment.write_batch(&data).unwrap();
        let (encoded, _, _) = fragment.finish().unwrap();
        let mut encoded = encoded.into_inner();
        std::fs::write(&path, &encoded).unwrap();
        let db = inspect(&path);
        let col = &db.catalog.tables["data"].stripes[0].columns[0];
        assert_eq!(col.codec, codec);
        let direct = crate::pread::PreadFile::open(&path).unwrap();
        let payload = col
            .read_payload(Some(&direct), &mut std::iter::empty())
            .unwrap();
        assert_eq!(payload.as_slice().len() as u64, col.uncompressed_len);
        assert_eq!(scan(&db.open_table("data", None).unwrap()), [data]);
        encoded[col.blocks[0].offset as usize] ^= 0x80;
        std::fs::write(&path, encoded).unwrap();
        let direct_error = col
            .read_payload(Some(&direct), &mut std::iter::empty())
            .err()
            .unwrap();
        assert_eq!(direct_error.code, goose_ir::ErrorCode::DataCorruption);
        let corrupted = inspect(&path).open_table("data", None).unwrap();
        let (morsels, _) = corrupted.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
        let err = corrupted
            .read_morsel(&morsels[0], READ_BATCH_ROWS)
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
        assert!(err.message.contains("block checksum"));
    }
    for name in ["gzip", "zstd(0)", "zstd(23)", "zstd(-1)", "zstd(2.5)"] {
        let err = CodecChoice::parse(EncoderProfile::Balanced, Some(name))
            .err()
            .unwrap();
        assert_eq!(err.code, goose_ir::ErrorCode::InvalidSql);
    }
}

#[test]
fn automatic_codec_uses_bounded_column_probe() {
    use crate::adaptive_encoder::EncoderProfile;
    let mut state = 0xdea1_822c_3845_e743u64;
    let entropy: Vec<_> = (0..70_000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect();
    let repeated = vec![0; 8192];
    for profile in [
        EncoderProfile::FastQuery,
        EncoderProfile::Balanced,
        EncoderProfile::CompactArchive,
    ] {
        assert_eq!(
            CodecChoice::Auto(profile)
                .choose(&entropy, &DataType::Int64)
                .unwrap(),
            ColumnCodec::Uncompressed
        );
    }
    assert_eq!(
        CodecChoice::Auto(EncoderProfile::FastQuery)
            .choose(&repeated, &DataType::Utf8)
            .unwrap(),
        ColumnCodec::Lz4
    );
    assert_eq!(
        CodecChoice::default()
            .choose(&repeated, &DataType::Utf8)
            .unwrap(),
        ColumnCodec::Zstd { level: 3 }
    );
    assert_eq!(
        CodecChoice::Auto(EncoderProfile::CompactArchive)
            .choose(&repeated, &DataType::Int64)
            .unwrap(),
        ColumnCodec::Zstd { level: 3 }
    );
}

fn one_column(ty: DataType, data: Vec<ScalarValue>) -> RowVector {
    let schema = Schema::new(vec![Field::new("v", ty, true)]);
    batch(&schema, &[data])
}

fn encode_column(data: &RowVector, encoding: Option<&str>) -> (ColumnEncoding, Vec<u8>) {
    EncodingChoice::parse(encoding)
        .unwrap()
        .encode(
            data.schema.field(0),
            data.column(0),
            crate::adaptive_encoder::EncoderProfile::Balanced,
            CodecChoice::default(),
            data.decoded_bytes(),
        )
        .unwrap()
}

#[test]
fn auto_byte_stream_split_uses_compressed_float_probes() {
    let mut state = 0xd8c5_34ff_3a48_1ce8u64;
    let mut random = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mixed = one_column(
        DataType::Float64,
        (0..16_384)
            .map(|i| {
                let bits =
                    0x3ff0_0000_0000_0000 | (((i * 31) as u64) << 32) | (random() & 0xffff_ffff);
                ScalarValue::Float64(f64::from_bits(bits))
            })
            .collect(),
    );
    let noise = one_column(
        DataType::Float64,
        (0..16_384)
            .map(|_| ScalarValue::Float64(f64::from_bits(random())))
            .collect(),
    );
    for profile in [EncoderProfile::Balanced, EncoderProfile::CompactArchive] {
        for (data, expected) in [
            (&mixed, ColumnEncoding::ByteStreamSplit),
            (&noise, ColumnEncoding::Frame),
        ] {
            let (encoding, _) = EncodingChoice::Auto
                .encode(
                    data.schema.field(0),
                    data.column(0),
                    profile,
                    CodecChoice::Auto(profile),
                    data.decoded_bytes(),
                )
                .unwrap();
            assert_eq!(encoding, expected, "{profile:?}");
        }
    }
}

fn mount_frame(payload: &[u8]) -> RowVector {
    GooseFrame::mount_slab(goose_vector::AlignedSlab::from_slice(payload)).unwrap()
}

#[test]
fn frame_normalization_preserves_nulls_and_float_identity() {
    let ty = DataType::Float64;
    let one = ScalarValue::Float64(-0.0);
    let null = ScalarValue::Null(ty.clone());
    for scalar in [one, null.clone()] {
        let data = one_column(ty.clone(), vec![scalar.clone(); 128]);
        let (encoding, bytes) = encode_column(&data, None);
        assert_eq!(encoding, ColumnEncoding::Frame);
        let decoded = mount_frame(&bytes);
        let Vector::Constant(value) = decoded.column(0).as_ref() else {
            panic!("expected constant frame")
        };
        assert_eq!(value.value, scalar);
        if let ScalarValue::Float64(v) = &value.value {
            assert_eq!(v.to_bits(), (-0.0f64).to_bits());
        }
    }

    let a = f64::from_bits(0x7ff8_0000_0000_0001);
    let b = f64::from_bits(0x7ff8_0000_0000_0002);
    let pattern = [
        ScalarValue::Float64(-0.0),
        ScalarValue::Float64(0.0),
        ScalarValue::Float64(a),
        ScalarValue::Float64(b),
        null,
    ];
    let values = pattern
        .iter()
        .cloned()
        .cycle()
        .take(512)
        .collect::<Vec<_>>();
    let input = one_column(ty.clone(), values.clone());
    let (encoding, bytes) = encode_column(&input, Some("dictionary"));
    assert_eq!(encoding, ColumnEncoding::Frame);
    let decoded = mount_frame(&bytes);
    let Vector::Dictionary(dict) = decoded.column(0).as_ref() else {
        panic!("expected dictionary frame")
    };
    assert_eq!(dict.values.len(), 4);
    for (row, scalar) in values.iter().enumerate() {
        match (dict.nulls.as_ref().unwrap().is_set(row), scalar) {
            (false, ScalarValue::Null(_)) => (),
            (true, ScalarValue::Float64(expected)) => {
                let ScalarValue::Float64(actual) = decoded.column(0).get_scalar(row) else {
                    panic!()
                };
                assert_eq!(actual.to_bits(), expected.to_bits());
            }
            _ => panic!("unexpected dictionary lane"),
        }
    }

    let distinct = one_column(
        ty,
        (0..1024)
            .map(|n| ScalarValue::Float64(f64::from_bits(n)))
            .collect(),
    );
    let (encoding, payload) = EncodingChoice::Auto
        .encode(
            distinct.schema.field(0),
            distinct.column(0),
            EncoderProfile::FastQuery,
            CodecChoice::Auto(EncoderProfile::FastQuery),
            distinct.decoded_bytes(),
        )
        .unwrap();
    assert_eq!(encoding, ColumnEncoding::Frame);
    assert!(matches!(
        mount_frame(&payload).column(0).as_ref(),
        Vector::Flat(_)
    ));
}

fn roundtrip_physical(data: &RowVector, mode: &str, expected: ColumnEncoding) -> Vec<u8> {
    let (encoding, raw) = encode_column(data, Some(mode));
    assert_eq!(encoding, expected);
    let decoded = encoding
        .decode_physical(
            &raw,
            &data.schema.field(0).data_type,
            data.num_rows,
            data.decoded_bytes(),
        )
        .unwrap();
    assert!(matches!(decoded, Vector::Flat(_)));
    for row in 0..data.num_rows {
        let actual = decoded.get_scalar(row);
        let expected = data.column(0).get_scalar(row);
        match (&actual, &expected) {
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                assert_eq!(a.to_bits(), b.to_bits())
            }
            (ScalarValue::Float32(a), ScalarValue::Float32(b)) => {
                assert_eq!(a.to_bits(), b.to_bits())
            }
            _ => assert_eq!(actual, expected),
        }
    }
    raw
}

#[test]
fn narrow_packed_groups_roundtrip_partial_final_bytes() {
    for bits in 1..=8 {
        let max = (1i64 << bits) - 1;
        for tail in 0..8 {
            let mut values: Vec<_> = (0..16 + tail)
                .map(|row| ScalarValue::Int64((row * 13) & max))
                .collect();
            values[1] = ScalarValue::Null(DataType::Int64);
            values[2] = ScalarValue::Int64(max);
            let data = one_column(DataType::Int64, values);
            roundtrip_physical(&data, "for", ColumnEncoding::ForBitPack);
        }
    }
}

#[test]
fn physical_encodings_roundtrip_extremes_and_nulls() {
    let ty = DataType::Int64;
    let wide = one_column(
        ty.clone(),
        vec![
            ScalarValue::Int64(i64::MIN),
            ScalarValue::Null(ty.clone()),
            ScalarValue::Int64(i64::MAX),
        ],
    );
    roundtrip_physical(&wide, "for", ColumnEncoding::ForBitPack);
    assert_eq!(
        EncodingChoice::parse(Some("delta"))
            .unwrap()
            .encode(
                wide.schema.field(0),
                wide.column(0),
                EncoderProfile::Balanced,
                CodecChoice::default(),
                wide.decoded_bytes()
            )
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::Overflow
    );
    let date = one_column(
        DataType::Date32,
        vec![ScalarValue::Date32(i32::MIN), ScalarValue::Date32(i32::MAX)],
    );
    roundtrip_physical(&date, "for", ColumnEncoding::ForBitPack);
    roundtrip_physical(
        &one_column(DataType::Int32, vec![ScalarValue::Int32(7); 10]),
        "for",
        ColumnEncoding::ForBitPack,
    );

    let values = one_column(
        ty.clone(),
        (0..301)
            .map(|n| {
                if n % 43 == 0 {
                    ScalarValue::Null(ty.clone())
                } else {
                    ScalarValue::Int64(-1_000_000_000 - n * 2)
                }
            })
            .collect(),
    );
    roundtrip_physical(&values, "delta", ColumnEncoding::DeltaBitPack);

    let float = one_column(
        DataType::Float64,
        vec![
            ScalarValue::Float64(-0.0),
            ScalarValue::Null(DataType::Float64),
            ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_0003)),
            ScalarValue::Float64(f64::NEG_INFINITY),
        ],
    );
    roundtrip_physical(&float, "byte_stream_split", ColumnEncoding::ByteStreamSplit);
    let float32 = one_column(
        DataType::Float32,
        vec![ScalarValue::Float32(-0.0), ScalarValue::Float32(f32::NAN)],
    );
    roundtrip_physical(
        &float32,
        "byte_stream_split",
        ColumnEncoding::ByteStreamSplit,
    );
    let dec = one_column(
        DataType::Decimal(10, 2),
        vec![
            ScalarValue::Decimal128(-999_999_999, 10, 2),
            ScalarValue::Null(DataType::Decimal(10, 2)),
            ScalarValue::Decimal128(43, 10, 2),
        ],
    );
    roundtrip_physical(&dec, "byte_stream_split", ColumnEncoding::ByteStreamSplit);
    roundtrip_physical(&dec, "rle", ColumnEncoding::Rle);

    let text = one_column(
        DataType::Utf8,
        [
            ScalarValue::Utf8("Unicode longer than inline 🦀".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("x".into()),
        ]
        .into_iter()
        .flat_map(|v| std::iter::repeat_n(v, 49))
        .collect(),
    );
    roundtrip_physical(&text, "rle", ColumnEncoding::Rle);
    assert_eq!(
        EncodingChoice::parse(Some("delta"))
            .unwrap()
            .encode(
                text.schema.field(0),
                text.column(0),
                EncoderProfile::Balanced,
                CodecChoice::default(),
                text.decoded_bytes()
            )
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::InvalidSql
    );
    let boolean = one_column(
        DataType::Boolean,
        [
            ScalarValue::Boolean(true),
            ScalarValue::Null(DataType::Boolean),
            ScalarValue::Boolean(false),
        ]
        .into_iter()
        .flat_map(|v| std::iter::repeat_n(v, 27))
        .collect(),
    );
    roundtrip_physical(&boolean, "rle", ColumnEncoding::Rle);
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

#[test]
fn malformed_physical_payloads_return_data_corruption() {
    let int = one_column(
        DataType::Int64,
        vec![
            ScalarValue::Int64(11),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(42),
        ],
    );
    let text = one_column(
        DataType::Utf8,
        vec![ScalarValue::Utf8("over inline length".into()); 8],
    );
    let dec = one_column(
        DataType::Decimal(2, 0),
        vec![ScalarValue::Decimal128(10, 2, 0)],
    );
    for (data, mode, encoding) in [
        (&int, "for", ColumnEncoding::ForBitPack),
        (&int, "delta", ColumnEncoding::DeltaBitPack),
        (&text, "rle", ColumnEncoding::Rle),
        (&dec, "byte_stream_split", ColumnEncoding::ByteStreamSplit),
    ] {
        let raw = roundtrip_physical(data, mode, encoding);
        let read = |payload: &[u8]| {
            encoding.decode_physical(
                payload,
                &data.schema.field(0).data_type,
                data.num_rows,
                data.decoded_bytes(),
            )
        };
        for size in 0..raw.len() {
            assert_eq!(
                read(&raw[..size]).unwrap_err().code,
                goose_ir::ErrorCode::DataCorruption
            );
        }
        let mut extra = raw.clone();
        extra.push(0);
        assert!(read(&extra).is_err());
        let mut invalid = raw;
        match encoding {
            ColumnEncoding::ForBitPack => invalid[1] = 65,
            ColumnEncoding::DeltaBitPack => invalid[10] = 65,
            ColumnEncoding::Rle => invalid[9] = 0xff,
            ColumnEncoding::ByteStreamSplit => invalid[1] = 127,
            ColumnEncoding::Frame => unreachable!(),
        }
        assert_eq!(
            read(&invalid).unwrap_err().code,
            goose_ir::ErrorCode::DataCorruption
        );
    }

    let (encoding, mut rle) = encode_column(&text, Some("rle"));
    let data_type = &text.schema.field(0).data_type;
    assert!(encoding
        .decode_physical(&rle, data_type, text.num_rows, text.num_rows * 16)
        .is_err());
    rle[..4].fill(0);
    assert!(encoding
        .decode_physical(&rle, data_type, text.num_rows, text.decoded_bytes())
        .is_err());
}

#[test]
fn compact_encodings_charge_logical_bytes_before_decode() {
    for name in ["rle", "for", "frame"] {
        let dir = TestDir::new();
        let path = dir.0.join("budget.goose");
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
        let chunk = &db.catalog.tables["data"].stripes[0].columns[0];
        assert!(chunk.uncompressed_len < 1024);
        assert_eq!(chunk.logical_bytes, 320_000);
        let src = db.open_table("data", None).unwrap();
        let (morsels, _) = src.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
        assert!(src
            .read_morsel_streaming(&morsels[0], READ_BATCH_ROWS, 4096, &mut |_| panic!(
                "over budget"
            ))
            .is_err());
        let budget = ScanByteBudget::new(Some(4096));
        let _scope = budget.enter();
        let err = src.read_morsel(&morsels[0], READ_BATCH_ROWS).unwrap_err();
        assert!(err.message.contains("max_scan_bytes"));
    }
}

#[test]
fn adaptive_stripes_use_payload_size_and_preserve_exact_row_counts() {
    let dir = TestDir::new();
    let path = dir.0.join("sizes.goose");
    let make_const = |ty: DataType, value, rows| {
        let schema = Arc::new(Schema::new(vec![Field::new("v", ty, false)]));
        RowVector::new(schema, vec![Arc::new(Vector::new_constant(value, rows))]).unwrap()
    };
    let narrow = make_const(DataType::Int32, ScalarValue::Int32(4), 262_144 + 9);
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
        db.catalog.tables[table]
            .stripes
            .iter()
            .map(|s| s.num_rows)
            .collect::<Vec<_>>()
    };
    assert_eq!(stripe_rows("narrow"), [65_536, 65_536, 65_536, 65_536, 9]);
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
        .write_batch(&narrow.slice(150_000, narrow.num_rows - 150_000))
        .unwrap();
    let path = dir.0.join("exact.goose");
    std::fs::write(&path, fragment.finish().unwrap().0.into_inner()).unwrap();
    let db = inspect(&path);
    let rows: Vec<_> = db.catalog.tables["data"]
        .stripes
        .iter()
        .map(|s| s.num_rows)
        .collect();
    assert_eq!(rows, [100_000, 100_000, 62_153]);
    assert!(StripeSizing::default()
        .with_exact_rows(Some(1_048_577))
        .is_err());

    let report = compact_goose_db(dir.0.join("sizes.goose"), true).unwrap();
    assert_eq!(report.tables, 4);
    assert_eq!(report.stripes_after, 13);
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
    let dir = TestDir::new();
    for (ty, min, max) in cases {
        let schema = Schema::new(vec![Field::new("v", ty.clone(), true)]);
        let mut values = vec![min; 96];
        values.extend(vec![ScalarValue::Null(ty.clone()); 64]);
        values.extend(vec![max; 96]);
        let expected = batch(&schema, &[values]);
        let mut encodings = vec!["plain", "dictionary", "rle"];
        if ty.is_integer() {
            encodings.extend(["for", "byte_stream_split"]);
            if !matches!(
                ty,
                DataType::Int8
                    | DataType::Int16
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
            ) {
                encodings.push("delta");
            }
        }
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
            let path = dir.0.join("encoded.goose");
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
    let dir = TestDir::new();
    let path = dir.0.join("history.goose");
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
        assert_eq!(stats.catalog_delta_depth, (value + 2) % (limit + 1));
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
fn catalog_rejects_a_checked_self_reference_and_uses_alternate_root() {
    let dir = TestDir::new();
    let path = dir.0.join("catalog-cycle.goose");
    let original = ints(&[27]);
    GooseDb::append_batches(
        &path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .unwrap();
    let before = inspect(&path);
    let mut out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let offset = out.seek(SeekFrom::End(0)).unwrap();
    let payload = serde_json::to_vec(&serde_json::json!({
        "magic": "GOOSEDB1",
        "version": VERSION,
        "base": {
            "offset": offset,
            "compressed_len": 1,
            "uncompressed_len": 1,
            "crc32": 0,
        },
        "ops": [{"drop_table": {"name": "t"}}],
    }))
    .unwrap();
    // Publish a valid root and CRC whose catalog chain itself is invalid.
    let mut out = crate::local_io::AdmittedFile::new(out).unwrap();
    publish_local(&mut out, VERSION, before.root.generation + 1, &payload).unwrap();
    let recovered = inspect(&path);
    assert_eq!(recovered.root, before.root);
    assert_eq!(scan(&recovered.open_table("t", None).unwrap()), [original]);
    assert!(recovered.storage_stats().reclaimable_bytes > 0);
}

#[test]
fn auto_compaction_uses_thresholds_and_preserves_pinned_readers() {
    let dir = TestDir::new();
    let path = dir.0.join("automatic.goose");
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
    assert!(compact_goose_db_if_needed(&path, &policy)
        .unwrap()
        .is_none());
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
    let dir = TestDir::new();
    let path = dir.0.join("late.goose");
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
    let limit = staged.columns[staged.predicates[0].0].effective_bytes() as usize;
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

fn compat_rle_const_schema_and_batch() -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("run_id", DataType::Int64, false),
        Field::new("const_tag", DataType::Utf8, false),
        Field::new("all_null", DataType::Int32, true),
        Field::new("wide_dec", DataType::Decimal(38, 4), true),
    ]);
    let n = 128usize;
    let run_id = (0..n)
        .map(|i| ScalarValue::Int64((i / 32) as i64))
        .collect();
    let const_tag = (0..n)
        .map(|_| ScalarValue::Utf8("constant-tag".into()))
        .collect();
    let all_null = (0..n).map(|_| ScalarValue::Null(DataType::Int32)).collect();
    let wide_dec = (0..n)
        .map(|i| {
            if i % 16 == 0 {
                ScalarValue::Null(DataType::Decimal(38, 4))
            } else {
                ScalarValue::Decimal128(i128::from(i64::MAX) + 1_000 + (i as i128), 38, 4)
            }
        })
        .collect();
    let data = batch(&schema, &[run_id, const_tag, all_null, wide_dec]);
    (schema, data)
}

fn compat_fsst_schema_and_batch() -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("trace_id", DataType::Utf8, false),
    ]);
    let n = 4_096usize;
    let id = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let mut state = 0x5EED_CAFE_1234_5678u64;
    let trace_id = (0..n)
        .map(|i| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let a = state;
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let b = state;
            let prefix = if i % 64 == 0 { "err_" } else { "ok__" };
            ScalarValue::Utf8(format!("{prefix}{a:016x}{b:012x}"))
        })
        .collect();
    let data = batch(&schema, &[id, trace_id]);
    (schema, data)
}

#[test]
fn compat_corpus_reads_v1_and_v2_and_rejects_unknown_version() {
    let fixture_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/goose_compat");
    let (schema, expected) = compat_corpus_schema_and_batch();

    // 1. Frozen v1 fixture (VERSION = 1, whole-stripe v1 blocks).
    let v1_path = fixture_dir.join("sample_v1.goose");
    let db_v1 = inspect(&v1_path);
    assert_eq!(db_v1.format_version(), VERSION_V1);
    assert_eq!(db_v1.page_index_bytes(), 0);
    let src_v1 = db_v1.open_table("compat", Some("compat")).unwrap();
    let got_v1 = RowVector::concat(Arc::new(schema.clone()), &scan(&src_v1)).unwrap();
    assert_eq!(got_v1, expected);

    // 2. Frozen v2 base fixture (VERSION = 2, paged columns + binary page index).
    let v2_path = fixture_dir.join("sample_v2.goose");
    let db_v2 = inspect(&v2_path);
    assert_eq!(db_v2.format_version(), VERSION_V2);
    assert!(db_v2.page_index_bytes() > 0);
    let src_v2 = db_v2.open_table("compat", Some("compat")).unwrap();
    let got_v2 = RowVector::concat(Arc::new(schema.clone()), &scan(&src_v2)).unwrap();
    assert_eq!(got_v2, expected);

    // 3. Frozen v2 RLE / Constant / all-null / wide-Decimal fixture.
    let (rle_schema, rle_expected) = compat_rle_const_schema_and_batch();
    let rle_path = fixture_dir.join("sample_v2_rle_const.goose");
    let db_rle = inspect(&rle_path);
    assert_eq!(db_rle.format_version(), VERSION_V2);
    let src_rle = db_rle.open_table("rle_const", Some("rle_const")).unwrap();
    let got_rle = RowVector::concat(Arc::new(rle_schema), &scan(&src_rle)).unwrap();
    assert_eq!(got_rle, rle_expected);

    // 4. Frozen v2 FSST string fixture + encoded-domain prefix pushdown verification.
    let (fsst_schema, fsst_expected) = compat_fsst_schema_and_batch();
    let fsst_path = fixture_dir.join("sample_v2_fsst.goose");
    let db_fsst = inspect(&fsst_path);
    assert_eq!(db_fsst.format_version(), VERSION_V2);
    let src_fsst = db_fsst.open_table("traces", Some("traces")).unwrap();
    let got_fsst = RowVector::concat(Arc::new(fsst_schema), &scan(&src_fsst)).unwrap();
    assert_eq!(got_fsst, fsst_expected);
    let like_filter = Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Like,
        args: vec![
            Expr::Column {
                id: Default::default(),
                qualifier: None,
                name: "trace_id".into(),
                data_type: DataType::Utf8,
            },
            Expr::Literal(ScalarValue::Utf8("err_%".into())),
        ],
        data_type: DataType::Boolean,
    };
    let (morsels, _) = src_fsst
        .plan_morsels(Some(&[0]), &[like_filter], 4096)
        .unwrap();
    let matched: usize = morsels
        .iter()
        .flat_map(|m| src_fsst.read_morsel(m, 4096).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(matched, 64);

    // 5. Frozen v1-upgraded-to-v2 fixture (original v1 stripes + explicitly appended v2 stripes).
    let upgraded_path = fixture_dir.join("sample_v1_upgraded_v2.goose");
    let db_upgraded = inspect(&upgraded_path);
    assert_eq!(db_upgraded.format_version(), VERSION_V2);
    assert!(db_upgraded.page_index_bytes() > 0);
    let src_upgraded = db_upgraded.open_table("compat", Some("compat")).unwrap();
    let got_upgraded = RowVector::concat(Arc::new(schema.clone()), &scan(&src_upgraded)).unwrap();
    let doubled_expected =
        RowVector::concat(Arc::new(schema), &[expected.clone(), expected]).unwrap();
    assert_eq!(got_upgraded, doubled_expected);

    // 6. Frozen unknown-version fixture (VERSION = 99, valid magic & CRC32).
    let v99_path = fixture_dir.join("sample_v99_unknown.goose");
    let err = GooseDb::inspect_location(&v99_path.to_string_lossy(), StorageCredentials::default())
        .err()
        .expect("unknown version 99 must be rejected");
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(
        err.message.contains("Unsupported Goose format version 99"),
        "expected clear version error, got: {}",
        err.message
    );
}

#[test]
fn v1_file_append_preserves_v1_by_default_and_explicit_v2_upgrades_safely() {
    let fixture_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/goose_compat");
    let (schema, expected) = compat_corpus_schema_and_batch();
    let dir = TestDir::new();

    // Default append to a v1 file preserves format version 1 so legacy v1 readers still work.
    let v1_keep_path = dir.0.join("v1_keep.goose");
    std::fs::copy(fixture_dir.join("sample_v1.goose"), &v1_keep_path).unwrap();
    GooseDb::append_batches(
        &v1_keep_path,
        "compat",
        &schema,
        std::slice::from_ref(&expected),
    )
    .unwrap();
    let db_v1 = inspect(&v1_keep_path);
    assert_eq!(db_v1.format_version(), VERSION_V1);
    assert_eq!(db_v1.page_index_bytes(), 0);
    let src_v1 = db_v1.open_table("compat", Some("compat")).unwrap();
    let got_v1 = RowVector::concat(Arc::new(schema.clone()), &scan(&src_v1)).unwrap();
    let doubled = RowVector::concat(
        Arc::new(schema.clone()),
        &[expected.clone(), expected.clone()],
    )
    .unwrap();
    assert_eq!(got_v1, doubled);

    // Explicit `format_version: Some(2)` performs a one-way upgrade to v2 while preserving old v1
    // stripes.
    let upgraded_path = dir.0.join("upgraded.goose");
    std::fs::copy(fixture_dir.join("sample_v1.goose"), &upgraded_path).unwrap();
    GooseDb::append_batches_with_options(
        &upgraded_path,
        "compat",
        &schema,
        std::slice::from_ref(&expected),
        Some(&GooseWriteOptions {
            format_version: Some(VERSION_V2),
            ..GooseWriteOptions::default()
        }),
    )
    .unwrap();
    let db_v2 = inspect(&upgraded_path);
    assert_eq!(db_v2.format_version(), VERSION_V2);
    assert!(db_v2.page_index_bytes() > 0);
    let src_v2 = db_v2.open_table("compat", Some("compat")).unwrap();
    let got_v2 = RowVector::concat(Arc::new(schema), &scan(&src_v2)).unwrap();
    assert_eq!(got_v2, doubled);
}

#[test]
fn v2_page_level_zone_map_pruning_skips_pages_and_saves_bytes() {
    let dir = TestDir::new();
    let path = dir.0.join("pruning.goose");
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
    assert_eq!(db.format_version(), VERSION_V2);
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
    let dir = TestDir::new();
    let path = dir.0.join("fsst.goose");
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
    let url_col = &db.catalog.tables["web"].stripes[0].columns[1];
    assert!(
        url_col.paged.as_ref().unwrap().fsst.is_some(),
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
    let dir = TestDir::new();
    let path = dir.0.join("dict_crc.goose");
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
    let flag_col = &db.catalog.tables["d"].stripes[0].columns[0];
    assert!(flag_col.paged.as_ref().unwrap().dict.is_some());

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

    // Flip 1 bit inside the first v2 page payload and confirm CRC32 detects corruption.
    let mut raw = std::fs::read(&path).unwrap();
    let page_off = flag_col.paged.as_ref().unwrap().data_offset as usize;
    raw[page_off] ^= 0x40;
    std::fs::write(&path, raw).unwrap();
    let corrupted = inspect(&path).open_table("d", None).unwrap();
    let (morsels, _) = corrupted.plan_morsels(None, &[], 4096).unwrap();
    let err = corrupted.read_morsel(&morsels[0], 4096).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(err.message.contains("checksum"));
}
