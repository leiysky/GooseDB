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

//! Frozen `.goose` v1 compatibility corpus under `tests/fixtures/goose_compat/`.
//!
//! Every fixture was written once by [`write_corpus`] and is checked in byte for byte. The
//! checks below read the frozen bytes and assert their on-disk layout (root fields, catalog
//! codec, delta chain depth, `PGI1` page encodings and codecs, sidecars and checksums) as well
//! as their rows, so a reader change that misreads any v1 structure fails here.
//!
//! The fixtures must never be regenerated to make a failing check pass. To add a fixture, extend
//! [`write_corpus`] and its checks, then write only the new file with
//! `GOOSE_REGENERATE_COMPAT_CORPUS=1 cargo test -p goose-io --lib compat_corpus`. Without the
//! variable, the same test writes the corpus to a temporary directory and checks it there.

use std::collections::BTreeSet;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_vector::Vector;

use super::catalog_generated::goose::format as fb;
use super::paged::write_zstd_dict_utf8_column;
use super::paged::PageEntry;
use super::paged::MAX_PAGE_SUB_BLOCK_BYTES;
use super::paged::PAGE_INDEX_MAGIC;
use super::stripe::write_stripe;
use super::*;

const REGENERATE_ENV: &str = "GOOSE_REGENERATE_COMPAT_CORPUS";
const ALL_TYPES: &str = "v1_all_types.goose";
const ENCODINGS: &str = "v1_encodings_codecs.goose";
const SUB_BLOCKS: &str = "v1_sub_blocks.goose";
const LIFECYCLE: &str = "v1_catalog_lifecycle.goose";
const CHECKPOINT: &str = "v1_checkpoint_lz4_catalog.goose";
const UNKNOWN_VERSION: &str = "v99_unknown_version.goose";
const UNKNOWN_INCOMPAT: &str = "v1_unknown_incompat.goose";
const UNKNOWN_RO_COMPAT: &str = "v1_unknown_ro_compat.goose";
const UNKNOWN_PGI1_INCOMPAT: &str = "v1_unknown_pgi1_incompat.goose";
/// Root feature bit that no v1 reader understands.
const UNKNOWN_FEATURE_BIT: u64 = 1 << 62;
/// `PGI1` incompatible flag that no v1 reader understands.
const UNKNOWN_PGI1_FLAG: u16 = 1 << 15;
const ENCODINGS_PAGE_ROWS: usize = 128;
const CHECKPOINT_BASE_STRIPES: usize = 560;

fn fixture_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/goose_compat")
}

fn fixture(name: &str) -> PathBuf {
    fixture_dir().join(name)
}

fn open(path: &Path) -> GooseDb {
    GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap()
}

fn rows_of(batch: &RowVector) -> Vec<String> {
    (0..batch.num_rows)
        .map(|row| format!("{:?}", batch.get_row(row)))
        .collect()
}

/// Every row of `table` as `Debug` text, which compares NaN payloads and `-0.0` exactly.
fn table_rows(db: &GooseDb, table: &str) -> Vec<String> {
    let source = db.open_table(table, Some(table)).unwrap();
    let (morsels, _) = source.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
    morsels
        .iter()
        .flat_map(|morsel| source.read_morsel(morsel, READ_BATCH_ROWS).unwrap())
        .flat_map(|batch| rows_of(&batch.compact()))
        .collect()
}

fn batch_of(schema: &Schema, columns: Vec<Vec<ScalarValue>>) -> RowVector {
    let vectors = schema
        .fields
        .iter()
        .zip(columns)
        .map(|(field, values)| Arc::new(Vector::from_scalars(&field.data_type, &values).unwrap()))
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

fn column_options(columns: &[(&str, Option<&str>, Option<&str>)]) -> GooseWriteOptions {
    GooseWriteOptions {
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
    }
}

/// A column chunk with its decoded `PGI1` index. Reading verifies the page index, every page and
/// every sidecar against their CRC32 checksums.
struct Chunk {
    meta: ColumnChunkMeta,
    index_bytes: Vec<u8>,
    pages: Vec<PageEntry>,
}

impl Chunk {
    fn page_kinds(&self) -> BTreeSet<(u8, u8)> {
        self.pages
            .iter()
            .map(|page| (page.encoding as u8, page.codec as u8))
            .collect()
    }

    fn pgi1_incompat_flags(&self) -> u16 {
        u16::from_le_bytes([self.index_bytes[8], self.index_bytes[9]])
    }
}

fn chunks(path: &Path, db: &GooseDb, table: &str, stripe: usize) -> Vec<Chunk> {
    let bytes = std::fs::read(path).unwrap();
    let span_bytes = |span: &BlockSpan| {
        let start = span.offset as usize;
        let raw = bytes[start..start + span.compressed_len as usize].to_vec();
        span.verify(&raw).unwrap();
        raw
    };
    let sv = db.catalog.table(table).unwrap().stripe(stripe).unwrap();
    (0..sv.num_columns())
        .map(|col| {
            let meta = sv.column(col).unwrap().to_owned_meta().unwrap();
            let paged = &meta.paged;
            for sidecar in [paged.dict, paged.fsst, paged.zstd_dict].iter().flatten() {
                span_bytes(sidecar);
            }
            let index_bytes = span_bytes(&paged.page_index);
            assert_eq!(&index_bytes[..4], PAGE_INDEX_MAGIC);
            let pages = PageIndex::decode(&index_bytes, paged.page_count, paged.data_len)
                .unwrap()
                .pages;
            for page in &pages {
                let start = (paged.data_offset + u64::from(page.rel_offset)) as usize;
                let stored = &bytes[start..start + page.compressed_len as usize];
                assert_eq!(crc32fast::hash(stored), page.crc32, "{table} column {col}");
            }
            Chunk {
                meta,
                index_bytes,
                pages,
            }
        })
        .collect()
}

fn kinds(pairs: &[(PageEncoding, PageCodec)]) -> BTreeSet<(u8, u8)> {
    pairs.iter().map(|&(e, c)| (e as u8, c as u8)).collect()
}

/// Asserts the root of a freshly committed v1 file with no feature bits.
fn assert_plain_v1_root(db: &GooseDb, generation: u64, catalog_codec: u8, depth: usize) {
    assert_eq!(db.root.version, 1);
    assert_eq!(db.root.generation, generation);
    assert_eq!(db.root.catalog_codec, catalog_codec);
    assert_eq!(db.root.incompat_features, 0);
    assert_eq!(db.root.ro_compat_features, 0);
    assert_eq!(db.root.committed_len, db.file_len);
    assert_eq!(db.chain.depth, depth);
}

// =============================================================================
// v1_all_types.goose
// =============================================================================

fn all_types_schema() -> Schema {
    let field = |name: &str, ty: DataType| Field::new(name, ty, true);
    Schema::new(vec![
        field("n", DataType::Null),
        field("b", DataType::Boolean),
        field("i8", DataType::Int8),
        field("i16", DataType::Int16),
        field("i32", DataType::Int32),
        field("i64", DataType::Int64),
        field("u8", DataType::UInt8),
        field("u16", DataType::UInt16),
        field("u32", DataType::UInt32),
        field("u64", DataType::UInt64),
        field("f32", DataType::Float32),
        field("f64", DataType::Float64),
        field("date", DataType::Date32),
        field("ts", DataType::TimestampMicros),
        field("ts_wide", DataType::TimestampMicros),
        field("dec12", DataType::Decimal(12, 2)),
        field("dec38", DataType::Decimal(38, 4)),
        field("s", DataType::Utf8),
        field("bin", DataType::Binary),
        field("var", DataType::Variant),
        field("sparse", DataType::Int64),
    ])
}

fn all_types_batch() -> RowVector {
    const ROWS: i64 = 256;
    let schema = all_types_schema();
    let null = |ty: DataType| ScalarValue::Null(ty);
    let column = |ty: DataType, value: &dyn Fn(i64) -> Option<ScalarValue>| -> Vec<ScalarValue> {
        (0..ROWS)
            .map(|r| value(r).unwrap_or_else(|| null(ty.clone())))
            .collect()
    };
    let text = |r: i64| match r % 4 {
        0 => Some(format!("s{r}")),
        1 => Some(format!("heap-string-{r:08}")),
        2 => Some(format!(
            "{}-{r}",
            "long-string-over-sixty-four-bytes-".repeat(3)
        )),
        _ => None,
    };
    let columns = vec![
        column(DataType::Null, &|_| None),
        column(DataType::Boolean, &|r| {
            (r % 3 != 0).then_some(ScalarValue::Boolean(r % 2 == 0))
        }),
        column(DataType::Int8, &|r| {
            (r % 17 != 0).then_some(ScalarValue::Int8(match r {
                1 => i8::MIN,
                2 => i8::MAX,
                _ => (r % 200 - 100) as i8,
            }))
        }),
        column(DataType::Int16, &|r| {
            Some(ScalarValue::Int16(match r {
                1 => i16::MIN,
                2 => i16::MAX,
                _ => (r * 97 - 9_000) as i16,
            }))
        }),
        column(DataType::Int32, &|r| {
            Some(ScalarValue::Int32(match r {
                1 => i32::MIN,
                2 => i32::MAX,
                _ => (r * 1_000_003 - 7) as i32,
            }))
        }),
        column(DataType::Int64, &|r| {
            (r % 13 != 0).then_some(ScalarValue::Int64(match r {
                1 => i64::MIN,
                2 => i64::MAX,
                _ => r * 1_000_000_007,
            }))
        }),
        column(DataType::UInt8, &|r| {
            Some(ScalarValue::UInt8(if r == 1 { u8::MAX } else { r as u8 }))
        }),
        column(DataType::UInt16, &|r| {
            Some(ScalarValue::UInt16(if r == 1 {
                u16::MAX
            } else {
                (r * 251) as u16
            }))
        }),
        column(DataType::UInt32, &|r| {
            Some(ScalarValue::UInt32(if r == 1 {
                u32::MAX
            } else {
                (r * 16_777_259) as u32
            }))
        }),
        column(DataType::UInt64, &|r| {
            (r % 7 != 0).then_some(ScalarValue::UInt64(match r {
                1 => u64::MAX,
                2 => 1 << 63,
                _ => r as u64 * 3_000_000_019,
            }))
        }),
        column(DataType::Float32, &|r| {
            Some(ScalarValue::Float32(match r {
                0 => f32::NAN,
                1 => -0.0,
                2 => f32::NEG_INFINITY,
                _ => r as f32 * 0.5,
            }))
        }),
        column(DataType::Float64, &|r| {
            (r % 19 != 0).then_some(ScalarValue::Float64(match r {
                3 => f64::from_bits(0x7ff8_0000_0000_0003),
                4 => -0.0,
                5 => f64::INFINITY,
                _ => r as f64 * 1.25,
            }))
        }),
        column(DataType::Date32, &|r| {
            Some(ScalarValue::Date32(-719_162 + r as i32 * 11_449))
        }),
        column(DataType::TimestampMicros, &|r| {
            (r % 23 != 0).then_some(ScalarValue::TimestampMicros(
                1_700_000_000_000_000 + r * 1_000_003,
            ))
        }),
        // 0001-01-01 and 9999-12-31T23:59:59: outside the i64 nanosecond range.
        column(DataType::TimestampMicros, &|r| {
            (r % 5 != 0).then_some(ScalarValue::TimestampMicros(if r % 2 == 0 {
                -62_135_596_800_000_000
            } else {
                253_402_300_799_000_000
            }))
        }),
        column(DataType::Decimal(12, 2), &|r| {
            (r % 11 != 0).then_some(ScalarValue::Decimal128(
                match r {
                    1 => -999_999_999_999,
                    2 => 999_999_999_999,
                    _ => i128::from(r) * 3_141_592 - 400_000_000,
                },
                12,
                2,
            ))
        }),
        column(DataType::Decimal(38, 4), &|r| {
            let big = 10i128.pow(37);
            Some(ScalarValue::Decimal128(
                if r % 2 == 0 {
                    big + i128::from(r)
                } else {
                    -big - i128::from(r)
                },
                38,
                4,
            ))
        }),
        column(DataType::Utf8, &|r| text(r).map(ScalarValue::Utf8)),
        column(DataType::Binary, &|r| {
            text(r + 1).map(|s| ScalarValue::Binary(s.into_bytes()))
        }),
        column(DataType::Variant, &|r| {
            (r % 11 != 0).then(|| {
                let json = format!(r#"{{"r":{r},"tag":"t{}","xs":[1,null,{r}]}}"#, r % 3);
                ScalarValue::Variant(goose_ir::variant::parse_json(&json).unwrap())
            })
        }),
        // The first page holds only NULLs.
        column(DataType::Int64, &|r| {
            (r >= ENCODINGS_PAGE_ROWS as i64).then_some(ScalarValue::Int64(r * 3))
        }),
    ];
    batch_of(&schema, columns)
}

fn write_all_types(path: &Path) -> Result<(), IoError> {
    let mut writer = GooseFileWriter::create(path)?;
    let options = GooseWriteOptions {
        page_rows: Some(ENCODINGS_PAGE_ROWS),
        ..GooseWriteOptions::default()
    };
    let mut table = writer.begin_table("all_types", &all_types_schema(), options, &[])?;
    table.write_batch(&all_types_batch())?;
    table.finish()?;
    writer.finish()?;
    Ok(())
}

fn check_all_types(path: &Path) {
    let db = open(path);
    assert_plain_v1_root(&db, 1, CATALOG_CODEC_NONE, 0);
    let source = db.open_table("all_types", Some("all_types")).unwrap();
    assert_eq!(source.schema(), &all_types_schema());
    assert_eq!(table_rows(&db, "all_types"), rows_of(&all_types_batch()));
    let chunks = chunks(path, &db, "all_types", 0);
    let physical: Vec<fb::PhysicalType> =
        chunks.iter().map(|c| c.meta.paged.physical_type).collect();
    use fb::PhysicalType as P;
    assert_eq!(
        physical,
        [
            P::Null,
            P::Boolean,
            P::Int64,
            P::Int64,
            P::Int64,
            P::Int64,
            P::Int64,
            P::Int64,
            P::Int64,
            P::UInt64,
            P::Float64,
            P::Float64,
            P::Int64,
            P::Int64,
            P::Int64,
            P::Int64,
            P::Int128,
            P::Binary,
            P::Binary,
            P::Binary,
            P::Int64,
        ]
    );
    let field = |name: &str| all_types_schema().index_of(name).unwrap();
    for name in ["n", "ts_wide", "var"] {
        let chunk = &chunks[field(name)];
        assert!(
            chunk
                .pages
                .iter()
                .all(|p| p.encoding == PageEncoding::Frame),
            "{name}"
        );
        assert!(
            chunk.meta.min.is_none() && chunk.meta.max.is_none(),
            "{name}"
        );
    }
    for name in ["f32", "f64"] {
        assert!(
            chunks[field(name)].meta.min.is_none(),
            "NaN leaves {name} without bounds"
        );
    }
    assert_eq!(
        chunks[field("ts")].meta.min,
        Some(ScalarValue::TimestampMicros(
            1_700_000_000_000_000 + 1_000_003
        ))
    );
    let sparse = &chunks[field("sparse")];
    assert_eq!(sparse.pages[0].encoding, PageEncoding::Constant);
    assert_eq!(sparse.pages[0].null_count, sparse.pages[0].num_rows);
    assert_eq!(sparse.meta.null_count, ENCODINGS_PAGE_ROWS as u64);
    assert!(chunks.iter().all(|c| c.pages.len() == 2));
}

// =============================================================================
// v1_encodings_codecs.goose
// =============================================================================

const SYLLABLES: [&str; 24] = [
    "ka", "zu", "mur", "tel", "vin", "qua", "ber", "lo", "sim", "dra", "fen", "gor", "hul", "jex",
    "nar", "pim", "ros", "sul", "tam", "vex", "wol", "yar", "zim", "bop",
];
const ZSTD_DICTIONARY: &[u8] = b"goose compressed page dictionary row payload ";

fn encodings_schema() -> Schema {
    let field = |name: &str, ty: DataType| Field::new(name, ty, true);
    Schema::new(vec![
        field("constant", DataType::Int64),
        field("plain", DataType::Int64),
        field("for_lz4", DataType::Int64),
        field("delta_zstd", DataType::Int64),
        field("rle_snappy", DataType::Int64),
        field("dict", DataType::Utf8),
        field("fsst", DataType::Utf8),
        field("bss_f64", DataType::Float64),
        field("bss_dec38", DataType::Decimal(38, 4)),
        field("frame_lz4", DataType::Int64),
        field("zstd_dict", DataType::Utf8),
    ])
}

fn encodings_options() -> GooseWriteOptions {
    GooseWriteOptions {
        page_rows: Some(ENCODINGS_PAGE_ROWS),
        ..column_options(&[
            ("constant", Some("plain"), None),
            ("plain", Some("plain"), Some("none")),
            ("for_lz4", Some("for"), Some("lz4")),
            ("delta_zstd", Some("delta"), Some("zstd")),
            ("rle_snappy", Some("rle"), Some("snappy")),
            ("dict", Some("dictionary"), None),
            ("bss_f64", Some("byte_stream_split"), None),
            ("bss_dec38", Some("byte_stream_split"), Some("zstd(9)")),
            ("frame_lz4", Some("frame"), Some("lz4")),
        ])
    }
}

fn zstd_dict_rows() -> Vec<Option<String>> {
    (0..512)
        .map(|r| (r % 9 != 0).then(|| format!("goose compressed page dictionary row {r}")))
        .collect()
}

fn encodings_batch() -> RowVector {
    let rows = 0..512i64;
    let ints = |f: &dyn Fn(i64) -> i64| -> Vec<ScalarValue> {
        rows.clone().map(|r| ScalarValue::Int64(f(r))).collect()
    };
    let mut state = 0x2545_f491_4f6c_dd1du64;
    let fsst = rows
        .clone()
        .map(|_| {
            let word: String = (0..14)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    SYLLABLES[(state % SYLLABLES.len() as u64) as usize]
                })
                .collect();
            ScalarValue::Utf8(word)
        })
        .collect();
    let columns = vec![
        ints(&|_| 42),
        ints(&|r| r * r - 7),
        ints(&|r| 1_000_000 + (r % 8) * 4_096),
        // Running sum of `r % 16`, so deltas repeat with period 16.
        ints(&|r| (r / 16) * 120 + (r % 16) * (r % 16 + 1) / 2),
        ints(&|r| (r / 3) % 5),
        rows.clone()
            .map(|r| ScalarValue::Utf8(["AIR", "RAIL", "SHIP", "TRUCK"][(r % 4) as usize].into()))
            .collect(),
        fsst,
        rows.clone()
            .map(|r| ScalarValue::Float64(1_000.0 + r as f64 * 0.25))
            .collect(),
        rows.clone()
            .map(|r| ScalarValue::Decimal128(10i128.pow(30) + i128::from(r) * 7, 38, 4))
            .collect(),
        ints(&|r| r * 3),
        zstd_dict_rows()
            .into_iter()
            .map(|row| row.map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8))
            .collect(),
    ];
    batch_of(&encodings_schema(), columns)
}

/// Writes one stripe whose last column uses `ZstdDict` pages, which the automatic writer never
/// selects, and every other column through the regular column writer.
fn write_encodings(path: &Path) -> Result<(), IoError> {
    let schema = encodings_schema();
    let options = encodings_options();
    let _lock = lock_sink_target(path)?;
    write_table_local_locked(
        path,
        "encodings",
        &schema,
        SinkWriteMode::Overwrite,
        Some(&options),
        |file, target| {
            let batch = encodings_batch();
            let auto = Schema::new(schema.fields[..schema.len() - 1].to_vec());
            let auto_batch = RowVector::new(
                Arc::new(auto.clone()),
                batch.columns[..schema.len() - 1].to_vec(),
            )
            .map_err(IoError::from_vector)?;
            let (mut stripe, mut hlls) =
                write_stripe(file, &auto, &auto_batch, &target.prepare_options(&schema)?)?;
            let rows = zstd_dict_rows();
            let rows: Vec<Option<&str>> = rows.iter().map(Option::as_deref).collect();
            let column =
                write_zstd_dict_utf8_column(file, &rows, ZSTD_DICTIONARY, ENCODINGS_PAGE_ROWS)?;
            stripe.columns.push(ColumnChunkMeta {
                uncompressed_len: column.uncompressed_len,
                logical_bytes: column.logical_bytes,
                null_count: column.null_count,
                distinct_count: column.distinct_count,
                min: column.min,
                max: column.max,
                paged: column.meta,
                metadata: BTreeMap::new(),
            });
            hlls.push(None);
            target.push_stripe_and_hlls(stripe, &hlls)
        },
    )
}

fn check_encodings(path: &Path) {
    use PageCodec as C;
    use PageEncoding as E;
    let db = open(path);
    assert_plain_v1_root(&db, 1, CATALOG_CODEC_NONE, 0);
    assert_eq!(
        db.catalog.table("encodings").unwrap().loc.options.page_rows,
        Some(ENCODINGS_PAGE_ROWS)
    );
    assert_eq!(table_rows(&db, "encodings"), rows_of(&encodings_batch()));
    let chunks = chunks(path, &db, "encodings", 0);
    let expected = [
        ("constant", kinds(&[(E::Constant, C::None)])),
        ("plain", kinds(&[(E::Plain, C::None)])),
        ("for_lz4", kinds(&[(E::ForBitPack, C::Lz4)])),
        ("delta_zstd", kinds(&[(E::DeltaBitPack, C::Zstd)])),
        ("rle_snappy", kinds(&[(E::Rle, C::Snappy)])),
        ("dict", kinds(&[(E::DictBitPack, C::None)])),
        ("fsst", kinds(&[(E::Fsst, C::None)])),
        ("bss_f64", kinds(&[(E::ByteStreamSplit, C::Lz4)])),
        ("bss_dec38", kinds(&[(E::ByteStreamSplit, C::Zstd)])),
        ("frame_lz4", kinds(&[(E::Frame, C::Lz4)])),
        ("zstd_dict", kinds(&[(E::Plain, C::ZstdDict)])),
    ];
    for ((name, kinds), chunk) in expected.iter().zip(&chunks) {
        assert_eq!(chunk.pages.len(), 4, "{name}");
        assert_eq!(&chunk.page_kinds(), kinds, "{name}");
        let paged = &chunk.meta.paged;
        assert_eq!(paged.dict.is_some(), *name == "dict", "{name}");
        assert_eq!(paged.fsst.is_some(), *name == "fsst", "{name}");
        assert_eq!(paged.zstd_dict.is_some(), *name == "zstd_dict", "{name}");
        assert_eq!(chunk.pgi1_incompat_flags(), 0, "{name}");
    }
    let frame = &chunks[encodings_schema().index_of("frame_lz4").unwrap()];
    assert_eq!(frame.meta.min, Some(ScalarValue::Int64(0)));
    assert_eq!(frame.meta.max, Some(ScalarValue::Int64(511 * 3)));
    let dec = &chunks[encodings_schema().index_of("bss_dec38").unwrap()];
    assert_eq!(dec.meta.paged.physical_type, fb::PhysicalType::Int128);
}

// =============================================================================
// v1_sub_blocks.goose
// =============================================================================

const BLOB_ROWS: usize = 4;
const BLOB_BYTES: usize = 384 << 10;

fn sub_blocks_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("blob", DataType::Binary, true),
    ])
}

fn sub_blocks_batch() -> RowVector {
    let blobs = (0..BLOB_ROWS)
        .map(|r| {
            ScalarValue::Binary(
                (0..BLOB_BYTES)
                    .map(|i| ((i % 251) as u8).wrapping_add(r as u8))
                    .collect(),
            )
        })
        .collect();
    let ids = (0..BLOB_ROWS as i64).map(ScalarValue::Int64).collect();
    batch_of(&sub_blocks_schema(), vec![ids, blobs])
}

fn write_sub_blocks(path: &Path) -> Result<(), IoError> {
    GooseDb::append_batches(path, "blobs", &sub_blocks_schema(), &[sub_blocks_batch()])
}

fn check_sub_blocks(path: &Path) {
    let db = open(path);
    assert_plain_v1_root(&db, 1, CATALOG_CODEC_NONE, 0);
    assert_eq!(table_rows(&db, "blobs"), rows_of(&sub_blocks_batch()));
    let chunks = chunks(path, &db, "blobs", 0);
    let blob = &chunks[1];
    assert_eq!(
        blob.pgi1_incompat_flags(),
        1,
        "PAGE_INDEX_INCOMPAT_SUB_BLOCKS"
    );
    assert_eq!(chunks[0].pgi1_incompat_flags(), 0);
    let [page] = blob.pages.as_slice() else {
        panic!("one page expected");
    };
    assert_eq!(page.encoding, PageEncoding::SubBlocks);
    assert_eq!(page.codec, PageCodec::None);
    assert_eq!(page.sub_blocks.len(), 2);
    for sub_block in &page.sub_blocks {
        assert_eq!(sub_block.num_rows, 2);
        assert_eq!(sub_block.codec, PageCodec::Lz4);
        assert!(sub_block.uncompressed_len as usize <= MAX_PAGE_SUB_BLOCK_BYTES);
    }
    assert_eq!(
        page.sub_blocks
            .iter()
            .map(|s| s.compressed_len)
            .sum::<u32>(),
        page.compressed_len
    );
}

// =============================================================================
// v1_catalog_lifecycle.goose
// =============================================================================

fn events_schema() -> Schema {
    Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("city", DataType::Utf8, true),
        Field::new("ts", DataType::TimestampMicros, true),
    ])
}

fn events_batch(start: i64, rows: i64) -> RowVector {
    let range = start..start + rows;
    batch_of(
        &events_schema(),
        vec![
            range.clone().map(ScalarValue::Int64).collect(),
            range
                .clone()
                .map(|k| {
                    if k % 10 == 0 {
                        ScalarValue::Null(DataType::Utf8)
                    } else {
                        ScalarValue::Utf8(["Oslo", "Lima", "Pune"][(k % 3) as usize].into())
                    }
                })
                .collect(),
            range
                .map(|k| ScalarValue::TimestampMicros(1_600_000_000_000_000 + k * 60_000_000))
                .collect(),
        ],
    )
}

const LIFECYCLE_APPENDS: i64 = 3;

fn write_lifecycle(path: &Path) -> Result<(), IoError> {
    let mut writer = GooseFileWriter::create(path)?;
    let empty = Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Utf8, true),
    ]);
    writer
        .begin_table("empty", &empty, GooseWriteOptions::default(), &[])?
        .finish()?;
    let options = GooseWriteOptions {
        stripe_rows: Some(64),
        ..GooseWriteOptions::default()
    };
    let sort_keys = [GooseSortKey::asc("k")];
    let mut events = writer.begin_table("events", &events_schema(), options, &sort_keys)?;
    events.write_batch(&events_batch(0, 256))?;
    events.finish()?;
    writer.finish()?;
    for append in 0..LIFECYCLE_APPENDS {
        let batch = events_batch(256 + append * 64, 64);
        GooseDb::append_batches(path, "events", &events_schema(), &[batch])?;
    }
    Ok(())
}

fn check_lifecycle(path: &Path) {
    let db = open(path);
    assert_plain_v1_root(&db, 1 + LIFECYCLE_APPENDS as u64, CATALOG_CODEC_NONE, 3);
    assert_eq!(
        db.tables()
            .unwrap()
            .into_iter()
            .map(|(name, _)| name)
            .collect::<Vec<_>>(),
        ["empty", "events"]
    );
    let empty = db.catalog.table("empty").unwrap();
    assert_eq!((empty.num_stripes(), empty.loc.total_rows), (0, 0));
    assert!(table_rows(&db, "empty").is_empty());

    let events = db.catalog.table("events").unwrap();
    assert_eq!(events.num_stripes(), 7);
    assert_eq!(events.loc.total_rows, 448);
    assert_eq!(events.loc.options.stripe_rows, Some(64));
    assert_eq!(
        db.table_sort_keys("events"),
        Some(vec![GooseSortKey::asc("k")])
    );
    let summary = &events.loc.column_summaries[0];
    assert_eq!(summary.hll.as_ref().unwrap().regs.len(), 1024);
    assert_eq!(summary.min, Some(ScalarValue::Int64(0)));
    assert_eq!(summary.max, Some(ScalarValue::Int64(447)));
    assert_eq!(events.loc.column_summaries[1].null_count, 45);
    let source = db.open_table("events", Some("events")).unwrap();
    let ndv = source.distinct_estimate("k").unwrap().costing_value();
    assert!((400..=500).contains(&ndv), "HLL estimate {ndv}");
    assert_eq!(table_rows(&db, "events"), rows_of(&events_batch(0, 448)));
}

// =============================================================================
// v1_checkpoint_lz4_catalog.goose
// =============================================================================

fn ticks(start: i64, rows: i64) -> RowVector {
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    batch_of(
        &schema,
        vec![(start..start + rows).map(ScalarValue::Int64).collect()],
    )
}

/// A snapshot catalog above 64 KiB, then enough single-row appends to fill the delta chain and
/// force a checkpoint that rewrites the full catalog with LZ4.
fn write_checkpoint(path: &Path) -> Result<(), IoError> {
    let mut writer = GooseFileWriter::create(path)?;
    let options = GooseWriteOptions {
        stripe_rows: Some(1),
        ..GooseWriteOptions::default()
    };
    let base = ticks(0, CHECKPOINT_BASE_STRIPES as i64);
    let mut table = writer.begin_table("ticks", &base.schema, options, &[])?;
    table.write_batch(&base)?;
    table.finish()?;
    writer.finish()?;
    for append in 0..=catalog::MAX_CATALOG_DELTA_CHAIN {
        let batch = ticks((CHECKPOINT_BASE_STRIPES + append) as i64, 1);
        GooseDb::append_batches(path, "ticks", &batch.schema.clone(), &[batch])?;
    }
    Ok(())
}

fn check_checkpoint(path: &Path) {
    let db = open(path);
    let generation = 2 + catalog::MAX_CATALOG_DELTA_CHAIN as u64;
    assert_plain_v1_root(&db, generation, CATALOG_CODEC_LZ4, 0);
    assert!(db.root.uncompressed_len > 64 << 10);
    assert!(db.root.compressed_len * 100 <= db.root.uncompressed_len * 85);
    let rows = CHECKPOINT_BASE_STRIPES + catalog::MAX_CATALOG_DELTA_CHAIN + 1;
    assert_eq!(db.catalog.table("ticks").unwrap().num_stripes(), rows);
    assert_eq!(table_rows(&db, "ticks"), rows_of(&ticks(0, rows as i64)));
}

// =============================================================================
// Negative forward-compatibility fixtures
// =============================================================================

fn small_table() -> RowVector {
    ticks(10, 3)
}

fn write_small(path: &Path) -> Result<GooseDb, IoError> {
    let batch = small_table();
    GooseDb::append_batches(path, "t", &batch.schema.clone(), &[batch])?;
    Ok(open(path))
}

/// Rewrites the generation-1 root in slot 0 and in the footer.
fn rewrite_root(path: &Path, root: Root) -> Result<(), IoError> {
    let mut raw = std::fs::read(path).map_err(io_error)?;
    let slot = root.slot() as usize;
    let footer = (root.committed_len - ROOT_BYTES as u64) as usize;
    raw[slot..slot + ROOT_BYTES].copy_from_slice(&root.encode(HEADER));
    raw[footer..footer + ROOT_BYTES].copy_from_slice(&root.encode(FOOTER));
    std::fs::write(path, raw).map_err(io_error)?;
    Ok(())
}

fn write_unknown_version(path: &Path) -> Result<(), IoError> {
    let db = write_small(path)?;
    rewrite_root(
        path,
        Root {
            version: 99,
            ..db.root
        },
    )
}

/// Generation 1 stays valid in slot 0; generation 2 in slot 1 sets an unknown incompatible bit.
fn write_unknown_incompat(path: &Path) -> Result<(), IoError> {
    let db = write_small(path)?;
    let next = Root {
        generation: db.root.generation + 1,
        incompat_features: UNKNOWN_FEATURE_BIT,
        ..db.root
    };
    let mut raw = std::fs::read(path).map_err(io_error)?;
    let slot = next.slot() as usize;
    raw[slot..slot + ROOT_BYTES].copy_from_slice(&next.encode(HEADER));
    std::fs::write(path, raw).map_err(io_error)?;
    Ok(())
}

fn write_unknown_ro_compat(path: &Path) -> Result<(), IoError> {
    let db = write_small(path)?;
    rewrite_root(
        path,
        Root {
            ro_compat_features: UNKNOWN_FEATURE_BIT,
            ..db.root
        },
    )
}

/// Writes the stripe through a buffer so the column's `PGI1` header can carry an unknown
/// incompatible flag under a valid page-index checksum.
fn write_unknown_pgi1_incompat(path: &Path) -> Result<(), IoError> {
    let batch = small_table();
    let schema = batch.schema.as_ref().clone();
    let _lock = lock_sink_target(path)?;
    write_table_local_locked(
        path,
        "t",
        &schema,
        SinkWriteMode::Overwrite,
        None,
        |file, target| {
            let start = file.stream_position().map_err(io_error)?;
            let mut buffer = Cursor::new(vec![0; start as usize]);
            buffer.set_position(start);
            let (mut stripe, hlls) = write_stripe(
                &mut buffer,
                &schema,
                &batch,
                &target.prepare_options(&schema)?,
            )?;
            let mut bytes = buffer.into_inner();
            let span = &mut stripe.columns[0].paged.page_index;
            let header = span.offset as usize;
            let flags = u16::from_le_bytes([bytes[header + 8], bytes[header + 9]]);
            bytes[header + 8..header + 10]
                .copy_from_slice(&(flags | UNKNOWN_PGI1_FLAG).to_le_bytes());
            span.crc32 = crc32fast::hash(&bytes[header..header + span.compressed_len as usize]);
            file.write_all(&bytes[start as usize..]).map_err(io_error)?;
            target.push_stripe_and_hlls(stripe, &hlls)
        },
    )
}

fn check_unknown_version(path: &Path) {
    let err = GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default())
        .err()
        .expect("version 99 must be rejected");
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(
        err.message.contains("Unsupported Goose format version 99"),
        "{}",
        err.message
    );
}

fn check_unknown_incompat(path: &Path) {
    let raw = std::fs::read(path).unwrap();
    let slot0: &[u8; ROOT_BYTES] = raw[..ROOT_BYTES].try_into().unwrap();
    let RootDecode::Valid(gen1) = Root::decode_checked(slot0, HEADER, raw.len() as u64) else {
        panic!("slot 0 holds a valid generation 1");
    };
    assert_eq!(gen1.generation, 1);
    let err = GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default())
        .err()
        .expect("an unknown incompatible feature must fail without rolling back");
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(
        err.message
            .contains("Unsupported Goose incompatible feature flags 0x4000000000000000"),
        "{}",
        err.message
    );
}

fn check_unknown_ro_compat(path: &Path) {
    let db = open(path);
    assert_eq!(db.root.ro_compat_features, UNKNOWN_FEATURE_BIT);
    assert_eq!(table_rows(&db, "t"), rows_of(&small_table()));
    let dir = TempDir::new();
    let copy = dir.0.join("ro_compat.goose");
    std::fs::copy(path, &copy).unwrap();
    let batch = small_table();
    let err = GooseDb::append_batches(&copy, "t", &batch.schema.clone(), &[batch])
        .expect_err("writes to a file with unknown read-only-compatible features fail");
    assert_eq!(err.code, ErrorCode::InvalidSql);
    assert!(
        err.message.contains("read-only-compatible"),
        "{}",
        err.message
    );
    assert_eq!(std::fs::read(&copy).unwrap(), std::fs::read(path).unwrap());
}

fn check_unknown_pgi1_incompat(path: &Path) {
    let db = open(path);
    assert_plain_v1_root(&db, 1, CATALOG_CODEC_NONE, 0);
    let source = db.open_table("t", Some("t")).unwrap();
    let (morsels, _) = source.plan_morsels(None, &[], READ_BATCH_ROWS).unwrap();
    let err = source
        .read_morsel(&morsels[0], READ_BATCH_ROWS)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(
        err.message
            .contains("Unsupported Goose page index incompatible flags 0x8000"),
        "{}",
        err.message
    );
}

// =============================================================================
// Corpus
// =============================================================================

type Writer = fn(&Path) -> Result<(), IoError>;
type Check = fn(&Path);

const CORPUS: [(&str, Writer, Check); 9] = [
    (ALL_TYPES, write_all_types, check_all_types),
    (ENCODINGS, write_encodings, check_encodings),
    (SUB_BLOCKS, write_sub_blocks, check_sub_blocks),
    (LIFECYCLE, write_lifecycle, check_lifecycle),
    (CHECKPOINT, write_checkpoint, check_checkpoint),
    (
        UNKNOWN_VERSION,
        write_unknown_version,
        check_unknown_version,
    ),
    (
        UNKNOWN_INCOMPAT,
        write_unknown_incompat,
        check_unknown_incompat,
    ),
    (
        UNKNOWN_RO_COMPAT,
        write_unknown_ro_compat,
        check_unknown_ro_compat,
    ),
    (
        UNKNOWN_PGI1_INCOMPAT,
        write_unknown_pgi1_incompat,
        check_unknown_pgi1_incompat,
    ),
];

/// Writes every fixture into `dir`, replacing files of the same name.
fn write_corpus(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    for (name, write, _) in CORPUS {
        let path = dir.join(name);
        let _ = std::fs::remove_file(&path);
        write(&path).unwrap_or_else(|err| panic!("{name}: {err:?}"));
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "goose-compat-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn frozen_v1_fixtures_keep_their_layout_and_rows() {
    for (name, _, check) in CORPUS {
        let path = fixture(name);
        assert!(path.exists(), "missing frozen fixture {name}");
        check(&path);
    }
    let names: BTreeSet<String> = std::fs::read_dir(fixture_dir())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    let expected: BTreeSet<String> = CORPUS.iter().map(|(name, ..)| (*name).to_owned()).collect();
    assert_eq!(names, expected, "every fixture file has a check");
}

/// Writes the corpus to a temporary directory and checks it, or into the fixture directory when
/// `GOOSE_REGENERATE_COMPAT_CORPUS=1`. Regenerating replaces frozen bytes, so only use it for a
/// fixture that does not exist yet.
#[test]
fn compat_corpus_writer_produces_checked_fixtures() {
    let regenerate = GlobalContext::global().env_var(REGENERATE_ENV).as_deref() == Some("1");
    let temp = TempDir::new();
    let dir = if regenerate {
        fixture_dir()
    } else {
        temp.0.clone()
    };
    write_corpus(&dir);
    for (name, _, check) in CORPUS {
        check(&dir.join(name));
    }
}
