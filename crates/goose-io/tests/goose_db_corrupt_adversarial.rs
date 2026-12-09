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

//! Corrupt, truncated, bit-flipped and maliciously re-sealed `.goose` inputs.
//!
//! Every test writes valid multi-stripe `.goose` v1 files through the public writer, mutates
//! the bytes, and reads them back through the local-file reader and an in-memory
//! [`ObjectStore`]. A read must either fail with an error or return exactly the original rows.
//! It must never panic, hang or abort on an oversized allocation.
//!
//! Catalog mutations decompress the FlatBuffers catalog, overwrite fields in place, and re-seal
//! the catalog checksum and both root copies so the corruption reaches the stripe, page and
//! statistics decoders instead of stopping at the catalog checksum.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::time::Duration;

use bytes::Bytes;
use goose_io::credentials::StorageCredentials;
use goose_io::stage_scan::decode_stage_source;
use goose_io::BoxFuture;
use goose_io::GooseColumnWriteOptions;
use goose_io::GooseDb;
use goose_io::GooseFileWriter;
use goose_io::GooseSortKey;
use goose_io::GooseWriteOptions;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

/// Upper bound for one corrupted read. A decoder that loops on corrupt input trips this.
const CASE_DEADLINE: Duration = Duration::from_secs(120);
const ROOT_BYTES: usize = 80;
const DATA_START: usize = 2 * ROOT_BYTES;

// ---------------------------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------------------------

struct TestDir(PathBuf);

impl TestDir {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "goose-corrupt-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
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
        .map(|(field, values)| Arc::new(Vector::from_scalars(&field.data_type, values).unwrap()))
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

fn wide_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("run", DataType::Int64, true),
        Field::new("category", DataType::Utf8, true),
        Field::new("amount", DataType::Decimal(18, 3), true),
        Field::new("label", DataType::Utf8, true),
        Field::new("ratio", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new("day", DataType::Date32, true),
    ])
}

fn wide_rows(rows: usize) -> Vec<Vec<ScalarValue>> {
    let categories = ["alpha", "beta", "", "gamma-long-category-value"];
    let mut columns: Vec<Vec<ScalarValue>> = (0..8).map(|_| Vec::with_capacity(rows)).collect();
    for i in 0..rows {
        let n = i as i64;
        columns[0].push(ScalarValue::Int64(n));
        columns[1].push(if i % 11 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            // Long runs of repeated values for run-length encoding.
            ScalarValue::Int64(n / 64 - 5)
        });
        columns[2].push(if i % 7 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(categories[i % categories.len()].into())
        });
        columns[3].push(match i % 9 {
            0 => ScalarValue::Null(DataType::Decimal(18, 3)),
            1 => ScalarValue::Decimal128(999_999_999_999_999_999, 18, 3),
            2 => ScalarValue::Decimal128(-999_999_999_999_999_999, 18, 3),
            _ => ScalarValue::Decimal128(i128::from(n) * 1_001 - 7_777, 18, 3),
        });
        columns[4].push(if i % 13 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!(
                "label {i:05} 🦢 payload that is longer than inline"
            ))
        });
        columns[5].push(match i % 10 {
            0 => ScalarValue::Null(DataType::Float64),
            1 => ScalarValue::Float64(f64::NAN),
            2 => ScalarValue::Float64(-0.0),
            3 => ScalarValue::Float64(f64::INFINITY),
            4 => ScalarValue::Float64(f64::NEG_INFINITY),
            _ => ScalarValue::Float64(n as f64 / 8.0),
        });
        columns[6].push(if i % 5 == 0 {
            ScalarValue::Null(DataType::Boolean)
        } else {
            ScalarValue::Boolean(i % 3 == 0)
        });
        columns[7].push(if i % 17 == 0 {
            ScalarValue::Null(DataType::Date32)
        } else {
            ScalarValue::Date32(19_000 + (i % 400) as i32)
        });
    }
    columns
}

fn column_option(encoding: Option<&str>, compression: Option<&str>) -> GooseColumnWriteOptions {
    GooseColumnWriteOptions {
        encoding: encoding.map(str::to_owned),
        compression: compression.map(str::to_owned),
    }
}

/// Writes a two-table `.goose` file: a multi-stripe, multi-page table with explicit encodings
/// and a default-encoded sorted table.
fn write_multi_stripe_fixture(path: &Path, rows: usize) {
    let schema = wide_schema();
    let data = wide_rows(rows);
    let mut writer = GooseFileWriter::create(path).unwrap();
    let options = GooseWriteOptions {
        column_options: BTreeMap::from([
            ("run".into(), column_option(Some("rle"), None)),
            ("category".into(), column_option(Some("dictionary"), None)),
            ("amount".into(), column_option(Some("plain"), Some("lz4"))),
            ("label".into(), column_option(None, Some("zstd"))),
            (
                "ratio".into(),
                column_option(Some("byte_stream_split"), None),
            ),
        ]),
        stripe_rows: Some(rows / 3 + 1),
        page_rows: Some(128),
        ..GooseWriteOptions::default()
    };
    let mut table = writer.begin_table("events", &schema, options, &[]).unwrap();
    for chunk_start in (0..rows).step_by(250) {
        let end = (chunk_start + 250).min(rows);
        let chunk: Vec<Vec<ScalarValue>> = data
            .iter()
            .map(|column| column[chunk_start..end].to_vec())
            .collect();
        table.write_batch(&batch(&schema, &chunk)).unwrap();
    }
    assert_eq!(table.finish().unwrap(), rows as u64);

    let small_schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    let small_rows = 300;
    let small = batch(
        &small_schema,
        &[
            (0..small_rows).map(ScalarValue::Int64).collect(),
            (0..small_rows)
                .map(|i| {
                    if i % 4 == 0 {
                        ScalarValue::Null(DataType::Utf8)
                    } else {
                        ScalarValue::Utf8(format!("n{}", i % 6))
                    }
                })
                .collect(),
        ],
    );
    let mut table = writer
        .begin_table(
            "dims",
            &small_schema,
            GooseWriteOptions {
                stripe_rows: Some(100),
                ..GooseWriteOptions::default()
            },
            &[GooseSortKey::asc("id")],
        )
        .unwrap();
    table.write_batch(&small).unwrap();
    table.finish().unwrap();
    writer.finish().unwrap();
}

/// A valid multi-stripe file shared by the tests.
fn fixture() -> &'static Fixture {
    static FIXTURE: OnceLock<Fixture> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        let dir = TestDir::new("fixture");
        let path = dir.file("fixture.goose");
        write_multi_stripe_fixture(&path, 1_500);
        Fixture::new(std::fs::read(&path).unwrap())
    })
}

/// A valid file whose single stripe stores under 1 KiB of column data.
fn tiny_fixture() -> &'static Fixture {
    static FIXTURE: OnceLock<Fixture> = OnceLock::new();
    FIXTURE.get_or_init(|| {
        let dir = TestDir::new("tiny");
        let path = dir.file("tiny.goose");
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let data = batch(
            &schema,
            &[
                (1..=5).map(ScalarValue::Int64).collect(),
                vec![
                    ScalarValue::Utf8("a".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("".into()),
                    ScalarValue::Utf8("dd".into()),
                    ScalarValue::Utf8("a".into()),
                ],
            ],
        );
        let mut writer = GooseFileWriter::create(&path).unwrap();
        let mut table = writer
            .begin_table("tiny", &schema, GooseWriteOptions::default(), &[])
            .unwrap();
        table.write_batch(&data).unwrap();
        table.finish().unwrap();
        writer.finish().unwrap();
        let bytes = std::fs::read(&path).unwrap();
        // The stripe data fits in well under 1 KiB; the rest is the root slots, the catalog
        // with its column summaries, and the footer.
        let data_bytes = footer(&bytes).catalog_offset as usize - DATA_START;
        assert!(
            data_bytes <= 1024,
            "tiny fixture stores {data_bytes} data bytes"
        );
        assert!(
            bytes.len() <= 4096,
            "tiny fixture grew to {} bytes",
            bytes.len()
        );
        Fixture::new(bytes)
    })
}

struct Fixture {
    bytes: Arc<Vec<u8>>,
    /// Rows of every table read from the unmodified file, rendered for exact comparison.
    expected: Vec<String>,
}

impl Fixture {
    fn new(bytes: Vec<u8>) -> Self {
        let expected = match read_in_memory(&bytes) {
            Ok(rows) => rows,
            Err(error) => panic!("valid fixture failed to read: {error:?}"),
        };
        let local = TestDir::new("expected");
        let path = local.file("expected.goose");
        std::fs::write(&path, &bytes).unwrap();
        assert_eq!(read_local(&path, true).unwrap(), expected);
        assert!(!expected.is_empty());
        Self {
            bytes: Arc::new(bytes),
            expected,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Readers
// ---------------------------------------------------------------------------------------------

/// Minimal object store that serves immutable in-memory objects and rejects short reads.
struct MemoryStore {
    objects: Mutex<HashMap<String, Bytes>>,
}

impl MemoryStore {
    fn with(key: &str, bytes: &[u8]) -> Arc<Self> {
        Arc::new(Self {
            objects: Mutex::new(HashMap::from([(
                key.to_owned(),
                Bytes::copy_from_slice(bytes),
            )])),
        })
    }

    fn object(&self, key: &str) -> exn::Result<Bytes, IoError> {
        self.objects
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or_else(|| IoError::table_not_found(format!("missing object {key}")).into())
    }
}

impl ObjectStore for MemoryStore {
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move { Ok(self.object(key)?.len() as u64) })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let object = self.object(key)?;
            let start = usize::try_from(start).ok();
            match start.and_then(|s| Some(s..s.checked_add(len)?)) {
                Some(range) if range.end <= object.len() => Ok(object.slice(range)),
                _ => exn::bail!(IoError::transport(format!(
                    "range {start:?}+{len} outside object of {} bytes",
                    object.len()
                ))),
            }
        })
    }
}

fn render(batches: &[RowVector], out: &mut Vec<String>, table: &str) {
    for batch in batches {
        for row in batch.active_indices() {
            out.push(format!("{table}:{:?}", batch.get_row(row)));
        }
    }
}

/// Exercises every read entry point of every table: statistics, a full scan, a projected and
/// filtered scan, a streaming scan, and optionally a stage-scan round trip.
fn drain(db: &GooseDb, stage: bool) -> exn::Result<Vec<String>, IoError> {
    let mut out = Vec::new();
    let _ = db.storage_stats();
    let _ = db.page_index_bytes();
    for (name, schema) in db.tables()? {
        let _ = db.table_sort_keys(&name);
        let source = db.open_table(name.clone(), Some(&name))?;
        let _ = source.prepare_statistics();
        let _ = source.estimated_row_count();
        let _ = source.row_count_upper_bound();
        let _ = source.estimated_size_bytes();
        for field in &schema.fields {
            let _ = source.column_stats(&field.name);
            let _ = source.integer_bounds(&field.name);
            let _ = source.distinct_estimate(&field.name);
        }

        let (morsels, _) = source.plan_morsels(None, &[], 4_096)?;
        let mut rows = Vec::new();
        for morsel in &morsels {
            render(&source.read_morsel(morsel, 1_000)?, &mut rows, &name);
        }

        let filter = goose_ir::col("id").gt(Expr::Literal(ScalarValue::Int64(10)));
        let (morsels, _) = source.plan_morsels(Some(&[0]), std::slice::from_ref(&filter), 512)?;
        for morsel in &morsels {
            source.read_morsel(morsel, 97)?;
        }

        let (morsels, _) = source.plan_morsels(None, &[], 4_096)?;
        for morsel in &morsels {
            source.read_morsel_streaming(morsel, 333, 64 * 1024, &mut |_| Ok(true))?;
        }

        if stage {
            if let Some(payload) = source.encode_stage_source(&[])? {
                let remote = decode_stage_source(&name, &schema, &payload, Vec::new())?;
                let (morsels, _) = remote.plan_morsels(None, &[], 4_096)?;
                for morsel in &morsels {
                    remote.read_morsel(morsel, 1_000)?;
                }
            }
        }
        out.extend(rows);
    }
    Ok(out)
}

fn read_local(path: &Path, stage: bool) -> exn::Result<Vec<String>, IoError> {
    let db = GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default())?;
    drain(&db, stage)
}

fn read_in_memory(bytes: &[u8]) -> exn::Result<Vec<String>, IoError> {
    let key = "memory/corrupt.goose";
    let db = GooseDb::inspect_with_store(key, MemoryStore::with(key, bytes))?;
    drain(&db, false)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Path_ {
    Local,
    Memory,
}

#[derive(Debug)]
enum Outcome {
    Rows(Vec<String>),
    Error(ErrorCode, String),
    Panicked(String),
}

/// Reads `bytes` on a separate thread so that a panic or a hang is reported against the case
/// instead of taking down the whole test.
fn guarded_read(label: &str, bytes: Arc<Vec<u8>>, path: Path_, dir: &TestDir) -> Outcome {
    let file = match path {
        Path_::Local => {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let file = dir.file(&format!(
                "case-{}.goose",
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::write(&file, bytes.as_slice()).unwrap();
            Some(file)
        }
        Path_::Memory => None,
    };
    let (tx, rx) = mpsc::channel();
    let worker_file = file.clone();
    let handle = std::thread::Builder::new()
        .name(format!("corrupt-{label}"))
        .spawn(move || {
            let result = match &worker_file {
                Some(file) => read_local(file, true),
                None => read_in_memory(&bytes),
            };
            let _ = tx.send(result.map_err(|error| (error.code, error.message.clone())));
        })
        .unwrap();
    let outcome = match rx.recv_timeout(CASE_DEADLINE) {
        Ok(Ok(rows)) => Outcome::Rows(rows),
        Ok(Err((code, message))) => Outcome::Error(code, message),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            let payload = handle.join().err();
            let message = payload
                .as_ref()
                .and_then(|p| {
                    p.downcast_ref::<String>()
                        .cloned()
                        .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                })
                .unwrap_or_else(|| "non-string panic payload".into());
            if let Some(file) = &file {
                let _ = std::fs::remove_file(file);
            }
            return Outcome::Panicked(message);
        }
        Err(mpsc::RecvTimeoutError::Timeout) => {
            panic!("{label} ({path:?}): read did not finish within {CASE_DEADLINE:?}")
        }
    };
    handle.join().unwrap();
    if let Some(file) = &file {
        let _ = std::fs::remove_file(file);
    }
    outcome
}

/// What a corrupted read is allowed to produce.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expect {
    /// The corruption must be detected.
    Error,
    /// The read may fail, or it may succeed only with exactly the original rows.
    ErrorOrOriginal,
    /// The read may fail or succeed with any rows, but must not panic, hang or abort.
    NoPanic,
}

#[derive(Default)]
struct Report {
    cases: usize,
    errors: BTreeMap<String, usize>,
    clean_reads: usize,
    failures: Vec<String>,
}

impl Report {
    fn check(&mut self, label: &str, bytes: Vec<u8>, expect: Expect, paths: &[Path_]) {
        self.check_against(label, bytes, expect, paths, &fixture().expected);
    }

    fn check_against(
        &mut self,
        label: &str,
        bytes: Vec<u8>,
        expect: Expect,
        paths: &[Path_],
        expected: &[String],
    ) {
        let dir = TestDir::new("case");
        let bytes = Arc::new(bytes);
        for &path in paths {
            self.cases += 1;
            match guarded_read(label, Arc::clone(&bytes), path, &dir) {
                Outcome::Panicked(message) => self
                    .failures
                    .push(format!("{label} ({path:?}): panicked: {message}")),
                Outcome::Error(code, message) => {
                    if message.is_empty() {
                        self.failures
                            .push(format!("{label} ({path:?}): empty {code:?} error message"));
                    }
                    *self.errors.entry(format!("{code:?}")).or_default() += 1;
                }
                Outcome::Rows(rows) => {
                    self.clean_reads += 1;
                    match expect {
                        Expect::Error => self.failures.push(format!(
                            "{label} ({path:?}): corruption went undetected ({} rows)",
                            rows.len()
                        )),
                        Expect::ErrorOrOriginal if rows != expected => self.failures.push(format!(
                            "{label} ({path:?}): silently returned different rows ({} vs {} \
                                 expected)",
                            rows.len(),
                            expected.len()
                        )),
                        _ => {}
                    }
                }
            }
        }
    }

    fn finish(self, suite: &str) {
        eprintln!(
            "{suite}: {} reads, {} clean, errors by code {:?}",
            self.cases, self.clean_reads, self.errors
        );
        assert!(
            self.failures.is_empty(),
            "{suite}: {} of {} reads misbehaved:\n{}",
            self.failures.len(),
            self.cases,
            self.failures.join("\n")
        );
    }
}

const BOTH: &[Path_] = &[Path_::Local, Path_::Memory];
const MEMORY: &[Path_] = &[Path_::Memory];

// ---------------------------------------------------------------------------------------------
// Root and catalog helpers. The layout mirrors the documented 80-byte v1 root.
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct RootLayout {
    magic: usize,
    version: usize,
    features: usize,
    fields: usize,
    crc: usize,
}

const HEADER: RootLayout = RootLayout {
    magic: 0,
    version: 8,
    features: 16,
    fields: 32,
    crc: 76,
};
const FOOTER: RootLayout = RootLayout {
    magic: 72,
    version: 60,
    features: 44,
    fields: 0,
    crc: 68,
};

#[derive(Clone, Copy, Debug)]
struct Root {
    version: u16,
    codec: u8,
    reserved: [u8; 5],
    incompat: u64,
    ro_compat: u64,
    generation: u64,
    committed_len: u64,
    catalog_offset: u64,
    compressed_len: u64,
    uncompressed_len: u64,
    catalog_crc: u32,
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}

impl Root {
    fn decode(bytes: &[u8], layout: RootLayout) -> Self {
        let field = |i: usize| u64_at(bytes, layout.fields + 8 * i);
        Self {
            version: u16::from_le_bytes([bytes[layout.version], bytes[layout.version + 1]]),
            codec: bytes[layout.version + 2],
            reserved: bytes[layout.version + 3..layout.version + 8]
                .try_into()
                .unwrap(),
            incompat: u64_at(bytes, layout.features),
            ro_compat: u64_at(bytes, layout.features + 8),
            generation: field(0),
            committed_len: field(1),
            catalog_offset: field(2),
            compressed_len: field(3),
            uncompressed_len: field(4),
            catalog_crc: u32_at(bytes, layout.fields + 40),
        }
    }

    fn encode(&self, layout: RootLayout) -> [u8; ROOT_BYTES] {
        let mut out = [0; ROOT_BYTES];
        out[layout.magic..layout.magic + 8].copy_from_slice(b"GOOSEDB1");
        out[layout.version..layout.version + 2].copy_from_slice(&self.version.to_le_bytes());
        out[layout.version + 2] = self.codec;
        out[layout.version + 3..layout.version + 8].copy_from_slice(&self.reserved);
        out[layout.features..layout.features + 8].copy_from_slice(&self.incompat.to_le_bytes());
        out[layout.features + 8..layout.features + 16]
            .copy_from_slice(&self.ro_compat.to_le_bytes());
        for (i, value) in [
            self.generation,
            self.committed_len,
            self.catalog_offset,
            self.compressed_len,
            self.uncompressed_len,
        ]
        .into_iter()
        .enumerate()
        {
            let at = layout.fields + 8 * i;
            out[at..at + 8].copy_from_slice(&value.to_le_bytes());
        }
        out[layout.fields + 40..layout.fields + 44]
            .copy_from_slice(&self.catalog_crc.to_le_bytes());
        let crc = crc32fast::hash(&out[..layout.crc]);
        out[layout.crc..layout.crc + 4].copy_from_slice(&crc.to_le_bytes());
        out
    }

    fn slot(&self) -> usize {
        (self.generation.wrapping_sub(1) % 2) as usize * ROOT_BYTES
    }
}

type RootEdit = Box<dyn Fn(&mut Root)>;

fn footer(file: &[u8]) -> Root {
    Root::decode(&file[file.len() - ROOT_BYTES..], FOOTER)
}

/// Writes `root` into its header slot and as the trailing footer, re-sealing both checksums.
fn reseal(file: &[u8], root: Root, slot: usize) -> Vec<u8> {
    let mut out = file.to_vec();
    let len = out.len();
    out[len - ROOT_BYTES..].copy_from_slice(&root.encode(FOOTER));
    out[slot..slot + ROOT_BYTES].copy_from_slice(&root.encode(HEADER));
    out
}

fn with_root(file: &[u8], edit: impl FnOnce(&mut Root)) -> Vec<u8> {
    let original = footer(file);
    let mut root = original;
    edit(&mut root);
    reseal(file, root, original.slot())
}

/// Returns the uncompressed FlatBuffers catalog of a single-generation file.
fn catalog(file: &[u8]) -> Vec<u8> {
    let root = footer(file);
    let start = root.catalog_offset as usize;
    let raw = &file[start..start + root.compressed_len as usize];
    match root.codec {
        0 => raw.to_vec(),
        1 => lz4_flex::block::decompress(raw, root.uncompressed_len as usize).unwrap(),
        other => panic!("unexpected catalog codec {other}"),
    }
}

/// Replaces the catalog with `fb` stored uncompressed and re-seals the catalog checksum and
/// both root copies.
fn with_catalog(file: &[u8], fb: &[u8]) -> Vec<u8> {
    let mut root = footer(file);
    let slot = root.slot();
    let mut out = file[..root.catalog_offset as usize].to_vec();
    out.extend_from_slice(fb);
    out.extend_from_slice(&[0; ROOT_BYTES]);
    root.codec = 0;
    root.compressed_len = fb.len() as u64;
    root.uncompressed_len = fb.len() as u64;
    root.catalog_crc = crc32fast::hash(fb);
    root.committed_len = out.len() as u64;
    reseal(&out, root, slot)
}

/// Read-only navigation over the generated catalog FlatBuffer. Field slots follow the
/// declaration order in `catalog.fbs`: vtable offset = 4 + 2 * field index.
struct Fb<'a>(&'a [u8]);

impl Fb<'_> {
    fn u16(&self, at: usize) -> usize {
        u16::from_le_bytes([self.0[at], self.0[at + 1]]) as usize
    }

    fn u32(&self, at: usize) -> usize {
        u32_at(self.0, at) as usize
    }

    fn root(&self) -> usize {
        self.u32(0)
    }

    fn field(&self, table: usize, vt_offset: usize) -> Option<usize> {
        let vtable = (table as i64 - i64::from(u32_at(self.0, table) as i32)) as usize;
        if vt_offset >= self.u16(vtable) {
            return None;
        }
        let offset = self.u16(vtable + vt_offset);
        (offset != 0).then_some(table + offset)
    }

    fn deref(&self, at: usize) -> usize {
        at + self.u32(at)
    }

    fn child(&self, table: usize, vt_offset: usize) -> Option<usize> {
        self.field(table, vt_offset).map(|at| self.deref(at))
    }

    /// `(first element, element count)` of a vector field.
    fn vector(&self, table: usize, vt_offset: usize) -> Option<(usize, usize)> {
        let vector = self.child(table, vt_offset)?;
        Some((vector + 4, self.u32(vector)))
    }
}

mod vt {
    pub const SEGMENT_TABLES: usize = 8;
    pub const TABLE_TOTAL_ROWS: usize = 10;
    pub const TABLE_NEXT_STRIPE_ID: usize = 8;
    pub const TABLE_STORAGE_BYTES: usize = 12;
    pub const TABLE_STRIPES: usize = 14;
    pub const TABLE_SUMMARIES: usize = 16;
    pub const SUMMARY_NULL_COUNT: usize = 4;
    pub const SUMMARY_MIN: usize = 10;
    pub const SUMMARY_MAX: usize = 12;
    pub const SUMMARY_HLL: usize = 14;
    pub const STRIPES_NUM_COLUMNS: usize = 4;
    pub const STRIPES_IDS: usize = 6;
    pub const STRIPES_ROWS: usize = 8;
    pub const STRIPES_UNCOMPRESSED: usize = 10;
    pub const STRIPES_LOGICAL: usize = 12;
    pub const STRIPES_NULLS: usize = 14;
    pub const STRIPES_DISTINCT_KIND: usize = 16;
    pub const STRIPES_DISTINCT: usize = 18;
    pub const STRIPES_PAGED_OFFSET: usize = 20;
    pub const STRIPES_PAGED_LEN: usize = 22;
    pub const STRIPES_PAGE_INDEX: usize = 24;
    pub const STRIPES_PAGE_COUNT: usize = 26;
    pub const STRIPES_PHYSICAL: usize = 28;
    pub const STRIPES_MIN: usize = 30;
    pub const STRIPES_MAX: usize = 32;
    pub const STRIPES_DICT: usize = 34;
    pub const STRIPES_FSST: usize = 36;
    pub const STRIPES_ZSTD_DICT: usize = 38;
    pub const STRIPES_BLOB: usize = 40;
    pub const STRIPES_BLOCKS: usize = 42;
    pub const POOL_OFFSETS: usize = 4;
    pub const POOL_DATA: usize = 6;
    pub const BLOCKS_COLUMN_BLOCKS: usize = 10;
}

/// One mutable scalar slot inside the catalog.
#[derive(Clone, Debug)]
struct Slot {
    label: String,
    at: usize,
    width: usize,
    kind: SlotKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SlotKind {
    /// Row counts for a stripe or a table.
    Rows,
    /// Byte offset of a physical span.
    SpanOffset,
    /// Byte length of a physical span.
    SpanLen,
    /// Page count of a column chunk.
    PageCount,
    /// Statistics, identifiers, checksums and other fields with no allocation role.
    Other,
}

/// Picks the first, middle and last element of a vector.
fn sample(count: usize) -> Vec<usize> {
    let mut picks = vec![0, count / 2, count.saturating_sub(1)];
    picks.retain(|&i| i < count);
    picks.dedup();
    picks
}

fn push_scalar_vector(
    fb: &Fb<'_>,
    table: usize,
    field: usize,
    width: usize,
    name: &str,
    kind: SlotKind,
    out: &mut Vec<Slot>,
) {
    if let Some((start, count)) = fb.vector(table, field) {
        for i in sample(count) {
            out.push(Slot {
                label: format!("{name}[{i}]"),
                at: start + i * width,
                width,
                kind,
            });
        }
    }
}

fn push_spans(fb: &Fb<'_>, base: usize, name: &str, out: &mut Vec<Slot>) {
    for (offset, width, field, kind) in [
        (0, 8, "offset", SlotKind::SpanOffset),
        (8, 4, "compressed_len", SlotKind::SpanLen),
        (12, 4, "uncompressed_len", SlotKind::SpanLen),
        (16, 4, "crc32", SlotKind::Other),
    ] {
        let _ = fb;
        out.push(Slot {
            label: format!("{name}.{field}"),
            at: base + offset,
            width,
            kind,
        });
    }
}

/// Enumerates mutable slots of every table in the catalog.
fn catalog_slots(fb_bytes: &[u8]) -> Vec<Slot> {
    let fb = Fb(fb_bytes);
    let mut out = Vec::new();
    let root = fb.root();
    let (tables, count) = fb.vector(root, vt::SEGMENT_TABLES).expect("catalog tables");
    for t in 0..count {
        let entry = fb.deref(tables + 4 * t);
        let prefix = format!("table{t}");
        for (field, name, kind) in [
            (vt::TABLE_TOTAL_ROWS, "total_rows", SlotKind::Rows),
            (vt::TABLE_NEXT_STRIPE_ID, "next_stripe_id", SlotKind::Other),
            (
                vt::TABLE_STORAGE_BYTES,
                "total_storage_bytes",
                SlotKind::Other,
            ),
        ] {
            if let Some(at) = fb.field(entry, field) {
                out.push(Slot {
                    label: format!("{prefix}.{name}"),
                    at,
                    width: 8,
                    kind,
                });
            }
        }
        if let Some((summaries, n)) = fb.vector(entry, vt::TABLE_SUMMARIES) {
            for c in sample(n) {
                let summary = fb.deref(summaries + 4 * c);
                if let Some(at) = fb.field(summary, vt::SUMMARY_NULL_COUNT) {
                    out.push(Slot {
                        label: format!("{prefix}.summary[{c}].null_count"),
                        at,
                        width: 8,
                        kind: SlotKind::Other,
                    });
                }
                for (field, name) in [
                    (vt::SUMMARY_MIN, "min"),
                    (vt::SUMMARY_MAX, "max"),
                    (vt::SUMMARY_HLL, "hll"),
                ] {
                    if let Some(at) = fb.field(summary, field) {
                        let vector = fb.deref(at);
                        out.push(Slot {
                            label: format!("{prefix}.summary[{c}].{name}.len"),
                            at: vector,
                            width: 4,
                            kind: SlotKind::Other,
                        });
                        if fb.u32(vector) > 0 {
                            out.push(Slot {
                                label: format!("{prefix}.summary[{c}].{name}[0]"),
                                at: vector + 4,
                                width: 1,
                                kind: SlotKind::Other,
                            });
                        }
                    }
                }
            }
        }
        let Some(stripes) = fb.child(entry, vt::TABLE_STRIPES) else {
            continue;
        };
        let p = format!("{prefix}.stripes");
        if let Some(at) = fb.field(stripes, vt::STRIPES_NUM_COLUMNS) {
            out.push(Slot {
                label: format!("{p}.num_columns"),
                at,
                width: 4,
                kind: SlotKind::Other,
            });
        }
        for (field, width, name, kind) in [
            (vt::STRIPES_IDS, 8, "stripe_ids", SlotKind::Other),
            (vt::STRIPES_ROWS, 8, "stripe_rows", SlotKind::Rows),
            (
                vt::STRIPES_UNCOMPRESSED,
                8,
                "uncompressed_len",
                SlotKind::Other,
            ),
            (vt::STRIPES_LOGICAL, 8, "logical_bytes", SlotKind::Other),
            (vt::STRIPES_NULLS, 8, "null_count", SlotKind::Other),
            (
                vt::STRIPES_DISTINCT_KIND,
                1,
                "distinct_kind",
                SlotKind::Other,
            ),
            (vt::STRIPES_DISTINCT, 8, "distinct_value", SlotKind::Other),
            (
                vt::STRIPES_PAGED_OFFSET,
                8,
                "paged_data_offset",
                SlotKind::SpanOffset,
            ),
            (
                vt::STRIPES_PAGED_LEN,
                8,
                "paged_data_len",
                SlotKind::SpanLen,
            ),
            (
                vt::STRIPES_PAGE_COUNT,
                4,
                "paged_page_count",
                SlotKind::PageCount,
            ),
            (
                vt::STRIPES_PHYSICAL,
                1,
                "paged_physical_type",
                SlotKind::Other,
            ),
        ] {
            push_scalar_vector(
                &fb,
                stripes,
                field,
                width,
                &format!("{p}.{name}"),
                kind,
                &mut out,
            );
        }
        if let Some((start, n)) = fb.vector(stripes, vt::STRIPES_PAGE_INDEX) {
            for i in sample(n) {
                push_spans(
                    &fb,
                    start + 24 * i,
                    &format!("{p}.page_index[{i}]"),
                    &mut out,
                );
            }
        }
        for (field, name) in [
            (vt::STRIPES_DICT, "dict_spans"),
            (vt::STRIPES_FSST, "fsst_spans"),
            (vt::STRIPES_ZSTD_DICT, "zstd_dict_spans"),
            (vt::STRIPES_BLOB, "blob_spans"),
        ] {
            if let Some((start, n)) = fb.vector(stripes, field) {
                for i in sample(n) {
                    let entry = start + 32 * i;
                    out.push(Slot {
                        label: format!("{p}.{name}[{i}].chunk_idx"),
                        at: entry,
                        width: 4,
                        kind: SlotKind::Other,
                    });
                    push_spans(&fb, entry + 8, &format!("{p}.{name}[{i}]"), &mut out);
                }
            }
        }
        for (field, name) in [
            (vt::STRIPES_MIN, "min_scalars"),
            (vt::STRIPES_MAX, "max_scalars"),
        ] {
            if let Some(pool) = fb.child(stripes, field) {
                push_scalar_vector(
                    &fb,
                    pool,
                    vt::POOL_OFFSETS,
                    4,
                    &format!("{p}.{name}.offsets"),
                    SlotKind::Other,
                    &mut out,
                );
                if let Some(at) = fb.field(pool, vt::POOL_DATA) {
                    out.push(Slot {
                        label: format!("{p}.{name}.data.len"),
                        at: fb.deref(at),
                        width: 4,
                        kind: SlotKind::Other,
                    });
                }
            }
        }
        if let Some((columns, n)) = fb.vector(stripes, vt::STRIPES_BLOCKS) {
            for c in sample(n) {
                let column = fb.deref(columns + 4 * c);
                if let Some((blocks, m)) = fb.vector(column, vt::BLOCKS_COLUMN_BLOCKS) {
                    for b in sample(m) {
                        push_spans(
                            &fb,
                            blocks + 24 * b,
                            &format!("{p}.blocks_columns[{c}].blocks[{b}]"),
                            &mut out,
                        );
                    }
                }
            }
        }
    }
    out
}

fn write_slot(fb: &mut [u8], slot: &Slot, value: u64) {
    let bytes = value.to_le_bytes();
    fb[slot.at..slot.at + slot.width].copy_from_slice(&bytes[..slot.width]);
}

fn read_slot(fb: &[u8], slot: &Slot) -> u64 {
    let mut bytes = [0; 8];
    bytes[..slot.width].copy_from_slice(&fb[slot.at..slot.at + slot.width]);
    u64::from_le_bytes(bytes)
}

/// Adversarial values for a slot, each with the expectation it must meet.
fn hostile_values(slot: &Slot, original: u64, file_len: u64) -> Vec<(u64, Expect)> {
    let max = if slot.width == 8 {
        u64::MAX
    } else {
        (1u64 << (8 * slot.width)) - 1
    };
    let mut values = vec![
        (0, Expect::NoPanic),
        (max, Expect::NoPanic),
        (max - 7, Expect::NoPanic),
        (original ^ 1, Expect::NoPanic),
    ];
    if slot.width >= 4 {
        values.push((u64::from(u32::MAX >> 1) + 1, Expect::NoPanic));
        values.push((file_len.min(max), Expect::NoPanic));
        values.push((file_len.saturating_sub(1).min(max), Expect::NoPanic));
    }
    if slot.width == 8 {
        values.push((1 << 33, Expect::NoPanic));
        values.push((i64::MAX as u64, Expect::NoPanic));
        values.push((original.wrapping_add(file_len), Expect::NoPanic));
    }
    let must_fail = |value: u64| match slot.kind {
        // Billions of rows can never be backed by a file of a few kilobytes.
        SlotKind::Rows => value >= 1 << 32,
        // Spans that begin or end beyond the file, or whose end wraps, cannot be read.
        SlotKind::SpanOffset => value >= file_len,
        SlotKind::SpanLen => slot.width == 8 && value >= file_len,
        SlotKind::PageCount => value >= u64::from(u32::MAX >> 1),
        SlotKind::Other => false,
    };
    for (value, expect) in &mut values {
        if *value != original && must_fail(*value) {
            *expect = Expect::Error;
        }
    }
    values.retain(|(value, _)| *value != original);
    values
}

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------

#[test]
fn valid_fixtures_round_trip_through_every_reader() {
    let fixture = fixture();
    assert_eq!(fixture.expected.len(), 1_500 + 300);
    assert!(fixture
        .expected
        .iter()
        .any(|row| row.contains("NaN") && row.starts_with("events:")));
    let tiny = tiny_fixture();
    assert_eq!(tiny.expected.len(), 5);

    // The fixture must cover several stripes, paged columns and page indexes.
    let fb = catalog(&fixture.bytes);
    let slots = catalog_slots(&fb);
    for needle in [
        "stripe_rows[2]",
        "page_index",
        "paged_data_offset",
        "paged_page_count",
    ] {
        assert!(
            slots.iter().any(|slot| slot.label.contains(needle)),
            "fixture catalog lacks {needle}: {:?}",
            slots.iter().map(|s| &s.label).collect::<Vec<_>>()
        );
    }
    let db_dir = TestDir::new("stats");
    let path = db_dir.file("stats.goose");
    std::fs::write(&path, fixture.bytes.as_slice()).unwrap();
    let db =
        GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    assert_eq!(db.format_version(), 1);
    assert!(db.page_index_bytes() > 0);
    assert!(db.storage_stats().stripes >= 3 + 3);
}

#[test]
fn truncation_at_every_offset_is_rejected() {
    let mut report = Report::default();
    for (name, fixture) in [("tiny", tiny_fixture()), ("multi", fixture())] {
        let bytes = &fixture.bytes;
        let root = footer(bytes);
        // Every prefix through the in-memory store, including zero bytes and a partial magic.
        for len in 0..bytes.len() {
            report.check_against(
                &format!("{name} truncated to {len}"),
                bytes[..len].to_vec(),
                Expect::Error,
                MEMORY,
                &fixture.expected,
            );
        }
        // Critical boundaries and a stride through the local-file reader.
        let catalog = root.catalog_offset as usize;
        let mut cuts = vec![
            0,
            1,
            4,
            7,
            8,
            ROOT_BYTES - 1,
            ROOT_BYTES,
            DATA_START - 1,
            DATA_START,
            DATA_START + 1,
            (DATA_START + catalog) / 2,
            catalog - 1,
            catalog,
            catalog + 1,
            bytes.len() - ROOT_BYTES - 1,
            bytes.len() - ROOT_BYTES,
            bytes.len() - 8,
            bytes.len() - 1,
        ];
        cuts.extend((0..bytes.len()).step_by(211));
        cuts.sort_unstable();
        cuts.dedup();
        for len in cuts {
            report.check_against(
                &format!("{name} truncated to {len}"),
                bytes[..len].to_vec(),
                Expect::Error,
                &[Path_::Local],
                &fixture.expected,
            );
        }
        // Removing the committed footer but keeping the length (zeroed tail).
        let mut zeroed = bytes.to_vec();
        let len = zeroed.len();
        zeroed[len - ROOT_BYTES..].fill(0);
        report.check_against(
            &format!("{name} zeroed footer"),
            zeroed,
            Expect::Error,
            BOTH,
            &fixture.expected,
        );
        // Removing the catalog bytes but keeping the footer.
        let mut no_catalog = bytes[..catalog].to_vec();
        no_catalog.extend_from_slice(&bytes[len - ROOT_BYTES..]);
        report.check_against(
            &format!("{name} catalog removed"),
            no_catalog,
            Expect::Error,
            BOTH,
            &fixture.expected,
        );
        // Removing a slice of stripe data shifts every later span.
        let mut hole = bytes[..DATA_START + 64].to_vec();
        hole.extend_from_slice(&bytes[DATA_START + 128..]);
        report.check_against(
            &format!("{name} stripe data hole"),
            hole,
            Expect::Error,
            BOTH,
            &fixture.expected,
        );
    }
    report.finish("truncation");
}

#[test]
fn trailing_garbage_never_changes_committed_rows() {
    let fixture = fixture();
    let mut report = Report::default();
    for extra in [1usize, 7, ROOT_BYTES, 4_096, 70_000] {
        let mut bytes = fixture.bytes.to_vec();
        bytes.extend((0..extra).map(|i| (i * 31 + 7) as u8));
        report.check(
            &format!("{extra} trailing bytes"),
            bytes,
            Expect::ErrorOrOriginal,
            BOTH,
        );
    }
    // A stale copy of the footer appended past the committed length.
    let mut bytes = fixture.bytes.to_vec();
    bytes.extend_from_slice(&fixture.bytes[fixture.bytes.len() - ROOT_BYTES..]);
    report.check("duplicated footer", bytes, Expect::ErrorOrOriginal, BOTH);
    report.finish("trailing garbage");
}

#[test]
fn bit_flips_are_detected_or_harmless() {
    let mut report = Report::default();
    for (name, fixture) in [("tiny", tiny_fixture()), ("multi", fixture())] {
        let bytes = &fixture.bytes;
        let root = footer(bytes);
        let catalog = root.catalog_offset as usize;
        let len = bytes.len();
        let mut positions: Vec<usize> = (0..DATA_START).collect();
        positions.extend(catalog.saturating_sub(16)..len);
        // Data and page-index bytes: a stride plus a seeded scatter.
        positions.extend((DATA_START..catalog).step_by(if len > 4_096 { 37 } else { 1 }));
        let mut state = 0x005E_ED0F_C0DE_u64;
        for _ in 0..400 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            positions.push(DATA_START + (state >> 17) as usize % (catalog - DATA_START));
        }
        positions.sort_unstable();
        positions.dedup();
        for (n, at) in positions.into_iter().enumerate() {
            let mut flipped = bytes.to_vec();
            flipped[at] ^= 1 << (n % 8);
            report.check_against(
                &format!("{name} bit {} of byte {at}", n % 8),
                flipped.clone(),
                Expect::ErrorOrOriginal,
                MEMORY,
                &fixture.expected,
            );
            if n % 5 == 0 || at < DATA_START || at >= len - ROOT_BYTES {
                report.check_against(
                    &format!("{name} bit {} of byte {at}", n % 8),
                    flipped,
                    Expect::ErrorOrOriginal,
                    &[Path_::Local],
                    &fixture.expected,
                );
            }
        }
    }
    report.finish("bit flips");
}

#[test]
fn magic_version_feature_and_checksum_corruption_is_rejected() {
    let fixture = fixture();
    let bytes: &[u8] = &fixture.bytes;
    let len = bytes.len();
    let slot = footer(bytes).slot();
    let mut report = Report::default();

    // Flipped magic in both root copies.
    for at in 0..8 {
        let mut flipped = bytes.to_vec();
        flipped[slot + at] ^= 0x20;
        flipped[len - 8 + at] ^= 0x20;
        report.check(&format!("magic byte {at}"), flipped, Expect::Error, BOTH);
    }
    // Wrong magic family with correct checksums elsewhere.
    let mut foreign = bytes.to_vec();
    foreign[slot..slot + 8].copy_from_slice(b"PAR1PAR1");
    foreign[len - 8..].copy_from_slice(b"PAR1PAR1");
    report.check("foreign magic", foreign, Expect::Error, BOTH);
    // Root checksums alone.
    let mut bad_crc = bytes.to_vec();
    bad_crc[slot + 76] ^= 0xFF;
    bad_crc[len - ROOT_BYTES + 68] ^= 0xFF;
    report.check("root crc", bad_crc, Expect::Error, BOTH);

    // Re-sealed roots with unsupported or inconsistent contents. Each root copy carries a
    // valid checksum, so the reader must reject the decoded values themselves.
    let reseal_cases: Vec<(&str, RootEdit)> = vec![
        ("version 0", Box::new(|r: &mut Root| r.version = 0)),
        ("version 2", Box::new(|r: &mut Root| r.version = 2)),
        (
            "version u16::MAX",
            Box::new(|r: &mut Root| r.version = u16::MAX),
        ),
        ("catalog codec 2", Box::new(|r: &mut Root| r.codec = 2)),
        ("catalog codec 255", Box::new(|r: &mut Root| r.codec = 255)),
        ("reserved byte", Box::new(|r: &mut Root| r.reserved[2] = 1)),
        ("incompat bit 0", Box::new(|r: &mut Root| r.incompat = 1)),
        (
            "incompat all bits",
            Box::new(|r: &mut Root| r.incompat = u64::MAX),
        ),
        ("generation 0", Box::new(|r: &mut Root| r.generation = 0)),
        (
            "committed_len 0",
            Box::new(|r: &mut Root| r.committed_len = 0),
        ),
        (
            "committed_len past end",
            Box::new(move |r: &mut Root| r.committed_len = len as u64 + 1),
        ),
        (
            "committed_len u64::MAX",
            Box::new(|r: &mut Root| r.committed_len = u64::MAX),
        ),
        (
            "catalog_offset 0",
            Box::new(|r: &mut Root| r.catalog_offset = 0),
        ),
        (
            "catalog_offset inside root slots",
            Box::new(|r: &mut Root| r.catalog_offset = DATA_START as u64 - 1),
        ),
        (
            "catalog_offset u64::MAX",
            Box::new(|r: &mut Root| r.catalog_offset = u64::MAX),
        ),
        (
            "catalog offset+len wraps",
            Box::new(|r: &mut Root| {
                r.catalog_offset = u64::MAX - 10;
                r.compressed_len = 100;
            }),
        ),
        (
            "compressed_len 0",
            Box::new(|r: &mut Root| r.compressed_len = 0),
        ),
        (
            "compressed_len u64::MAX",
            Box::new(|r: &mut Root| r.compressed_len = u64::MAX),
        ),
        (
            "compressed_len shifted with matching committed_len",
            Box::new(|r: &mut Root| {
                r.catalog_offset -= 8;
                r.compressed_len += 8;
            }),
        ),
        (
            "uncompressed_len 0",
            Box::new(|r: &mut Root| r.uncompressed_len = 0),
        ),
        (
            "uncompressed_len u64::MAX",
            Box::new(|r: &mut Root| r.uncompressed_len = u64::MAX),
        ),
        (
            "uncompressed_len above catalog limit",
            Box::new(|r: &mut Root| r.uncompressed_len = (64 << 20) + 1),
        ),
        (
            "uncompressed_len at catalog limit",
            Box::new(|r: &mut Root| r.uncompressed_len = 64 << 20),
        ),
        (
            "uncompressed_len off by one",
            Box::new(|r: &mut Root| r.uncompressed_len += 1),
        ),
        ("catalog crc", Box::new(|r: &mut Root| r.catalog_crc ^= 1)),
        (
            "lz4 codec over plain catalog",
            Box::new(|r: &mut Root| {
                r.codec = 1 - r.codec.min(1);
            }),
        ),
    ];
    for (name, edit) in &reseal_cases {
        report.check(name, with_root(bytes, edit), Expect::Error, BOTH);
    }

    // A valid root written into the slot reserved for the other generation parity.
    let root = footer(bytes);
    let mut misplaced = bytes.to_vec();
    misplaced[..DATA_START].fill(0);
    let other = ROOT_BYTES - slot;
    misplaced[other..other + ROOT_BYTES].copy_from_slice(&root.encode(HEADER));
    misplaced[len - ROOT_BYTES..].copy_from_slice(&[0; ROOT_BYTES]);
    report.check("root in wrong slot", misplaced, Expect::Error, BOTH);
    // A header root that disagrees with the footer.
    let mut disagree = bytes.to_vec();
    let mut newer = root;
    newer.generation += 2;
    disagree[slot..slot + ROOT_BYTES].copy_from_slice(&newer.encode(HEADER));
    report.check(
        "header and footer disagree",
        disagree,
        Expect::ErrorOrOriginal,
        BOTH,
    );
    // Header copy destroyed, footer intact: local reads need a header, remote reads may
    // recover from the footer.
    let mut no_header = bytes.to_vec();
    no_header[..DATA_START].fill(0xAA);
    report.check(
        "header slots destroyed",
        no_header,
        Expect::ErrorOrOriginal,
        BOTH,
    );
    // Unknown read-only-compatible features still allow reads.
    report.check(
        "unknown ro-compat feature",
        with_root(bytes, |r| r.ro_compat = 1 << 63),
        Expect::ErrorOrOriginal,
        BOTH,
    );
    report.finish("root corruption");

    // Unknown read-only-compatible features must keep returning the original rows.
    let compat = with_root(bytes, |r| r.ro_compat = 1 << 40);
    assert_eq!(read_in_memory(&compat).unwrap(), fixture.expected);
}

#[test]
fn resealed_catalog_garbage_is_rejected() {
    let fixture = fixture();
    let bytes: &[u8] = &fixture.bytes;
    let fb = catalog(bytes);
    let mut report = Report::default();
    // An empty, a random and a truncated catalog that each pass the catalog checksum.
    report.check(
        "empty catalog",
        with_catalog(bytes, &[]),
        Expect::Error,
        BOTH,
    );
    let mut state = 0x00DD_BA11_u64;
    let random: Vec<u8> = (0..512)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1442695040888963407);
            (state >> 33) as u8
        })
        .collect();
    report.check(
        "random catalog",
        with_catalog(bytes, &random),
        Expect::Error,
        BOTH,
    );
    for cut in [4, 8, fb.len() / 3, fb.len() / 2] {
        report.check(
            &format!("catalog truncated to {cut}"),
            with_catalog(bytes, &fb[..cut]),
            Expect::Error,
            BOTH,
        );
    }
    // The final bytes of a FlatBuffer can be alignment padding that no field references.
    for cut in [fb.len() - 4, fb.len() - 1] {
        report.check(
            &format!("catalog truncated to {cut}"),
            with_catalog(bytes, &fb[..cut]),
            Expect::ErrorOrOriginal,
            BOTH,
        );
    }
    // Wrong file identifier.
    let mut wrong_id = fb.clone();
    wrong_id[4..8].copy_from_slice(b"XXXX");
    report.check(
        "catalog identifier",
        with_catalog(bytes, &wrong_id),
        Expect::Error,
        BOTH,
    );
    // Root offset pointing past the buffer.
    let mut root_oob = fb.clone();
    root_oob[..4].copy_from_slice(&u32::MAX.to_le_bytes());
    report.check(
        "catalog root offset",
        with_catalog(bytes, &root_oob),
        Expect::Error,
        BOTH,
    );
    // Unchanged catalog re-sealed uncompressed still reads the original rows.
    report.check(
        "re-sealed catalog",
        with_catalog(bytes, &fb),
        Expect::ErrorOrOriginal,
        BOTH,
    );
    report.finish("catalog garbage");
    assert_eq!(
        read_in_memory(&with_catalog(bytes, &fb)).unwrap(),
        fixture.expected
    );

    // Seeded multi-byte mutations of the re-sealed catalog never panic.
    let mut report = Report::default();
    for i in 0..300usize {
        let mut mutated = fb.clone();
        for _ in 0..1 + i % 4 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let at = 8 + (state >> 20) as usize % (mutated.len() - 8);
            mutated[at] ^= (state >> 7) as u8 | 1;
        }
        report.check(
            &format!("catalog mutation {i}"),
            with_catalog(bytes, &mutated),
            Expect::NoPanic,
            if i % 10 == 0 { BOTH } else { MEMORY },
        );
    }
    report.finish("catalog mutations");
}

#[test]
fn out_of_bounds_overlapping_and_overflowing_spans_are_rejected() {
    let fixture = fixture();
    let bytes: &[u8] = &fixture.bytes;
    let fb = catalog(bytes);
    let slots = catalog_slots(&fb);
    let file_len = bytes.len() as u64;
    let mut report = Report::default();
    for slot in &slots {
        let original = read_slot(&fb, slot);
        for (value, expect) in hostile_values(slot, original, file_len) {
            let mut mutated = fb.clone();
            write_slot(&mut mutated, slot, value);
            report.check(
                &format!("{} = {value:#x} (was {original:#x})", slot.label),
                with_catalog(bytes, &mutated),
                expect,
                MEMORY,
            );
        }
    }
    report.finish("catalog slots (memory)");

    // Local-file reads of the span-shaped slots, plus targeted overlaps.
    let mut report = Report::default();
    for slot in slots
        .iter()
        .filter(|slot| matches!(slot.kind, SlotKind::SpanOffset | SlotKind::SpanLen))
    {
        let original = read_slot(&fb, slot);
        for (value, expect) in hostile_values(slot, original, file_len) {
            let mut mutated = fb.clone();
            write_slot(&mut mutated, slot, value);
            report.check(
                &format!("{} = {value:#x} (was {original:#x})", slot.label),
                with_catalog(bytes, &mutated),
                expect,
                &[Path_::Local],
            );
        }
    }
    // Overlapping spans: point every paged column chunk of the first stripe at the first one,
    // and point a page index at the catalog and at the root slots.
    let fbv = Fb(&fb);
    let entry = fbv.deref(fbv.vector(fbv.root(), vt::SEGMENT_TABLES).unwrap().0);
    let stripes = fbv.child(entry, vt::TABLE_STRIPES).unwrap();
    if let Some((offsets, n)) = fbv.vector(stripes, vt::STRIPES_PAGED_OFFSET) {
        let lens = fbv.vector(stripes, vt::STRIPES_PAGED_LEN).unwrap().0;
        let mut overlap = fb.clone();
        let first = u64_at(&fb, offsets);
        let first_len = u64_at(&fb, lens);
        for i in 1..n {
            overlap[offsets + 8 * i..offsets + 8 * i + 8].copy_from_slice(&first.to_le_bytes());
            overlap[lens + 8 * i..lens + 8 * i + 8].copy_from_slice(&first_len.to_le_bytes());
        }
        report.check(
            "all paged chunks alias the first",
            with_catalog(bytes, &overlap),
            Expect::NoPanic,
            BOTH,
        );
        let mut shifted = fb.clone();
        let half = first_len / 2;
        shifted[offsets..offsets + 8].copy_from_slice(&(first + half).to_le_bytes());
        report.check(
            "paged chunk starts mid-chunk",
            with_catalog(bytes, &shifted),
            Expect::Error,
            BOTH,
        );
        for (name, target, len) in [
            ("paged chunk inside root slots", 0u64, first_len),
            (
                "paged chunk overlapping the catalog",
                footer(bytes).catalog_offset - 4,
                first_len,
            ),
            ("paged chunk offset+len wraps", u64::MAX - 3, 64),
        ] {
            let mut moved = fb.clone();
            moved[offsets..offsets + 8].copy_from_slice(&target.to_le_bytes());
            moved[lens..lens + 8].copy_from_slice(&len.to_le_bytes());
            report.check(name, with_catalog(bytes, &moved), Expect::Error, BOTH);
        }
    }
    if let Some((index, n)) = fbv.vector(stripes, vt::STRIPES_PAGE_INDEX) {
        let catalog_offset = footer(bytes).catalog_offset;
        for (name, offset, len) in [
            ("page index inside root slots", 0u64, 64u32),
            ("page index over the catalog", catalog_offset, 64),
            ("page index offset+len wraps", u64::MAX - 7, 64),
            ("page index absurd length", DATA_START as u64, u32::MAX),
        ] {
            let mut moved = fb.clone();
            for i in 0..n {
                let span = index + 24 * i;
                moved[span..span + 8].copy_from_slice(&offset.to_le_bytes());
                moved[span + 8..span + 12].copy_from_slice(&len.to_le_bytes());
                moved[span + 12..span + 16].copy_from_slice(&len.to_le_bytes());
            }
            report.check(name, with_catalog(bytes, &moved), Expect::Error, BOTH);
        }
    }
    report.finish("catalog spans (local)");
}

#[test]
fn absurd_row_count_metadata_on_tiny_file() {
    let tiny = tiny_fixture();
    let bytes: &[u8] = &tiny.bytes;
    assert!(footer(bytes).catalog_offset as usize - DATA_START <= 1024);
    let fb = catalog(bytes);
    let slots = catalog_slots(&fb);
    let mut report = Report::default();
    for claimed in [3_000_000_000u64, 1 << 40, u64::MAX / 2, u64::MAX] {
        for slot in slots.iter().filter(|slot| slot.kind == SlotKind::Rows) {
            let mut mutated = fb.clone();
            write_slot(&mut mutated, slot, claimed);
            report.check_against(
                &format!("{} claims {claimed} rows", slot.label),
                with_catalog(bytes, &mutated),
                Expect::Error,
                BOTH,
                &tiny.expected,
            );
        }
        // Every row, byte and page count at once.
        let mut all = fb.clone();
        for slot in &slots {
            if matches!(slot.kind, SlotKind::Rows | SlotKind::PageCount)
                || slot.label.contains("logical_bytes")
                || slot.label.contains("uncompressed_len")
            {
                write_slot(&mut all, slot, claimed);
            }
        }
        report.check_against(
            &format!("all counts claim {claimed}"),
            with_catalog(bytes, &all),
            Expect::Error,
            BOTH,
            &tiny.expected,
        );
    }
    // Zero-row stripes backed by real pages.
    for slot in slots.iter().filter(|slot| slot.kind == SlotKind::Rows) {
        let mut mutated = fb.clone();
        write_slot(&mut mutated, slot, 0);
        report.check_against(
            &format!("{} claims zero rows", slot.label),
            with_catalog(bytes, &mutated),
            Expect::NoPanic,
            BOTH,
            &tiny.expected,
        );
    }
    // Decoded sizes far beyond the file: allocations must stay bounded by the real payload.
    for slot in slots.iter().filter(|slot| {
        slot.label.contains("uncompressed_len") || slot.label.contains("logical_bytes")
    }) {
        for claimed in [1u64 << 31, 1 << 40, u64::MAX] {
            let mut mutated = fb.clone();
            write_slot(&mut mutated, slot, claimed);
            report.check_against(
                &format!("{} claims {claimed} bytes", slot.label),
                with_catalog(bytes, &mutated),
                Expect::NoPanic,
                BOTH,
                &tiny.expected,
            );
        }
    }
    report.finish("absurd row counts");
}

/// Re-runs the absurd-metadata cases in a child process whose address space is capped at
/// 2 GiB, so that any allocation sized from untrusted counts aborts the child and fails here.
#[cfg(target_os = "linux")]
#[test]
fn absurd_metadata_stays_within_a_two_gib_address_space() {
    let exe = std::env::current_exe().unwrap();
    let status = std::process::Command::new("bash")
        .arg("-c")
        .arg(
            "ulimit -v 2097152 && exec \"$0\" --exact absurd_row_count_metadata_on_tiny_file \
             --test-threads=1 --quiet",
        )
        .arg(&exe)
        .status()
        .unwrap();
    assert!(
        status.success(),
        "absurd metadata under a 2 GiB address-space limit exited with {status}"
    );
}
