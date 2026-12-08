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

//! Native `.goose` v2 inspection, pruning-sweep, and like-for-like scan/lookup evaluator.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::error::Error;
use std::fs;
use std::fs::File;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use clap::Parser;
use clap::Subcommand;
use clap::ValueEnum;
use fastant::Instant;
use goose_io::arrow_ipc::record_batch_to_row_vector;
use goose_io::arrow_ipc::schema_from_arrow;
use goose_io::credentials::StorageCredentials;
use goose_io::is_remote_uri;
use goose_io::BoxFuture;
use goose_io::ByteRange;
use goose_io::CacheHint;
use goose_io::CacheStats;
use goose_io::CoalesceOptions;
use goose_io::EncoderProfile;
use goose_io::GooseDb;
use goose_io::GooseFileWriter;
use goose_io::GooseTableSource;
use goose_io::GooseWriteOptions;
use goose_io::IoError;
use goose_io::ObjectReadMetadata;
use goose_io::ObjectStore;
use goose_io::ObjectStoreMetrics;
use goose_io::ObjectStoreScanOptions;
use goose_io::OpenDalObjectStore;
use goose_io::ParquetTableSource;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::basic::ZstdLevel;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
use parquet::schema::types::ColumnPath;
use serde::Serialize;

const DEFAULT_PARQUET_ROW_GROUP_ROWS: usize = 122_880;
const PARQUET_DICT_PAGE_BYTES: usize = 2 * 1024 * 1024;
const PARQUET_MIN_DATA_PAGE_BYTES: usize = 128 * 1024;
const PARQUET_MAX_DATA_PAGE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
enum OutputFormat {
    Parquet,
    Goose,
    #[default]
    Both,
}

impl OutputFormat {
    fn as_str(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Goose => "goose",
            Self::Both => "both",
        }
    }

    fn writes_parquet(self) -> bool {
        matches!(self, Self::Parquet | Self::Both)
    }

    fn writes_goose(self) -> bool {
        matches!(self, Self::Goose | Self::Both)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
enum ProfileArg {
    #[default]
    Balanced,
    FastQuery,
    CompactArchive,
}

impl ProfileArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::Balanced => "balanced",
            Self::FastQuery => "fast-query",
            Self::CompactArchive => "compact-archive",
        }
    }

    fn to_encoder_profile(self) -> EncoderProfile {
        match self {
            Self::Balanced => EncoderProfile::Balanced,
            Self::FastQuery => EncoderProfile::FastQuery,
            Self::CompactArchive => EncoderProfile::CompactArchive,
        }
    }
}

type EvalResult<T> = std::result::Result<T, Box<dyn Error>>;

#[derive(Parser)]
#[command(about = "Evaluate Goose v2 metadata, page pruning sweeps, and scan/lookup performance")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Inspect a `.goose` file and report format version, size, rows, and page-index metadata
    /// size.
    Inspect {
        #[arg(long)]
        goose: PathBuf,
    },
    /// Run a filter-selectivity pruning sweep reporting actual pages skipped and bytes read.
    PruningSweep {
        #[arg(long)]
        goose: PathBuf,
        #[arg(long)]
        parquet: Option<PathBuf>,
        #[arg(long)]
        table: Option<String>,
        #[arg(long)]
        col: String,
        #[arg(long, default_value = "0.01,0.10,0.50")]
        selectivities: String,
        #[arg(long, default_value_t = 3)]
        iters: usize,
        #[arg(long)]
        out_json: Option<PathBuf>,
    },
    /// Run like-for-like decode-to-memory + deterministic checksum scan and point-lookup
    /// benchmark.
    PartB {
        #[arg(long)]
        parquet: PathBuf,
        #[arg(long)]
        goose: PathBuf,
        #[arg(long, default_value = "data")]
        table: String,
        #[arg(long, default_value_t = 3)]
        iters: usize,
        #[arg(long, default_value_t = 250)]
        lookups: usize,
        #[arg(long)]
        out_json: Option<PathBuf>,
    },
    /// Convert a directory of Parquet tables (e.g. TPC-DS 24 tables or TPC-H 8 tables) in a single
    /// streaming pass into identically ordered tuned Parquet (PageIndex + ZSTD/SNAPPY) and/or
    /// `.goose` v1 files with a unified `manifest.json`.
    DualConvert {
        /// Directory containing source `*.parquet` files.
        #[arg(long)]
        input: PathBuf,
        /// Output directory (writes `<out>/parquet/`, `<out>/goose/`, and `<out>/manifest.json`).
        #[arg(long)]
        out: PathBuf,
        /// Output format(s) to emit from the same streaming RecordBatch pass.
        #[arg(long, value_enum, default_value_t = OutputFormat::Both)]
        format: OutputFormat,
        /// Optional comma-separated subset of table names to convert.
        #[arg(long)]
        tables: Option<String>,
        /// Parquet tuning profile.
        #[arg(long, value_enum, default_value_t = ProfileArg::Balanced)]
        parquet_profile: ProfileArg,
        /// Optional Parquet compression override (`zstd`, `snappy`, `uncompressed`).
        #[arg(long)]
        parquet_compression: Option<String>,
        /// Parquet row group row target.
        #[arg(long, default_value_t = DEFAULT_PARQUET_ROW_GROUP_ROWS)]
        parquet_row_group_rows: usize,
        /// Optional Parquet data-page row limit.
        #[arg(long)]
        parquet_page_rows: Option<usize>,
        /// Enable Parquet bloom filters on all columns.
        #[arg(long, default_value_t = false)]
        parquet_bloom_filter: bool,
        /// `.goose` v1 encoder profile.
        #[arg(long, value_enum, default_value_t = ProfileArg::Balanced)]
        goose_profile: ProfileArg,
        /// Optional `.goose` v1 compression override (`auto`, `lz4`, `zstd`, `none`).
        #[arg(long)]
        goose_compression: Option<String>,
        /// `.goose` v1 stripe row target.
        #[arg(long, default_value_t = 131_072)]
        goose_stripe_rows: usize,
        /// `.goose` v1 page row size.
        #[arg(long, default_value_t = 4_096)]
        goose_page_rows: usize,
    },
    /// Run a 5-axis same-source Parquet vs `.goose` v1 format potential benchmark:
    /// storage/metadata/open, full-scan throughput, selective scans (1%/10%/50%), point lookups,
    /// and CPU/RSS/I/O metrics with deterministic checksum parity. Supports local paths and
    /// remote URIs (`s3://`, `gs://`, `az://`, `http(s)://`) configured via environment variables.
    FormatBench {
        /// Local path or remote URI (e.g. `s3://bucket/path/table.parquet`) to the Parquet file.
        #[arg(long)]
        parquet: String,
        /// Local path or remote URI (e.g. `s3://bucket/path/table.goose`) to the `.goose` file.
        #[arg(long)]
        goose: String,
        #[arg(long)]
        table: Option<String>,
        /// Comma-separated columns for the selective-scan sweep (auto-selected if omitted).
        #[arg(long)]
        sweep_cols: Option<String>,
        /// Comma-separated column names for point lookups (defaults to column 0).
        #[arg(long)]
        lookup_col: Option<String>,
        /// Comma-separated target selectivities for selective-scan sweep.
        #[arg(long, default_value = "0.01,0.10,0.50")]
        selectivities: String,
        /// Parallel scan threads.
        #[arg(long, default_value_t = 1)]
        threads: usize,
        /// Timed iterations per workload.
        #[arg(long, default_value_t = 3)]
        iters: usize,
        /// Warmup iterations per workload.
        #[arg(long, default_value_t = 1)]
        warmup: usize,
        /// Number of evenly sampled point lookups per lookup column.
        #[arg(long, default_value_t = 100)]
        lookups: usize,
        /// Stage filter (`all`, `open`, `full`, `selective`, `lookup`, or comma-separated subset).
        #[arg(long, default_value = "all")]
        only: String,
        #[arg(long)]
        out_json: Option<PathBuf>,
    },
}

#[derive(Serialize)]
struct InspectReport {
    path: String,
    file_bytes: u64,
    format_version: u16,
    stripes: usize,
    catalog_compressed_bytes: u64,
    catalog_uncompressed_bytes: u64,
    page_index_bytes: u64,
    catalog_plus_page_index_bytes: u64,
    page_index_pct: f64,
    open_to_scan_ms: f64,
    tables: Vec<TableInspect>,
}

#[derive(Serialize)]
struct TableInspect {
    name: String,
    rows: u64,
    columns: usize,
    storage_bytes: u64,
}

#[derive(Serialize)]
struct SweepPoint {
    target_selectivity: f64,
    threshold: String,
    actual_selectivity: f64,
    rows_matched: u64,
    total_rows: u64,
    total_pages: u64,
    pruned_pages: u64,
    pages_skipped_pct: f64,
    bytes_read: u64,
    bytes_read_pct_of_file: f64,
    goose_wall_ms: f64,
    parquet_wall_ms: Option<f64>,
}

#[derive(Serialize)]
struct SweepReport {
    goose_path: String,
    parquet_path: Option<String>,
    file_bytes: u64,
    page_index_bytes: u64,
    column: String,
    points: Vec<SweepPoint>,
}

#[derive(Serialize)]
struct PartBReport {
    parquet_path: String,
    goose_path: String,
    rows: u64,
    columns: usize,
    parquet_bytes: u64,
    goose_bytes: u64,
    page_index_bytes: u64,
    size_ratio_vs_parquet: f64,
    write_goose_ms: f64,
    goose_scan_ms: f64,
    goose_scan_bytes_read: u64,
    goose_checksum: u64,
    parquet_scan_ms: f64,
    parquet_checksum: u64,
    checksum_match: bool,
    lookup_1col_p50_us: f64,
    lookup_1col_p99_us: f64,
    lookup_1col_avg_bytes: f64,
    lookup_3col_p50_us: f64,
    lookup_3col_p99_us: f64,
    lookup_3col_avg_bytes: f64,
}

fn median(mut vals: Vec<f64>) -> f64 {
    vals.sort_by(|a, b| a.total_cmp(b));
    if vals.is_empty() {
        0.0
    } else if vals.len() % 2 == 1 {
        vals[vals.len() / 2]
    } else {
        0.5 * (vals[vals.len() / 2 - 1] + vals[vals.len() / 2])
    }
}

fn percentile(mut vals: Vec<f64>, p: f64) -> f64 {
    if vals.is_empty() {
        return 0.0;
    }
    vals.sort_by(|a, b| a.total_cmp(b));
    let idx = ((vals.len() as f64 - 1.0) * p).round() as usize;
    vals[idx.min(vals.len() - 1)]
}

/// Deterministic lightweight checksum across every decoded column of a batch:
/// sums non-null integer/date/decimal/float-bits/boolean values, sums byte lengths for Utf8/Binary,
/// and mixes in active non-null counts so every decoded element is consumed identically across
/// engines without allocating strings or sorting.
fn checksum_batch(batch: &RowVector) -> u64 {
    let mut acc = 0u64;
    let active = batch.active_rows() as u64;
    acc = acc.wrapping_add(active);
    let sel = batch.selection.as_ref();
    for col in &batch.columns {
        acc = acc.wrapping_add(checksum_vector(col, sel));
    }
    acc
}

fn checksum_vector(vec: &Vector, sel: Option<&goose_vector::SelectivityVector>) -> u64 {
    let flat = vec.to_flat();
    let nulls = flat.nulls();
    let active =
        |i: usize| sel.is_none_or(|s| s.is_selected(i)) && nulls.is_none_or(|b| b.is_set(i));
    let mut acc = 0u64;
    match &flat {
        FlatVector::Int8 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(v as i64 as u64);
                }
            }
        }
        FlatVector::Int16 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(v as i64 as u64);
                }
            }
        }
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(v as i64 as u64);
                }
            }
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(v as u64);
                }
            }
        }
        FlatVector::UInt8 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(u64::from(v));
                }
            }
        }
        FlatVector::UInt16 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(u64::from(v));
                }
            }
        }
        FlatVector::UInt32 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(u64::from(v));
                }
            }
        }
        FlatVector::UInt64 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(v);
                }
            }
        }
        FlatVector::Decimal128 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(v as u64);
                }
            }
        }
        FlatVector::Float32 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(u64::from(v.to_bits()));
                }
            }
        }
        FlatVector::Float64 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(v.to_bits());
                }
            }
        }
        FlatVector::Boolean { values, len, .. } => {
            for i in 0..*len {
                if active(i) && values.is_set(i) {
                    acc = acc.wrapping_add(1);
                }
            }
        }
        FlatVector::Utf8 { views, .. } => {
            for (i, v) in views.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(u64::from(v.len));
                }
            }
        }
        FlatVector::Binary { views, .. } => {
            for (i, v) in views.as_slice().iter().enumerate() {
                if active(i) {
                    acc = acc.wrapping_add(u64::from(v.0.len));
                }
            }
        }
        _ => {
            acc = acc.wrapping_add(sel.map_or(vec.len(), |s| s.active_count()) as u64);
        }
    }
    acc
}

fn open_goose_table(path: &Path, table: Option<&str>) -> EvalResult<(GooseDb, GooseTableSource)> {
    let db = GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default())
        .map_err(|e| format!("{e}"))?;
    let name = match table {
        Some(t) => t.to_owned(),
        None => db
            .tables()
            .map_err(|e| format!("{e}"))?
            .into_iter()
            .next()
            .map(|(n, _)| n)
            .ok_or("Goose file contains no tables")?,
    };
    let src = db
        .open_table(&name, Some(&name))
        .map_err(|e| format!("{e}"))?;
    Ok((db, src))
}

fn scan_all_checksum(
    source: &dyn TableSource,
    projection: Option<&[usize]>,
    filters: &[Expr],
) -> EvalResult<(u64, u64)> {
    let (morsels, _) = source
        .plan_morsels(projection, filters, 65_536)
        .map_err(|e| format!("{e}"))?;
    let mut rows = 0u64;
    let mut csum = 0u64;
    for m in &morsels {
        source
            .read_morsel_streaming(m, 65_536, usize::MAX, &mut |batch| {
                rows += batch.active_rows() as u64;
                csum = csum.wrapping_add(checksum_batch(&batch));
                Ok(true)
            })
            .map_err(|e| format!("{e}"))?;
    }
    Ok((rows, csum))
}

fn cmd_inspect(goose: &Path) -> EvalResult<()> {
    let file_bytes = std::fs::metadata(goose)?.len();
    let t_open = Instant::now();
    let db = GooseDb::inspect_location(&goose.to_string_lossy(), StorageCredentials::default())
        .map_err(|e| format!("{e}"))?;
    let table_list = db.tables().map_err(|e| format!("{e}"))?;
    let mut opened = Vec::with_capacity(table_list.len());
    for (name, _) in table_list {
        let src = db
            .open_table(&name, Some(&name))
            .map_err(|e| format!("{e}"))?;
        let _ = src.plan_morsels(Some(&[0]), &[], 65_536);
        opened.push((name, src));
    }
    let open_to_scan_ms = t_open.elapsed().as_secs_f64() * 1e3;
    let catalog_compressed_bytes = db.catalog_compressed_bytes();
    let catalog_uncompressed_bytes = db.catalog_uncompressed_bytes();
    let page_index_bytes = db.page_index_bytes();
    let stats = db.storage_stats();
    let mut tables = Vec::new();
    for (name, src) in opened {
        let rows = src.estimated_row_count().map_or(0, |e| e.costing_value());
        tables.push(TableInspect {
            name,
            rows,
            columns: src.schema().len(),
            storage_bytes: src.estimated_size_bytes().unwrap_or(0),
        });
    }
    let report = InspectReport {
        path: goose.display().to_string(),
        file_bytes,
        format_version: db.format_version(),
        stripes: stats.stripes,
        catalog_compressed_bytes,
        catalog_uncompressed_bytes,
        page_index_bytes,
        catalog_plus_page_index_bytes: catalog_compressed_bytes.saturating_add(page_index_bytes),
        page_index_pct: if file_bytes > 0 {
            100.0 * page_index_bytes as f64 / file_bytes as f64
        } else {
            0.0
        },
        open_to_scan_ms,
        tables,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn sample_column_thresholds(
    src: &GooseTableSource,
    col_idx: usize,
    selectivities: &[f64],
) -> EvalResult<(u64, Vec<(f64, ScalarValue)>)> {
    let dt = src.schema().field(col_idx).data_type.clone();
    let (morsels, _) = src
        .plan_morsels(Some(&[col_idx]), &[], 65_536)
        .map_err(|e| format!("{e}"))?;
    let mut total_rows = 0u64;
    let mut sample: Vec<i128> = Vec::new();
    let mut stride = 1usize;
    let mut seen = 0usize;
    for m in &morsels {
        src.read_morsel_streaming(m, 65_536, usize::MAX, &mut |batch| {
            let flat = batch.columns[0].to_flat();
            let nulls = flat.nulls();
            total_rows += batch.num_rows as u64;
            let mut push_val = |v: i128| {
                seen += 1;
                if seen.is_multiple_of(stride) {
                    sample.push(v);
                    if sample.len() >= 200_000 {
                        // Downsample by 2x to cap memory on SF100 tables.
                        let mut keep = Vec::with_capacity(sample.len() / 2);
                        for (k, &val) in sample.iter().enumerate() {
                            if k % 2 == 0 {
                                keep.push(val);
                            }
                        }
                        sample = keep;
                        stride *= 2;
                    }
                }
            };
            match &flat {
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                    for (i, &v) in values.as_slice().iter().enumerate() {
                        if nulls.is_none_or(|b| b.is_set(i)) {
                            push_val(i128::from(v));
                        }
                    }
                }
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                    for (i, &v) in values.as_slice().iter().enumerate() {
                        if nulls.is_none_or(|b| b.is_set(i)) {
                            push_val(i128::from(v));
                        }
                    }
                }
                FlatVector::Decimal128 { values, .. } => {
                    for (i, &v) in values.as_slice().iter().enumerate() {
                        if nulls.is_none_or(|b| b.is_set(i)) {
                            push_val(v);
                        }
                    }
                }
                _ => {}
            }
            Ok(true)
        })
        .map_err(|e| format!("{e}"))?;
    }
    if sample.is_empty() {
        return Err("Unsupported or all-null column for pruning sweep".into());
    }
    sample.sort_unstable();
    let mut out = Vec::with_capacity(selectivities.len());
    for &sel in selectivities {
        let idx = ((sample.len() as f64 - 1.0) * sel.clamp(0.0, 1.0)).round() as usize;
        let raw = sample[idx.min(sample.len() - 1)];
        let scalar = match dt {
            DataType::Int32 => ScalarValue::Int32(raw as i32),
            DataType::Date32 => ScalarValue::Date32(raw as i32),
            DataType::Int64 => ScalarValue::Int64(raw as i64),
            DataType::TimestampMicros => ScalarValue::TimestampMicros(raw as i64),
            DataType::Decimal(p, s) => ScalarValue::Decimal128(raw, p, s),
            _ => return Err(format!("Unsupported sweep column type {dt:?}").into()),
        };
        out.push((sel, scalar));
    }
    Ok((total_rows, out))
}

fn cmd_pruning_sweep(
    goose: &Path,
    parquet: Option<&Path>,
    table: Option<&str>,
    col: &str,
    selectivities_str: &str,
    iters: usize,
    out_json: Option<&Path>,
) -> EvalResult<()> {
    let file_bytes = std::fs::metadata(goose)?.len();
    let (db, src) = open_goose_table(goose, table)?;
    let tname = src.name().to_owned();
    let page_index_bytes = db.page_index_bytes();
    let col_idx = src
        .schema()
        .index_of(col)
        .ok_or_else(|| format!("Column '{col}' not found in table '{tname}'"))?;
    let field = src.schema().field(col_idx).clone();
    let selectivities: Vec<f64> = selectivities_str
        .split(',')
        .map(|s| s.trim().parse::<f64>())
        .collect::<Result<Vec<_>, _>>()?;
    let (total_rows, thresholds) = sample_column_thresholds(&src, col_idx, &selectivities)?;

    let pq_src = match parquet {
        Some(p) => Some(
            ParquetTableSource::open(&tname, vec![p.to_path_buf()]).map_err(|e| format!("{e}"))?,
        ),
        None => None,
    };

    let mut points = Vec::new();
    for (target_sel, threshold) in thresholds {
        let filter = goose_ir::col(&field.name).lte(Expr::Literal(threshold.clone()));
        let mut g_times = Vec::with_capacity(iters);
        let mut rows_matched = 0u64;
        let mut total_pages = 0u64;
        let mut pruned_pages = 0u64;
        let mut bytes_read = 0u64;
        for _ in 0..iters {
            let fresh = db
                .open_table(&tname, Some(&tname))
                .map_err(|e| format!("{e}"))?;
            let t0 = Instant::now();
            let (rows, _) = scan_all_checksum(&fresh, None, std::slice::from_ref(&filter))?;
            let dt_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let m = fresh.scan_metrics();
            rows_matched = rows;
            total_pages = m.total_pages;
            pruned_pages = m.pruned_pages;
            bytes_read = m.bytes_read;
            g_times.push(dt_ms);
        }

        let pq_wall = if let Some(pq) = &pq_src {
            let mut p_times = Vec::with_capacity(iters);
            for _ in 0..iters {
                let t0 = Instant::now();
                let (p_rows, _) = scan_all_checksum(pq, None, std::slice::from_ref(&filter))?;
                let dt_ms = t0.elapsed().as_secs_f64() * 1000.0;
                if p_rows != rows_matched {
                    return Err(format!(
                        "Row mismatch at selectivity {target_sel}: goose={rows_matched} vs parquet={p_rows}"
                    )
                    .into());
                }
                p_times.push(dt_ms);
            }
            Some(median(p_times))
        } else {
            None
        };

        points.push(SweepPoint {
            target_selectivity: target_sel,
            threshold: format!("{threshold:?}"),
            actual_selectivity: if total_rows > 0 {
                rows_matched as f64 / total_rows as f64
            } else {
                0.0
            },
            rows_matched,
            total_rows,
            total_pages,
            pruned_pages,
            pages_skipped_pct: if total_pages > 0 {
                100.0 * pruned_pages as f64 / total_pages as f64
            } else {
                0.0
            },
            bytes_read,
            bytes_read_pct_of_file: if file_bytes > 0 {
                100.0 * bytes_read as f64 / file_bytes as f64
            } else {
                0.0
            },
            goose_wall_ms: median(g_times),
            parquet_wall_ms: pq_wall,
        });
    }

    let report = SweepReport {
        goose_path: goose.display().to_string(),
        parquet_path: parquet.map(|p| p.display().to_string()),
        file_bytes,
        page_index_bytes,
        column: col.to_owned(),
        points,
    };
    let json = serde_json::to_string_pretty(&report)?;
    println!("{json}");
    if let Some(p) = out_json {
        std::fs::write(p, json)?;
    }
    Ok(())
}

fn cmd_part_b(
    parquet: &Path,
    goose: &Path,
    table: &str,
    iters: usize,
    lookups: usize,
    out_json: Option<&Path>,
) -> EvalResult<()> {
    let pq_src =
        ParquetTableSource::open(table, vec![parquet.to_path_buf()]).map_err(|e| format!("{e}"))?;
    let schema = pq_src.schema().clone();
    let parquet_bytes = std::fs::metadata(parquet)?.len();

    // Load Parquet into memory once for timed single-thread write into Goose v2.
    let (pq_morsels, _) = pq_src
        .plan_morsels(None, &[], 65_536)
        .map_err(|e| format!("{e}"))?;
    let mut input_batches: Vec<RowVector> = Vec::new();
    for m in &pq_morsels {
        pq_src
            .read_morsel_streaming(m, 65_536, usize::MAX, &mut |b| {
                input_batches.push(b);
                Ok(true)
            })
            .map_err(|e| format!("{e}"))?;
    }
    if goose.exists() {
        std::fs::remove_file(goose)?;
    }
    let t_write = Instant::now();
    GooseDb::append_batches(goose, table, &schema, &input_batches).map_err(|e| format!("{e}"))?;
    let write_goose_ms = t_write.elapsed().as_secs_f64() * 1000.0;
    drop(input_batches);

    let goose_bytes = std::fs::metadata(goose)?.len();
    let (db, _) = open_goose_table(goose, Some(table))?;
    let page_index_bytes = db.page_index_bytes();

    // Full-scan with identical decode-to-memory + deterministic checksum.
    let mut g_scan_ms = Vec::with_capacity(iters);
    let mut g_bytes_read = 0u64;
    let mut g_csum = 0u64;
    let mut total_rows = 0u64;
    for _ in 0..iters {
        let fresh = db
            .open_table(table, Some(table))
            .map_err(|e| format!("{e}"))?;
        let t0 = Instant::now();
        let (rows, csum) = scan_all_checksum(&fresh, None, &[])?;
        g_scan_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        g_bytes_read = fresh.scan_metrics().bytes_read;
        g_csum = csum;
        total_rows = rows;
    }

    let mut p_scan_ms = Vec::with_capacity(iters);
    let mut p_csum = 0u64;
    for _ in 0..iters {
        let t0 = Instant::now();
        let (_, csum) = scan_all_checksum(&pq_src, None, &[])?;
        p_scan_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        p_csum = csum;
    }

    // Point lookups using equality predicate on column 0 (key) projecting 1 col and 3 cols.
    let key_field = schema.field(0).clone();
    let key_col_idx = 0usize;
    let proj_1 = vec![0usize];
    let proj_3: Vec<usize> = (0..schema.len().min(3)).collect();

    // Sample `lookups` real keys from the table.
    let (_, key_samples) = {
        let src = db
            .open_table(table, Some(table))
            .map_err(|e| format!("{e}"))?;
        let mut keys = Vec::with_capacity(lookups);
        let step = (total_rows as usize / lookups.max(1)).max(1);
        let mut row_i = 0usize;
        let (ms, _) = src
            .plan_morsels(Some(&[key_col_idx]), &[], 65_536)
            .map_err(|e| format!("{e}"))?;
        for m in &ms {
            src.read_morsel_streaming(m, 65_536, usize::MAX, &mut |b| {
                for r in 0..b.num_rows {
                    if row_i.is_multiple_of(step)
                        && keys.len() < lookups
                        && !b.columns[0].is_null(r)
                    {
                        keys.push(b.columns[0].get_scalar(r));
                    }
                    row_i += 1;
                }
                Ok(keys.len() < lookups)
            })
            .map_err(|e| format!("{e}"))?;
            if keys.len() >= lookups {
                break;
            }
        }
        (total_rows, keys)
    };

    let run_lookups = |proj: &[usize]| -> EvalResult<(f64, f64, f64)> {
        let mut lat_us = Vec::with_capacity(key_samples.len());
        let mut total_bytes = 0u64;
        for k in &key_samples {
            let filter = goose_ir::col(&key_field.name).eq(Expr::Literal(k.clone()));
            let fresh = db
                .open_table(table, Some(table))
                .map_err(|e| format!("{e}"))?;
            let t0 = Instant::now();
            let _ = scan_all_checksum(&fresh, Some(proj), std::slice::from_ref(&filter))?;
            lat_us.push(t0.elapsed().as_secs_f64() * 1e6);
            total_bytes += fresh.scan_metrics().bytes_read;
        }
        let avg_b = if key_samples.is_empty() {
            0.0
        } else {
            total_bytes as f64 / key_samples.len() as f64
        };
        Ok((
            percentile(lat_us.clone(), 0.50),
            percentile(lat_us, 0.99),
            avg_b,
        ))
    };

    let (l1_p50, l1_p99, l1_bytes) = run_lookups(&proj_1)?;
    let (l3_p50, l3_p99, l3_bytes) = run_lookups(&proj_3)?;

    let report = PartBReport {
        parquet_path: parquet.display().to_string(),
        goose_path: goose.display().to_string(),
        rows: total_rows,
        columns: schema.len(),
        parquet_bytes,
        goose_bytes,
        page_index_bytes,
        size_ratio_vs_parquet: goose_bytes as f64 / parquet_bytes.max(1) as f64,
        write_goose_ms,
        goose_scan_ms: median(g_scan_ms),
        goose_scan_bytes_read: g_bytes_read,
        goose_checksum: g_csum,
        parquet_scan_ms: median(p_scan_ms),
        parquet_checksum: p_csum,
        checksum_match: g_csum == p_csum,
        lookup_1col_p50_us: l1_p50,
        lookup_1col_p99_us: l1_p99,
        lookup_1col_avg_bytes: l1_bytes,
        lookup_3col_p50_us: l3_p50,
        lookup_3col_p99_us: l3_p99,
        lookup_3col_avg_bytes: l3_bytes,
    };
    let json = serde_json::to_string_pretty(&report)?;
    println!("{json}");
    if let Some(p) = out_json {
        std::fs::write(p, json)?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
struct OsIoDelta {
    rchar_bytes: u64,
    read_bytes: u64,
    syscr: u64,
}

#[cfg(target_os = "linux")]
fn read_proc_self_io() -> Option<OsIoDelta> {
    let text = fs::read_to_string("/proc/self/io").ok()?;
    let mut rchar = 0u64;
    let mut read_b = 0u64;
    let mut syscr = 0u64;
    for line in text.lines() {
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let val = v.trim().parse::<u64>().unwrap_or(0);
        match k.trim() {
            "rchar" => rchar = val,
            "read_bytes" => read_b = val,
            "syscr" => syscr = val,
            _ => {}
        }
    }
    Some(OsIoDelta {
        rchar_bytes: rchar,
        read_bytes: read_b,
        syscr,
    })
}

#[cfg(not(target_os = "linux"))]
fn read_proc_self_io() -> Option<OsIoDelta> {
    None
}

fn diff_os_io(before: Option<OsIoDelta>, after: Option<OsIoDelta>) -> Option<OsIoDelta> {
    let (b, a) = (before?, after?);
    Some(OsIoDelta {
        rchar_bytes: a.rchar_bytes.saturating_sub(b.rchar_bytes),
        read_bytes: a.read_bytes.saturating_sub(b.read_bytes),
        syscr: a.syscr.saturating_sub(b.syscr),
    })
}

#[cfg(unix)]
fn cpu_time_ms() -> f64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: `getrusage(RUSAGE_SELF, ptr)` writes into the valid `rusage` struct.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if rc != 0 {
        return 0.0;
    }
    // SAFETY: `rc == 0` guarantees `usage` was initialized by the kernel.
    let u = unsafe { usage.assume_init() };
    let user_ms = (u.ru_utime.tv_sec as f64) * 1_000.0 + (u.ru_utime.tv_usec as f64) / 1_000.0;
    let sys_ms = (u.ru_stime.tv_sec as f64) * 1_000.0 + (u.ru_stime.tv_usec as f64) / 1_000.0;
    user_ms + sys_ms
}

#[cfg(not(unix))]
fn cpu_time_ms() -> f64 {
    0.0
}

#[cfg(unix)]
fn peak_rss_mib() -> f64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: `getrusage(RUSAGE_SELF, ptr)` writes into the valid `rusage` struct.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if rc != 0 {
        return 0.0;
    }
    // SAFETY: `rc == 0` guarantees `usage` was initialized by the kernel.
    let u = unsafe { usage.assume_init() };
    #[cfg(target_os = "macos")]
    {
        u.ru_maxrss as f64 / (1024.0 * 1024.0)
    }
    #[cfg(not(target_os = "macos"))]
    {
        u.ru_maxrss as f64 / 1024.0
    }
}

#[cfg(not(unix))]
fn peak_rss_mib() -> f64 {
    0.0
}

struct ParquetMetaStats {
    file_bytes: u64,
    footer_bytes: u64,
    page_index_bytes: u64,
    row_groups: usize,
}

fn parquet_metadata_stats(path: &Path) -> EvalResult<ParquetMetaStats> {
    let file_bytes = fs::metadata(path)?.len();
    let mut f = File::open(path)?;
    let footer_bytes = if file_bytes >= 8 {
        f.seek(SeekFrom::End(-8))?;
        let mut tail = [0u8; 8];
        f.read_exact(&mut tail)?;
        u64::from(u32::from_le_bytes(tail[0..4].try_into().unwrap())) + 8
    } else {
        0
    };
    f.seek(SeekFrom::Start(0))?;
    let reader = SerializedFileReader::new(f)?;
    let meta = reader.metadata();
    let mut page_index_bytes = 0u64;
    for rg in meta.row_groups() {
        for col in rg.columns() {
            if let Some(len) = col.column_index_length() {
                page_index_bytes = page_index_bytes.saturating_add(len.max(0) as u64);
            }
            if let Some(len) = col.offset_index_length() {
                page_index_bytes = page_index_bytes.saturating_add(len.max(0) as u64);
            }
        }
    }
    Ok(ParquetMetaStats {
        file_bytes,
        footer_bytes,
        page_index_bytes,
        row_groups: meta.num_row_groups(),
    })
}

fn scan_parallel_checksum(
    source: &dyn TableSource,
    projection: Option<&[usize]>,
    filters: &[Expr],
    threads: usize,
) -> EvalResult<(u64, u64, ScanPlanStats)> {
    let (morsels, plan_stats) = source
        .plan_morsels_for_drivers(projection, filters, &[], 65_536, threads.max(1))
        .map_err(|e| format!("{e}"))?;
    source.arm_morsels(&morsels);
    let workers = threads.max(1).min(morsels.len().max(1));
    if workers <= 1 {
        let mut rows = 0u64;
        let mut csum = 0u64;
        for m in &morsels {
            source
                .read_morsel_streaming(m, 65_536, usize::MAX, &mut |batch| {
                    rows += batch.active_rows() as u64;
                    csum = csum.wrapping_add(checksum_batch(&batch));
                    Ok(true)
                })
                .map_err(|e| format!("{e}"))?;
        }
        return Ok((rows, csum, plan_stats));
    }

    let next_idx = AtomicUsize::new(0);
    let total_rows = AtomicU64::new(0);
    let total_csum = AtomicU64::new(0);
    let err_slot: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);
    std::thread::scope(|s| {
        for _ in 0..workers {
            s.spawn(|| {
                let mut local_rows = 0u64;
                let mut local_csum = 0u64;
                loop {
                    let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                    if idx >= morsels.len() {
                        break;
                    }
                    if let Err(e) =
                        source.read_morsel_streaming(&morsels[idx], 65_536, usize::MAX, &mut |b| {
                            local_rows += b.active_rows() as u64;
                            local_csum = local_csum.wrapping_add(checksum_batch(&b));
                            Ok(true)
                        })
                    {
                        let mut guard = err_slot.lock().unwrap();
                        if guard.is_none() {
                            *guard = Some(format!("{e}"));
                        }
                        break;
                    }
                }
                total_rows.fetch_add(local_rows, Ordering::Relaxed);
                total_csum.fetch_add(local_csum, Ordering::Relaxed);
            });
        }
    });
    if let Some(err) = err_slot.into_inner().unwrap() {
        return Err(err.into());
    }
    Ok((
        total_rows.load(Ordering::Relaxed),
        total_csum.load(Ordering::Relaxed),
        plan_stats,
    ))
}

fn parse_parquet_compression(
    profile: ProfileArg,
    override_str: Option<&str>,
) -> EvalResult<Compression> {
    if let Some(s) = override_str {
        return match s.to_ascii_lowercase().as_str() {
            "zstd" | "zstd3" => Ok(Compression::ZSTD(ZstdLevel::try_new(3)?)),
            "zstd6" => Ok(Compression::ZSTD(ZstdLevel::try_new(6)?)),
            "snappy" => Ok(Compression::SNAPPY),
            "none" | "uncompressed" => Ok(Compression::UNCOMPRESSED),
            other => Err(format!("Unsupported --parquet-compression '{other}'").into()),
        };
    }
    match profile {
        ProfileArg::Balanced => Ok(Compression::ZSTD(ZstdLevel::try_new(3)?)),
        ProfileArg::FastQuery => Ok(Compression::SNAPPY),
        ProfileArg::CompactArchive => Ok(Compression::ZSTD(ZstdLevel::try_new(6)?)),
    }
}

fn build_parquet_props(
    profile: ProfileArg,
    compression_override: Option<&str>,
    row_group_rows: usize,
    page_rows: Option<usize>,
    bloom_filter: bool,
    schema: &goose_ir::Schema,
) -> EvalResult<WriterProperties> {
    let compression = parse_parquet_compression(profile, compression_override)?;
    let row_group_rows = row_group_rows.max(1);
    let mut b = WriterProperties::builder()
        .set_compression(compression)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(row_group_rows))
        .set_dictionary_enabled(true)
        .set_dictionary_page_size_limit(PARQUET_DICT_PAGE_BYTES)
        .set_bloom_filter_enabled(bloom_filter);
    if let Some(pr) = page_rows {
        b = b.set_data_page_row_count_limit(pr.max(1));
    }
    for field in &schema.fields {
        let col_path = ColumnPath::from(field.name.clone());
        let target_page = row_group_rows.saturating_mul(field.data_type.nominal_byte_width()) / 8;
        let page = target_page.clamp(PARQUET_MIN_DATA_PAGE_BYTES, PARQUET_MAX_DATA_PAGE_BYTES);
        let page = (page + 32 * 1024) / (64 * 1024) * (64 * 1024);
        b = b.set_column_data_page_size_limit(col_path.clone(), page.max(1024));
        if profile == ProfileArg::CompactArchive && field.data_type.is_float() {
            b = b.set_column_encoding(col_path, Encoding::BYTE_STREAM_SPLIT);
        }
    }
    Ok(b.build())
}

fn build_goose_options(
    profile: ProfileArg,
    compression_override: Option<&str>,
    stripe_rows: usize,
    page_rows: usize,
) -> GooseWriteOptions {
    GooseWriteOptions {
        profile: profile.to_encoder_profile(),
        compression: compression_override.map(str::to_owned),
        stripe_rows: Some(stripe_rows),
        page_rows: Some(page_rows),
        ..GooseWriteOptions::default()
    }
}

#[derive(Serialize)]
struct DualTableManifest {
    table: String,
    rows: u64,
    columns: usize,
    parquet_bytes: Option<u64>,
    parquet_footer_bytes: Option<u64>,
    parquet_page_index_bytes: Option<u64>,
    parquet_row_groups: Option<usize>,
    write_parquet_ms: Option<f64>,
    goose_bytes: Option<u64>,
    goose_catalog_bytes: Option<u64>,
    goose_page_index_bytes: Option<u64>,
    goose_stripes: Option<usize>,
    write_goose_ms: Option<f64>,
    size_ratio_vs_parquet: Option<f64>,
}

#[derive(Serialize)]
struct DualConvertManifest {
    input_dir: String,
    output_dir: String,
    format: String,
    parquet_profile: String,
    parquet_compression: Option<String>,
    parquet_row_group_rows: usize,
    parquet_bloom_filter: bool,
    goose_profile: String,
    goose_compression: Option<String>,
    goose_stripe_rows: usize,
    goose_page_rows: usize,
    total_rows: u64,
    total_parquet_bytes: u64,
    total_goose_bytes: u64,
    total_size_ratio: Option<f64>,
    tables: BTreeMap<String, DualTableManifest>,
}

#[expect(
    clippy::too_many_arguments,
    reason = "CLI command handler forwards explicit dual-format writer options"
)]
fn cmd_dual_convert(
    input: &Path,
    out: &Path,
    format: OutputFormat,
    tables_filter: Option<&str>,
    parquet_profile: ProfileArg,
    parquet_compression: Option<&str>,
    parquet_row_group_rows: usize,
    parquet_page_rows: Option<usize>,
    parquet_bloom_filter: bool,
    goose_profile: ProfileArg,
    goose_compression: Option<&str>,
    goose_stripe_rows: usize,
    goose_page_rows: usize,
) -> EvalResult<()> {
    let filter_set: Option<std::collections::HashSet<String>> = tables_filter.map(|s| {
        s.split(',')
            .map(|t| t.trim().to_owned())
            .filter(|t| !t.is_empty())
            .collect()
    });
    let mut sources: Vec<(String, PathBuf)> = Vec::new();
    for entry in fs::read_dir(input)? {
        let entry = entry?;
        let p = entry.path();
        if p.extension().and_then(|e| e.to_str()) == Some("parquet") {
            let tname = p
                .file_stem()
                .and_then(|s| s.to_str())
                .ok_or("Invalid parquet filename")?
                .to_owned();
            if filter_set.as_ref().is_none_or(|set| set.contains(&tname)) {
                sources.push((tname, p));
            }
        }
    }
    sources.sort_by(|a, b| a.0.cmp(&b.0));
    if sources.is_empty() {
        return Err(format!("No matching *.parquet files found in {}", input.display()).into());
    }

    fs::create_dir_all(out)?;
    let pq_dir = out.join("parquet");
    let gs_dir = out.join("goose");
    if format.writes_parquet() {
        fs::create_dir_all(&pq_dir)?;
    }
    if format.writes_goose() {
        fs::create_dir_all(&gs_dir)?;
    }

    let goose_opts = build_goose_options(
        goose_profile,
        goose_compression,
        goose_stripe_rows,
        goose_page_rows,
    );

    let mut table_manifests = BTreeMap::new();
    let mut total_rows = 0u64;
    let mut total_pq_bytes = 0u64;
    let mut total_gs_bytes = 0u64;

    for (tname, src_path) in sources {
        let src_file = File::open(&src_path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(src_file)?.with_batch_size(65_536);
        let arrow_schema = builder.schema().clone();
        let goose_schema = std::sync::Arc::new(
            schema_from_arrow(arrow_schema.as_ref()).map_err(|e| format!("{e}"))?,
        );
        let reader = builder.build()?;

        let pq_out_path = pq_dir.join(format!("{tname}.parquet"));
        let gs_out_path = gs_dir.join(format!("{tname}.goose"));

        let mut pq_writer = if format.writes_parquet() {
            let pq_props = build_parquet_props(
                parquet_profile,
                parquet_compression,
                parquet_row_group_rows,
                parquet_page_rows,
                parquet_bloom_filter,
                &goose_schema,
            )?;
            Some(ArrowWriter::try_new(
                File::create(&pq_out_path)?,
                arrow_schema.clone(),
                Some(pq_props),
            )?)
        } else {
            None
        };
        let mut gs_file_writer = if format.writes_goose() {
            if gs_out_path.exists() {
                fs::remove_file(&gs_out_path)?;
            }
            Some(GooseFileWriter::create(&gs_out_path).map_err(|e| format!("{e}"))?)
        } else {
            None
        };
        let mut gs_table_writer = match gs_file_writer.as_mut() {
            Some(fw) => Some(
                fw.begin_table(&tname, &goose_schema, goose_opts.clone(), &[])
                    .map_err(|e| format!("{e}"))?,
            ),
            None => None,
        };

        let mut rows = 0u64;
        let mut pq_ms = 0.0f64;
        let mut gs_ms = 0.0f64;
        for batch_res in reader {
            let batch = batch_res?;
            if batch.num_rows() == 0 {
                continue;
            }
            rows += batch.num_rows() as u64;
            if let Some(w) = pq_writer.as_mut() {
                let t0 = Instant::now();
                w.write(&batch)?;
                pq_ms += t0.elapsed().as_secs_f64() * 1_000.0;
            }
            if let Some(tw) = gs_table_writer.as_mut() {
                let t0 = Instant::now();
                let rv = record_batch_to_row_vector(&batch, &goose_schema)
                    .map_err(|e| format!("{e}"))?;
                tw.write_batch(&rv).map_err(|e| format!("{e}"))?;
                gs_ms += t0.elapsed().as_secs_f64() * 1_000.0;
            }
        }
        if let Some(w) = pq_writer {
            let t0 = Instant::now();
            w.close()?;
            pq_ms += t0.elapsed().as_secs_f64() * 1_000.0;
        }
        if let Some(tw) = gs_table_writer {
            let t0 = Instant::now();
            tw.finish().map_err(|e| format!("{e}"))?;
            gs_ms += t0.elapsed().as_secs_f64() * 1_000.0;
        }
        if let Some(fw) = gs_file_writer {
            let t0 = Instant::now();
            fw.finish().map_err(|e| format!("{e}"))?;
            gs_ms += t0.elapsed().as_secs_f64() * 1_000.0;
        }

        let pq_meta = if format.writes_parquet() {
            Some(parquet_metadata_stats(&pq_out_path)?)
        } else {
            None
        };
        let (gs_bytes, gs_cat, gs_pgi, gs_stripes) = if format.writes_goose() {
            let sz = fs::metadata(&gs_out_path)?.len();
            let db = GooseDb::inspect_location(
                &gs_out_path.to_string_lossy(),
                StorageCredentials::default(),
            )
            .map_err(|e| format!("{e}"))?;
            (
                Some(sz),
                Some(db.catalog_compressed_bytes()),
                Some(db.page_index_bytes()),
                Some(db.storage_stats().stripes),
            )
        } else {
            (None, None, None, None)
        };

        let pq_b = pq_meta.as_ref().map(|m| m.file_bytes);
        if let Some(b) = pq_b {
            total_pq_bytes += b;
        }
        if let Some(b) = gs_bytes {
            total_gs_bytes += b;
        }
        total_rows += rows;
        let ratio = match (gs_bytes, pq_b) {
            (Some(g), Some(p)) if p > 0 => Some(g as f64 / p as f64),
            _ => None,
        };
        eprintln!(
            "dual-convert {:<24} rows={:>10}  pq={:>8.2} MiB  goose={:>8.2} MiB  ratio={}",
            tname,
            rows,
            pq_b.unwrap_or(0) as f64 / 1_048_576.0,
            gs_bytes.unwrap_or(0) as f64 / 1_048_576.0,
            ratio.map_or_else(|| "n/a".into(), |r| format!("{r:.3}x")),
        );
        table_manifests.insert(
            tname.clone(),
            DualTableManifest {
                table: tname,
                rows,
                columns: goose_schema.len(),
                parquet_bytes: pq_b,
                parquet_footer_bytes: pq_meta.as_ref().map(|m| m.footer_bytes),
                parquet_page_index_bytes: pq_meta.as_ref().map(|m| m.page_index_bytes),
                parquet_row_groups: pq_meta.as_ref().map(|m| m.row_groups),
                write_parquet_ms: format.writes_parquet().then_some(pq_ms),
                goose_bytes: gs_bytes,
                goose_catalog_bytes: gs_cat,
                goose_page_index_bytes: gs_pgi,
                goose_stripes: gs_stripes,
                write_goose_ms: format.writes_goose().then_some(gs_ms),
                size_ratio_vs_parquet: ratio,
            },
        );
    }

    let manifest = DualConvertManifest {
        input_dir: input.display().to_string(),
        output_dir: out.display().to_string(),
        format: format.as_str().to_owned(),
        parquet_profile: parquet_profile.as_str().to_owned(),
        parquet_compression: parquet_compression.map(str::to_owned),
        parquet_row_group_rows,
        parquet_bloom_filter,
        goose_profile: goose_profile.as_str().to_owned(),
        goose_compression: goose_compression.map(str::to_owned),
        goose_stripe_rows,
        goose_page_rows,
        total_rows,
        total_parquet_bytes: total_pq_bytes,
        total_goose_bytes: total_gs_bytes,
        total_size_ratio: (total_pq_bytes > 0 && total_gs_bytes > 0)
            .then_some(total_gs_bytes as f64 / total_pq_bytes as f64),
        tables: table_manifests,
    };
    let json = serde_json::to_string_pretty(&manifest)?;
    fs::write(out.join("manifest.json"), &json)?;
    println!("{json}");
    Ok(())
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
struct StoreIoSnapshot {
    head_requests: u64,
    get_requests: u64,
    total_requests: u64,
    bytes_requested: u64,
    bytes_transferred: u64,
    range_reads: u64,
    coalesced_ranges: u64,
    striped_subrequests: u64,
    io_wait_ms: f64,
}

impl StoreIoSnapshot {
    fn accumulate(&mut self, other: Self) {
        self.head_requests = self.head_requests.saturating_add(other.head_requests);
        self.get_requests = self.get_requests.saturating_add(other.get_requests);
        self.total_requests = self.total_requests.saturating_add(other.total_requests);
        self.bytes_requested = self.bytes_requested.saturating_add(other.bytes_requested);
        self.bytes_transferred = self
            .bytes_transferred
            .saturating_add(other.bytes_transferred);
        self.range_reads = self.range_reads.saturating_add(other.range_reads);
        self.coalesced_ranges = self.coalesced_ranges.saturating_add(other.coalesced_ranges);
        self.striped_subrequests = self
            .striped_subrequests
            .saturating_add(other.striped_subrequests);
        self.io_wait_ms += other.io_wait_ms;
    }
}

/// Thin `ObjectStore` decorator that tracks `HEAD`/`stat` calls alongside `ObjectStoreMetrics`
/// (`GET` count, requested/transferred bytes, coalesced ranges, and I/O wait time) without
/// altering underlying transport or suffix-read behavior.
struct CountingObjectStore {
    inner: Arc<dyn ObjectStore>,
    head_requests: AtomicU64,
}

impl CountingObjectStore {
    fn new(inner: Arc<dyn ObjectStore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            head_requests: AtomicU64::new(0),
        })
    }

    fn reset(&self) {
        self.head_requests.store(0, Ordering::Relaxed);
        if let Some(m) = self.inner.metrics() {
            m.reset();
        }
    }

    fn snapshot(&self) -> StoreIoSnapshot {
        let head_requests = self.head_requests.load(Ordering::Relaxed);
        let m = self
            .inner
            .metrics()
            .map(ObjectStoreMetrics::snapshot)
            .unwrap_or_default();
        StoreIoSnapshot {
            head_requests,
            get_requests: m.get_requests,
            total_requests: head_requests.saturating_add(m.get_requests),
            bytes_requested: m.bytes_requested,
            bytes_transferred: m.bytes_transferred,
            range_reads: m.range_reads,
            coalesced_ranges: m.coalesced_ranges,
            striped_subrequests: m.striped_subrequests,
            io_wait_ms: m.io_wait_ns as f64 / 1_000_000.0,
        }
    }
}

impl ObjectStore for CountingObjectStore {
    fn authorize_read(&self, key: &str) -> exn::Result<(), IoError> {
        self.inner.authorize_read(key)
    }

    fn authorized_cache_namespace(&self, key: &str) -> exn::Result<Option<String>, IoError> {
        self.inner.authorized_cache_namespace(key)
    }

    fn version_lease_ttl(&self, key: &str) -> Option<std::time::Duration> {
        self.inner.version_lease_ttl(key)
    }

    fn version<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        self.head_requests.fetch_add(1, Ordering::Relaxed);
        self.inner.version(key)
    }

    fn get_with_hint<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
        hint: CacheHint,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        self.inner.get_with_hint(key, start, len, hint)
    }

    fn read_all_with_hint<'a>(
        &'a self,
        key: &'a str,
        hint: CacheHint,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        self.inner.read_all_with_hint(key, hint)
    }

    fn cache_namespace(&self, key: &str) -> Option<String> {
        self.inner.cache_namespace(key)
    }

    fn cache_stats(&self) -> Option<CacheStats> {
        self.inner.cache_stats()
    }

    fn try_read_suffix<'a>(
        &'a self,
        key: &'a str,
        max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, Bytes)>, IoError>> {
        self.inner.try_read_suffix(key, max_bytes)
    }

    fn try_read_suffix_with_metadata<'a>(
        &'a self,
        key: &'a str,
        max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(ObjectReadMetadata, Bytes)>, IoError>> {
        self.inner.try_read_suffix_with_metadata(key, max_bytes)
    }

    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        self.head_requests.fetch_add(1, Ordering::Relaxed);
        self.inner.file_len(key)
    }

    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        self.head_requests.fetch_add(1, Ordering::Relaxed);
        self.inner.file_metadata(key)
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        self.inner.get_range(key, start, len)
    }

    fn get_prefetch_ranges<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        planned_bytes: u64,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        self.inner
            .get_prefetch_ranges(key, ranges, opts, planned_bytes)
    }

    fn get_ranges_coalesced<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        self.inner.get_ranges_coalesced(key, ranges, opts)
    }

    fn get_ranges_coalesced_with_hint<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        hint: CacheHint,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        self.inner
            .get_ranges_coalesced_with_hint(key, ranges, opts, hint)
    }

    fn get_ranges_pinned_with_hint<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        hint: CacheHint,
        expected: ObjectReadMetadata,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        self.inner
            .get_ranges_pinned_with_hint(key, ranges, opts, hint, expected)
    }

    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        self.inner.metrics()
    }
}

fn non_empty_env(names: &[&str]) -> Option<String> {
    let ctx = goose_ir::GlobalContext::current();
    names.iter().find_map(|name| {
        ctx.env_var(name)
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
    })
}

fn remote_bucket_prefix(uri: &str) -> Option<String> {
    let (scheme, rest) = uri.split_once("://")?;
    let authority = rest.split(['/', '?', '#']).next()?;
    if authority.is_empty() {
        return None;
    }
    Some(format!("{}://{authority}", scheme.to_ascii_lowercase()))
}

fn storage_credentials_from_env(locations: &[&str]) -> EvalResult<StorageCredentials> {
    let mut prefixes = BTreeSet::new();
    for loc in locations {
        if is_remote_uri(loc) {
            if let Some(prefix) = remote_bucket_prefix(loc) {
                prefixes.insert(prefix);
            }
        }
    }
    if prefixes.is_empty() {
        return Ok(StorageCredentials::default());
    }

    let endpoint = non_empty_env(&[
        "AWS_ENDPOINT_URL",
        "AWS_ENDPOINT_URL_S3",
        "S3_ENDPOINT",
        "OSS_ENDPOINT",
    ]);
    let access_key = non_empty_env(&["AWS_ACCESS_KEY_ID", "OSS_ACCESS_KEY_ID"]);
    let secret_key = non_empty_env(&["AWS_SECRET_ACCESS_KEY", "OSS_ACCESS_KEY_SECRET"]);
    let session_token = non_empty_env(&["AWS_SESSION_TOKEN"]);
    let region =
        non_empty_env(&["AWS_REGION", "AWS_DEFAULT_REGION"]).unwrap_or_else(|| "us-east-1".into());
    let path_style = non_empty_env(&[
        "S3_PATH_STYLE_ACCESS",
        "AWS_S3_PATH_STYLE_ACCESS",
        "AWS_S3_FORCE_PATH_STYLE",
    ]);

    if access_key.is_some() != secret_key.is_some() {
        return Err(
            "Incomplete S3 credentials in environment: set both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
                .into(),
        );
    }

    let mut pairs: Vec<(String, String)> = Vec::new();
    pairs.push(("s3.region".into(), region));
    if let Some(ep) = endpoint {
        pairs.push(("s3.endpoint".into(), ep));
    }
    if let (Some(ak), Some(sk)) = (access_key, secret_key) {
        pairs.push(("s3.access-key-id".into(), ak));
        pairs.push(("s3.secret-access-key".into(), sk));
    }
    if let Some(tok) = session_token {
        pairs.push(("s3.session-token".into(), tok));
    }
    if let Some(ps) = path_style {
        pairs.push(("s3.path-style-access".into(), ps));
    }

    let entries = prefixes
        .into_iter()
        .map(|prefix| (prefix, pairs.clone(), None))
        .collect();
    StorageCredentials::from_wire_entries(entries).map_err(|e| format!("{e}").into())
}

fn build_counting_store(
    location: &str,
    credentials: &StorageCredentials,
) -> EvalResult<Option<Arc<CountingObjectStore>>> {
    if !is_remote_uri(location) {
        return Ok(None);
    }
    let store =
        OpenDalObjectStore::from_uri(location, credentials.clone()).map_err(|e| format!("{e}"))?;
    Ok(Some(CountingObjectStore::new(Arc::new(store))))
}

fn open_parquet_for_bench(
    location: &str,
    table_name: &str,
    store: Option<&Arc<CountingObjectStore>>,
) -> EvalResult<ParquetTableSource> {
    if let Some(counting) = store {
        let obj_store: Arc<dyn ObjectStore> = Arc::clone(counting) as Arc<dyn ObjectStore>;
        ParquetTableSource::open_keys_with_object_store(
            table_name,
            vec![location.to_owned()],
            obj_store,
            ObjectStoreScanOptions::default(),
        )
        .map_err(|e| format!("{e}").into())
    } else {
        ParquetTableSource::open(table_name, vec![PathBuf::from(location)])
            .map_err(|e| format!("{e}").into())
    }
}

fn open_goose_for_bench(
    location: &str,
    store: Option<&Arc<CountingObjectStore>>,
) -> EvalResult<GooseDb> {
    if let Some(counting) = store {
        let obj_store: Arc<dyn ObjectStore> = Arc::clone(counting) as Arc<dyn ObjectStore>;
        GooseDb::inspect_with_store(location, obj_store).map_err(|e| format!("{e}").into())
    } else {
        GooseDb::inspect_location(location, StorageCredentials::default())
            .map_err(|e| format!("{e}").into())
    }
}

fn parquet_metadata_stats_from_source(
    src: &ParquetTableSource,
    location: &str,
) -> EvalResult<ParquetMetaStats> {
    let f = src
        .files()
        .first()
        .ok_or("ParquetTableSource has no files")?;
    let mut page_index_bytes = 0u64;
    for rg in f.metadata.row_groups() {
        for col in rg.columns() {
            if let Some(len) = col.column_index_length() {
                page_index_bytes = page_index_bytes.saturating_add(len.max(0) as u64);
            }
            if let Some(len) = col.offset_index_length() {
                page_index_bytes = page_index_bytes.saturating_add(len.max(0) as u64);
            }
        }
    }
    let footer_bytes = if let Some(fb) = &f.footer_bytes {
        fb.len() as u64
    } else if !is_remote_uri(location) && f.file_size >= 8 {
        let mut file = File::open(location)?;
        file.seek(SeekFrom::End(-8))?;
        let mut tail = [0u8; 8];
        file.read_exact(&mut tail)?;
        u64::from(u32::from_le_bytes(tail[0..4].try_into().unwrap())) + 8
    } else {
        0
    };
    Ok(ParquetMetaStats {
        file_bytes: f.file_size,
        footer_bytes,
        page_index_bytes,
        row_groups: f.metadata.num_row_groups(),
    })
}

#[derive(Serialize)]
struct OpenStorageSummary {
    table: String,
    rows: u64,
    columns: usize,
    parquet_bytes: u64,
    parquet_footer_bytes: u64,
    parquet_page_index_bytes: u64,
    parquet_row_groups: usize,
    parquet_open_ms: f64,
    parquet_open_io: Option<StoreIoSnapshot>,
    parquet_open_os_io: Option<OsIoDelta>,
    goose_bytes: u64,
    goose_catalog_bytes: u64,
    goose_page_index_bytes: u64,
    goose_stripes: usize,
    goose_open_ms: f64,
    goose_open_io: Option<StoreIoSnapshot>,
    goose_open_os_io: Option<OsIoDelta>,
    size_ratio_vs_parquet: f64,
}

#[derive(Serialize)]
struct FullScanCase {
    name: String,
    projected_cols: usize,
    rows: u64,
    parquet_wall_ms: f64,
    parquet_cpu_ms: f64,
    parquet_bytes_read: u64,
    parquet_mrows_per_s: f64,
    parquet_os_io: Option<OsIoDelta>,
    parquet_store_io: Option<StoreIoSnapshot>,
    goose_wall_ms: f64,
    goose_cpu_ms: f64,
    goose_bytes_read: u64,
    goose_mrows_per_s: f64,
    goose_os_io: Option<OsIoDelta>,
    goose_store_io: Option<StoreIoSnapshot>,
    wall_ratio: f64,
    io_ratio: f64,
    checksum_match: bool,
}

#[derive(Serialize)]
struct SelectiveBenchPoint {
    column: String,
    target_selectivity: f64,
    threshold: String,
    rows_matched: u64,
    total_rows: u64,
    actual_selectivity: f64,
    rows_skipped_pct: f64,
    parquet_wall_ms: f64,
    parquet_cpu_ms: f64,
    parquet_bytes_read: u64,
    parquet_bytes_pct_of_file: f64,
    parquet_total_rgs: usize,
    parquet_pruned_rgs: usize,
    parquet_os_io: Option<OsIoDelta>,
    parquet_store_io: Option<StoreIoSnapshot>,
    goose_wall_ms: f64,
    goose_cpu_ms: f64,
    goose_bytes_read: u64,
    goose_bytes_pct_of_file: f64,
    goose_total_stripes: usize,
    goose_pruned_stripes: usize,
    goose_total_pages: u64,
    goose_pruned_pages: u64,
    goose_pages_skipped_pct: f64,
    goose_os_io: Option<OsIoDelta>,
    goose_store_io: Option<StoreIoSnapshot>,
    wall_ratio: f64,
    io_ratio: f64,
    checksum_match: bool,
}

#[derive(Serialize)]
struct PointLookupCase {
    name: String,
    column: String,
    projected_cols: usize,
    lookups: usize,
    parquet_p50_us: f64,
    parquet_p95_us: f64,
    parquet_p99_us: f64,
    parquet_avg_bytes: f64,
    parquet_avg_requests: Option<f64>,
    parquet_avg_store_bytes: Option<f64>,
    parquet_os_io: Option<OsIoDelta>,
    parquet_store_io: Option<StoreIoSnapshot>,
    goose_p50_us: f64,
    goose_p95_us: f64,
    goose_p99_us: f64,
    goose_avg_bytes: f64,
    goose_avg_requests: Option<f64>,
    goose_avg_store_bytes: Option<f64>,
    goose_os_io: Option<OsIoDelta>,
    goose_store_io: Option<StoreIoSnapshot>,
    p50_ratio: f64,
    io_ratio: f64,
    checksum_match: bool,
}

#[derive(Serialize)]
struct FormatBenchReport {
    parquet_location: String,
    goose_location: String,
    threads: usize,
    iters: usize,
    storage: OpenStorageSummary,
    full_scans: Vec<FullScanCase>,
    selective_scans: Vec<SelectiveBenchPoint>,
    point_lookups: Vec<PointLookupCase>,
    peak_rss_mib: f64,
}

fn is_sweepable_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int32
            | DataType::Date32
            | DataType::Int64
            | DataType::TimestampMicros
            | DataType::Decimal(_, _)
    )
}

fn parse_only_stages(only: &str) -> EvalResult<(bool, bool, bool)> {
    let mut run_full = false;
    let mut run_selective = false;
    let mut run_lookup = false;
    let mut saw_any = false;
    for raw in only.split(',') {
        let tok = raw.trim().to_ascii_lowercase();
        if tok.is_empty() {
            continue;
        }
        saw_any = true;
        match tok.as_str() {
            "all" => {
                run_full = true;
                run_selective = true;
                run_lookup = true;
            }
            "open" => {}
            "full" => run_full = true,
            "selective" => run_selective = true,
            "lookup" => run_lookup = true,
            other => {
                return Err(format!(
                    "Unsupported --only stage '{other}'; expected any of: all, open, full, selective, lookup"
                )
                .into());
            }
        }
    }
    if !saw_any {
        return Ok((true, true, true));
    }
    Ok((run_full, run_selective, run_lookup))
}

fn accumulate_os_io(acc: &mut Option<OsIoDelta>, delta: Option<OsIoDelta>) {
    if let Some(d) = delta {
        let entry = acc.get_or_insert(OsIoDelta {
            rchar_bytes: 0,
            read_bytes: 0,
            syscr: 0,
        });
        entry.rchar_bytes = entry.rchar_bytes.saturating_add(d.rchar_bytes);
        entry.read_bytes = entry.read_bytes.saturating_add(d.read_bytes);
        entry.syscr = entry.syscr.saturating_add(d.syscr);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Format potential benchmark CLI handler takes explicit locations, columns, and iteration controls"
)]
fn cmd_format_bench(
    parquet: &str,
    goose: &str,
    table: Option<&str>,
    sweep_cols: Option<&str>,
    lookup_col: Option<&str>,
    selectivities_str: &str,
    threads: usize,
    iters: usize,
    warmup: usize,
    lookups: usize,
    only: &str,
    out_json: Option<&Path>,
) -> EvalResult<()> {
    let threads = threads.max(1);
    let (run_full, run_selective, run_lookup) = parse_only_stages(only)?;
    let credentials = storage_credentials_from_env(&[parquet, goose])?;
    let pq_store = build_counting_store(parquet, &credentials)?;
    let gs_store = build_counting_store(goose, &credentials)?;

    // 1. Open latency (Parquet vs Goose). Run BEFORE any metadata/probe reads so `--only open` with
    //    `--iters 1` measures a genuine cold open on both NVMe and remote object storage.
    let open_label = table.unwrap_or("bench");
    let open_iters = iters.max(1);
    let mut pq_open_ms = Vec::with_capacity(open_iters);
    let mut gs_open_ms = Vec::with_capacity(open_iters);
    let mut pq_open_io = None;
    let mut gs_open_io = None;
    let mut pq_open_os_io = None;
    let mut gs_open_os_io = None;
    let mut last_pq_src = None;
    let mut last_gs_pair = None;
    for _ in 0..open_iters {
        if let Some(s) = pq_store.as_ref() {
            s.reset();
        }
        let io0 = read_proc_self_io();
        let t0 = Instant::now();
        let src = open_parquet_for_bench(parquet, open_label, pq_store.as_ref())?;
        let _ = src
            .plan_morsels(Some(&[0]), &[], 65_536)
            .map_err(|e| format!("{e}"))?;
        pq_open_ms.push(t0.elapsed().as_secs_f64() * 1_000.0);
        pq_open_os_io = diff_os_io(io0, read_proc_self_io());
        pq_open_io = pq_store.as_ref().map(|s| s.snapshot());
        last_pq_src = Some(src);

        if let Some(s) = gs_store.as_ref() {
            s.reset();
        }
        let io1 = read_proc_self_io();
        let t1 = Instant::now();
        let db = open_goose_for_bench(goose, gs_store.as_ref())?;
        let gsrc = db
            .open_table(open_label, table)
            .map_err(|e| format!("{e}"))?;
        let _ = gsrc
            .plan_morsels(Some(&[0]), &[], 65_536)
            .map_err(|e| format!("{e}"))?;
        gs_open_ms.push(t1.elapsed().as_secs_f64() * 1_000.0);
        gs_open_os_io = diff_os_io(io1, read_proc_self_io());
        gs_open_io = gs_store.as_ref().map(|s| s.snapshot());
        last_gs_pair = Some((db, gsrc));
    }

    let pq_src = last_pq_src.expect("open_iters >= 1");
    let (db_probe, src_probe) = last_gs_pair.expect("open_iters >= 1");
    let tname = match table {
        Some(t) => t.to_owned(),
        None => db_probe
            .tables()
            .map_err(|e| format!("{e}"))?
            .into_iter()
            .next()
            .map_or_else(|| "table".to_owned(), |(name, _)| name),
    };
    let pq_meta = parquet_metadata_stats_from_source(&pq_src, parquet)?;
    let schema = src_probe.schema().clone();
    let total_rows = src_probe
        .estimated_row_count()
        .map_or(0, |e| e.costing_value());
    let gs_stats = db_probe.storage_stats();
    let gs_file_bytes = gs_stats.file_bytes;
    let gs_cat_bytes = db_probe.catalog_compressed_bytes();
    let gs_pgi_bytes = db_probe.page_index_bytes();
    let gs_stripes = gs_stats.stripes;

    let storage = OpenStorageSummary {
        table: tname.clone(),
        rows: total_rows,
        columns: schema.len(),
        parquet_bytes: pq_meta.file_bytes,
        parquet_footer_bytes: pq_meta.footer_bytes,
        parquet_page_index_bytes: pq_meta.page_index_bytes,
        parquet_row_groups: pq_meta.row_groups,
        parquet_open_ms: median(pq_open_ms),
        parquet_open_io: pq_open_io,
        parquet_open_os_io: pq_open_os_io,
        goose_bytes: gs_file_bytes,
        goose_catalog_bytes: gs_cat_bytes,
        goose_page_index_bytes: gs_pgi_bytes,
        goose_stripes: gs_stripes,
        goose_open_ms: median(gs_open_ms),
        goose_open_io: gs_open_io,
        goose_open_os_io: gs_open_os_io,
        size_ratio_vs_parquet: gs_file_bytes as f64 / pq_meta.file_bytes.max(1) as f64,
    };

    // 2. Full-scan throughput across projection shapes.
    let mut full_scans = Vec::new();
    if run_full {
        let all_cols: Vec<usize> = (0..schema.len()).collect();
        let numeric_cols: Vec<usize> = (0..schema.len())
            .filter(|&i| {
                !matches!(
                    schema.field(i).data_type,
                    DataType::Utf8 | DataType::Binary | DataType::Variant
                )
            })
            .collect();
        let string_cols: Vec<usize> = (0..schema.len())
            .filter(|&i| matches!(schema.field(i).data_type, DataType::Utf8 | DataType::Binary))
            .collect();
        let narrow_cols: Vec<usize> = (0..schema.len().min(3)).collect();

        let mut cases: Vec<(&str, Vec<usize>)> = vec![("full_all", all_cols)];
        if !numeric_cols.is_empty() && numeric_cols.len() < schema.len() {
            cases.push(("full_numeric", numeric_cols));
        }
        if !string_cols.is_empty() {
            cases.push(("full_string", string_cols));
        }
        if narrow_cols.len() < schema.len() {
            cases.push(("full_narrow_3", narrow_cols));
        }

        for (case_name, proj) in cases {
            for _ in 0..warmup {
                let _ = scan_parallel_checksum(&pq_src, Some(&proj), &[], threads)?;
                let fresh = db_probe
                    .open_table(&tname, Some(&tname))
                    .map_err(|e| format!("{e}"))?;
                let _ = scan_parallel_checksum(&fresh, Some(&proj), &[], threads)?;
            }
            let mut pq_walls = Vec::with_capacity(iters);
            let mut pq_cpus = Vec::with_capacity(iters);
            let mut pq_bytes = 0u64;
            let mut pq_csum = 0u64;
            let mut pq_rows = 0u64;
            let mut pq_os = None;
            let mut pq_sio = None;
            for _ in 0..iters {
                if let Some(s) = pq_store.as_ref() {
                    s.reset();
                }
                let io0 = read_proc_self_io();
                let c0 = cpu_time_ms();
                let t0 = Instant::now();
                let (r, csum, ps) = scan_parallel_checksum(&pq_src, Some(&proj), &[], threads)?;
                pq_walls.push(t0.elapsed().as_secs_f64() * 1_000.0);
                pq_cpus.push((cpu_time_ms() - c0).max(0.0));
                pq_os = diff_os_io(io0, read_proc_self_io());
                pq_sio = pq_store.as_ref().map(|s| s.snapshot());
                pq_bytes = pq_sio.map_or(ps.bytes_scanned, |m| m.bytes_transferred);
                pq_csum = csum;
                pq_rows = r;
            }

            let mut gs_walls = Vec::with_capacity(iters);
            let mut gs_cpus = Vec::with_capacity(iters);
            let mut gs_bytes = 0u64;
            let mut gs_csum = 0u64;
            let mut gs_os = None;
            let mut gs_sio = None;
            for _ in 0..iters {
                let fresh = db_probe
                    .open_table(&tname, Some(&tname))
                    .map_err(|e| format!("{e}"))?;
                if let Some(s) = gs_store.as_ref() {
                    s.reset();
                }
                let io0 = read_proc_self_io();
                let c0 = cpu_time_ms();
                let t0 = Instant::now();
                let (_, csum, _) = scan_parallel_checksum(&fresh, Some(&proj), &[], threads)?;
                gs_walls.push(t0.elapsed().as_secs_f64() * 1_000.0);
                gs_cpus.push((cpu_time_ms() - c0).max(0.0));
                gs_os = diff_os_io(io0, read_proc_self_io());
                gs_sio = gs_store.as_ref().map(|s| s.snapshot());
                gs_bytes =
                    gs_sio.map_or_else(|| fresh.scan_metrics().bytes_read, |m| m.bytes_transferred);
                gs_csum = csum;
            }
            let pq_med = median(pq_walls);
            let gs_med = median(gs_walls);
            full_scans.push(FullScanCase {
                name: case_name.to_owned(),
                projected_cols: proj.len(),
                rows: pq_rows,
                parquet_wall_ms: pq_med,
                parquet_cpu_ms: median(pq_cpus),
                parquet_bytes_read: pq_bytes,
                parquet_mrows_per_s: (pq_rows as f64 / 1e6) / (pq_med / 1_000.0).max(1e-9),
                parquet_os_io: pq_os,
                parquet_store_io: pq_sio,
                goose_wall_ms: gs_med,
                goose_cpu_ms: median(gs_cpus),
                goose_bytes_read: gs_bytes,
                goose_mrows_per_s: (pq_rows as f64 / 1e6) / (gs_med / 1_000.0).max(1e-9),
                goose_os_io: gs_os,
                goose_store_io: gs_sio,
                wall_ratio: gs_med / pq_med.max(1e-9),
                io_ratio: gs_bytes as f64 / pq_bytes.max(1) as f64,
                checksum_match: pq_csum == gs_csum,
            });
        }
    }

    // 3. Selective scan sweep (1% / 10% / 50%) on requested or auto-selected columns.
    let mut selective_scans = Vec::new();
    if run_selective {
        let selectivities: Vec<f64> = selectivities_str
            .split(',')
            .map(|s| s.trim().parse::<f64>())
            .collect::<Result<Vec<_>, _>>()?;
        let cols_to_sweep: Vec<usize> = match sweep_cols {
            Some(s) => s
                .split(',')
                .filter(|c| !c.trim().is_empty())
                .map(|c| {
                    let name = c.trim();
                    schema
                        .index_of(name)
                        .ok_or_else(|| format!("Sweep column '{name}' not found in '{tname}'"))
                })
                .collect::<Result<Vec<_>, _>>()?,
            None => {
                let mut picked = Vec::new();
                for i in 0..schema.len() {
                    if is_sweepable_type(&schema.field(i).data_type) {
                        picked.push(i);
                        if picked.len() >= 2 {
                            break;
                        }
                    }
                }
                picked
            }
        };

        for col_idx in cols_to_sweep {
            let field = schema.field(col_idx).clone();
            let (rows_tot, thresholds) =
                sample_column_thresholds(&src_probe, col_idx, &selectivities)?;
            for (target_sel, threshold) in thresholds {
                let filter = goose_ir::col(&field.name).lte(Expr::Literal(threshold.clone()));
                for _ in 0..warmup {
                    let _ = scan_parallel_checksum(
                        &pq_src,
                        None,
                        std::slice::from_ref(&filter),
                        threads,
                    )?;
                    let fresh = db_probe
                        .open_table(&tname, Some(&tname))
                        .map_err(|e| format!("{e}"))?;
                    let _ = scan_parallel_checksum(
                        &fresh,
                        None,
                        std::slice::from_ref(&filter),
                        threads,
                    )?;
                }

                let mut pq_walls = Vec::with_capacity(iters);
                let mut pq_cpus = Vec::with_capacity(iters);
                let mut pq_rows = 0u64;
                let mut pq_csum = 0u64;
                let mut pq_stats = ScanPlanStats::default();
                let mut pq_os = None;
                let mut pq_sio = None;
                for _ in 0..iters {
                    if let Some(s) = pq_store.as_ref() {
                        s.reset();
                    }
                    let io0 = read_proc_self_io();
                    let c0 = cpu_time_ms();
                    let t0 = Instant::now();
                    let (r, csum, st) = scan_parallel_checksum(
                        &pq_src,
                        None,
                        std::slice::from_ref(&filter),
                        threads,
                    )?;
                    pq_walls.push(t0.elapsed().as_secs_f64() * 1_000.0);
                    pq_cpus.push((cpu_time_ms() - c0).max(0.0));
                    pq_os = diff_os_io(io0, read_proc_self_io());
                    pq_sio = pq_store.as_ref().map(|s| s.snapshot());
                    pq_rows = r;
                    pq_csum = csum;
                    pq_stats = st;
                }
                let pq_bytes = pq_sio.map_or(pq_stats.bytes_scanned, |m| m.bytes_transferred);

                let mut gs_walls = Vec::with_capacity(iters);
                let mut gs_cpus = Vec::with_capacity(iters);
                let mut gs_rows = 0u64;
                let mut gs_csum = 0u64;
                let mut gs_plan = ScanPlanStats::default();
                let mut gs_total_pages = 0u64;
                let mut gs_pruned_pages = 0u64;
                let mut gs_bytes = 0u64;
                let mut gs_os = None;
                let mut gs_sio = None;
                for _ in 0..iters {
                    let fresh = db_probe
                        .open_table(&tname, Some(&tname))
                        .map_err(|e| format!("{e}"))?;
                    if let Some(s) = gs_store.as_ref() {
                        s.reset();
                    }
                    let io0 = read_proc_self_io();
                    let c0 = cpu_time_ms();
                    let t0 = Instant::now();
                    let (r, csum, st) = scan_parallel_checksum(
                        &fresh,
                        None,
                        std::slice::from_ref(&filter),
                        threads,
                    )?;
                    gs_walls.push(t0.elapsed().as_secs_f64() * 1_000.0);
                    gs_cpus.push((cpu_time_ms() - c0).max(0.0));
                    gs_os = diff_os_io(io0, read_proc_self_io());
                    gs_sio = gs_store.as_ref().map(|s| s.snapshot());
                    let m = fresh.scan_metrics();
                    gs_rows = r;
                    gs_csum = csum;
                    gs_plan = st;
                    gs_total_pages = m.total_pages;
                    gs_pruned_pages = m.pruned_pages;
                    gs_bytes = gs_sio.map_or(m.bytes_read, |s| s.bytes_transferred);
                }

                if pq_rows != gs_rows {
                    return Err(format!(
                        "Selective scan row mismatch on {}.{} ({target_sel}): parquet={pq_rows} vs goose={gs_rows}",
                        tname, field.name
                    )
                    .into());
                }
                let pq_med = median(pq_walls);
                let gs_med = median(gs_walls);
                let actual_sel = if rows_tot > 0 {
                    gs_rows as f64 / rows_tot as f64
                } else {
                    0.0
                };
                selective_scans.push(SelectiveBenchPoint {
                    column: field.name.clone(),
                    target_selectivity: target_sel,
                    threshold: format!("{threshold:?}"),
                    rows_matched: gs_rows,
                    total_rows: rows_tot,
                    actual_selectivity: actual_sel,
                    rows_skipped_pct: 100.0 * (1.0 - actual_sel),
                    parquet_wall_ms: pq_med,
                    parquet_cpu_ms: median(pq_cpus),
                    parquet_bytes_read: pq_bytes,
                    parquet_bytes_pct_of_file: 100.0 * pq_bytes as f64
                        / pq_meta.file_bytes.max(1) as f64,
                    parquet_total_rgs: pq_stats.total_row_groups,
                    parquet_pruned_rgs: pq_stats.pruned_row_groups,
                    parquet_os_io: pq_os,
                    parquet_store_io: pq_sio,
                    goose_wall_ms: gs_med,
                    goose_cpu_ms: median(gs_cpus),
                    goose_bytes_read: gs_bytes,
                    goose_bytes_pct_of_file: 100.0 * gs_bytes as f64 / gs_file_bytes.max(1) as f64,
                    goose_total_stripes: gs_plan.total_row_groups,
                    goose_pruned_stripes: gs_plan.pruned_row_groups,
                    goose_total_pages: gs_total_pages,
                    goose_pruned_pages: gs_pruned_pages,
                    goose_pages_skipped_pct: if gs_total_pages > 0 {
                        100.0 * gs_pruned_pages as f64 / gs_total_pages as f64
                    } else {
                        0.0
                    },
                    goose_os_io: gs_os,
                    goose_store_io: gs_sio,
                    wall_ratio: gs_med / pq_med.max(1e-9),
                    io_ratio: gs_bytes as f64 / pq_bytes.max(1) as f64,
                    checksum_match: pq_csum == gs_csum,
                });
            }
        }
    }

    // 4. Point lookups (Parquet vs Goose) across one or more comma-separated `--lookup-col` columns
    //    on 1-col and 3-col projections.
    let mut point_lookups = Vec::new();
    if run_lookup && lookups > 0 && total_rows > 0 {
        let lookup_cols: Vec<usize> = match lookup_col {
            Some(cols) => {
                let parsed: Vec<usize> = cols
                    .split(',')
                    .filter(|c| !c.trim().is_empty())
                    .map(|c| {
                        let name = c.trim();
                        schema
                            .index_of(name)
                            .ok_or_else(|| format!("Lookup column '{name}' not found in '{tname}'"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if parsed.is_empty() {
                    vec![0]
                } else {
                    parsed
                }
            }
            None => vec![0],
        };

        for key_col_idx in lookup_cols {
            let key_field = schema.field(key_col_idx).clone();
            let mut key_samples = Vec::with_capacity(lookups);
            let step = (total_rows as usize / lookups.max(1)).max(1);
            let mut row_i = 0usize;
            let (ms, _) = src_probe
                .plan_morsels(Some(&[key_col_idx]), &[], 65_536)
                .map_err(|e| format!("{e}"))?;
            for m in &ms {
                src_probe
                    .read_morsel_streaming(m, 65_536, usize::MAX, &mut |b| {
                        for r in 0..b.num_rows {
                            if row_i.is_multiple_of(step)
                                && key_samples.len() < lookups
                                && !b.columns[0].is_null(r)
                            {
                                key_samples.push(b.columns[0].get_scalar(r));
                            }
                            row_i += 1;
                        }
                        Ok(key_samples.len() < lookups)
                    })
                    .map_err(|e| format!("{e}"))?;
                if key_samples.len() >= lookups {
                    break;
                }
            }

            let proj_1 = vec![key_col_idx];
            let mut proj_3 = vec![key_col_idx];
            for c in 0..schema.len() {
                if proj_3.len() >= 3 {
                    break;
                }
                if c != key_col_idx {
                    proj_3.push(c);
                }
            }
            proj_3.sort_unstable();
            let mut lookup_cases = vec![("lookup_1col", proj_1)];
            if proj_3.len() > 1 {
                lookup_cases.push(("lookup_3col", proj_3));
            }

            for (case_name, proj) in lookup_cases {
                let gs_src = db_probe
                    .open_table(&tname, Some(&tname))
                    .map_err(|e| format!("{e}"))?;
                let mut pq_us = Vec::with_capacity(key_samples.len());
                let mut gs_us = Vec::with_capacity(key_samples.len());
                let mut pq_tot_bytes = 0u64;
                let mut gs_tot_bytes = 0u64;
                let mut pq_os_tot = None;
                let mut gs_os_tot = None;
                let mut pq_store_tot = pq_store.as_ref().map(|_| StoreIoSnapshot::default());
                let mut gs_store_tot = gs_store.as_ref().map(|_| StoreIoSnapshot::default());
                let mut all_match = true;
                for k in &key_samples {
                    let filter = goose_ir::col(&key_field.name).eq(Expr::Literal(k.clone()));

                    if let Some(s) = pq_store.as_ref() {
                        s.reset();
                    }
                    let io0 = read_proc_self_io();
                    let t0 = Instant::now();
                    let (pr, pcsum, pst) = scan_parallel_checksum(
                        &pq_src,
                        Some(&proj),
                        std::slice::from_ref(&filter),
                        1,
                    )?;
                    pq_us.push(t0.elapsed().as_secs_f64() * 1e6);
                    accumulate_os_io(&mut pq_os_tot, diff_os_io(io0, read_proc_self_io()));
                    if let (Some(s), Some(acc)) = (pq_store.as_ref(), pq_store_tot.as_mut()) {
                        let snap = s.snapshot();
                        pq_tot_bytes = pq_tot_bytes.saturating_add(snap.bytes_transferred);
                        acc.accumulate(snap);
                    } else {
                        pq_tot_bytes = pq_tot_bytes.saturating_add(pst.bytes_scanned);
                    }

                    if let Some(s) = gs_store.as_ref() {
                        s.reset();
                    }
                    let gs_bytes_before = gs_src.scan_metrics().bytes_read;
                    let io1 = read_proc_self_io();
                    let t1 = Instant::now();
                    let (gr, gcsum, _) = scan_parallel_checksum(
                        &gs_src,
                        Some(&proj),
                        std::slice::from_ref(&filter),
                        1,
                    )?;
                    gs_us.push(t1.elapsed().as_secs_f64() * 1e6);
                    accumulate_os_io(&mut gs_os_tot, diff_os_io(io1, read_proc_self_io()));
                    if let (Some(s), Some(acc)) = (gs_store.as_ref(), gs_store_tot.as_mut()) {
                        let snap = s.snapshot();
                        gs_tot_bytes = gs_tot_bytes.saturating_add(snap.bytes_transferred);
                        acc.accumulate(snap);
                    } else {
                        gs_tot_bytes = gs_tot_bytes.saturating_add(
                            gs_src
                                .scan_metrics()
                                .bytes_read
                                .saturating_sub(gs_bytes_before),
                        );
                    }
                    if pr != gr || pcsum != gcsum {
                        all_match = false;
                    }
                }
                let n = key_samples.len().max(1) as f64;
                let pq_p50 = percentile(pq_us.clone(), 0.50);
                let gs_p50 = percentile(gs_us.clone(), 0.50);
                let pq_avg = pq_tot_bytes as f64 / n;
                let gs_avg = gs_tot_bytes as f64 / n;
                point_lookups.push(PointLookupCase {
                    name: case_name.to_owned(),
                    column: key_field.name.clone(),
                    projected_cols: proj.len(),
                    lookups: key_samples.len(),
                    parquet_p50_us: pq_p50,
                    parquet_p95_us: percentile(pq_us.clone(), 0.95),
                    parquet_p99_us: percentile(pq_us, 0.99),
                    parquet_avg_bytes: pq_avg,
                    parquet_avg_requests: pq_store_tot.map(|s| s.total_requests as f64 / n),
                    parquet_avg_store_bytes: pq_store_tot.map(|s| s.bytes_transferred as f64 / n),
                    parquet_os_io: pq_os_tot,
                    parquet_store_io: pq_store_tot,
                    goose_p50_us: gs_p50,
                    goose_p95_us: percentile(gs_us.clone(), 0.95),
                    goose_p99_us: percentile(gs_us, 0.99),
                    goose_avg_bytes: gs_avg,
                    goose_avg_requests: gs_store_tot.map(|s| s.total_requests as f64 / n),
                    goose_avg_store_bytes: gs_store_tot.map(|s| s.bytes_transferred as f64 / n),
                    goose_os_io: gs_os_tot,
                    goose_store_io: gs_store_tot,
                    p50_ratio: gs_p50 / pq_p50.max(1e-9),
                    io_ratio: gs_avg / pq_avg.max(1.0),
                    checksum_match: all_match,
                });
            }
        }
    }

    let report = FormatBenchReport {
        parquet_location: parquet.to_owned(),
        goose_location: goose.to_owned(),
        threads,
        iters,
        storage,
        full_scans,
        selective_scans,
        point_lookups,
        peak_rss_mib: peak_rss_mib(),
    };
    let json = serde_json::to_string_pretty(&report)?;
    println!("{json}");
    if let Some(p) = out_json {
        fs::write(p, json)?;
    }
    Ok(())
}

fn main() -> EvalResult<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Inspect { goose } => cmd_inspect(&goose),
        Cmd::PruningSweep {
            goose,
            parquet,
            table,
            col,
            selectivities,
            iters,
            out_json,
        } => cmd_pruning_sweep(
            &goose,
            parquet.as_deref(),
            table.as_deref(),
            &col,
            &selectivities,
            iters,
            out_json.as_deref(),
        ),
        Cmd::PartB {
            parquet,
            goose,
            table,
            iters,
            lookups,
            out_json,
        } => cmd_part_b(
            &parquet,
            &goose,
            &table,
            iters,
            lookups,
            out_json.as_deref(),
        ),
        Cmd::DualConvert {
            input,
            out,
            format,
            tables,
            parquet_profile,
            parquet_compression,
            parquet_row_group_rows,
            parquet_page_rows,
            parquet_bloom_filter,
            goose_profile,
            goose_compression,
            goose_stripe_rows,
            goose_page_rows,
        } => cmd_dual_convert(
            &input,
            &out,
            format,
            tables.as_deref(),
            parquet_profile,
            parquet_compression.as_deref(),
            parquet_row_group_rows,
            parquet_page_rows,
            parquet_bloom_filter,
            goose_profile,
            goose_compression.as_deref(),
            goose_stripe_rows,
            goose_page_rows,
        ),
        Cmd::FormatBench {
            parquet,
            goose,
            table,
            sweep_cols,
            lookup_col,
            selectivities,
            threads,
            iters,
            warmup,
            lookups,
            only,
            out_json,
        } => cmd_format_bench(
            &parquet,
            &goose,
            table.as_deref(),
            sweep_cols.as_deref(),
            lookup_col.as_deref(),
            &selectivities,
            threads,
            iters,
            warmup,
            lookups,
            &only,
            out_json.as_deref(),
        ),
    }
}
