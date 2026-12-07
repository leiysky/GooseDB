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

use std::error::Error;
use std::path::Path;
use std::path::PathBuf;

use clap::Parser;
use clap::Subcommand;
use fastant::Instant;
use goose_io::credentials::StorageCredentials;
use goose_io::GooseDb;
use goose_io::GooseTableSource;
use goose_io::ParquetTableSource;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;
use serde::Serialize;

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
    for col in &batch.columns {
        acc = acc.wrapping_add(checksum_vector(col));
    }
    acc
}

fn checksum_vector(vec: &Vector) -> u64 {
    let flat = vec.to_flat();
    let nulls = flat.nulls();
    let mut acc = 0u64;
    match &flat {
        FlatVector::Int8 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(v as i64 as u64);
                }
            }
        }
        FlatVector::Int16 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(v as i64 as u64);
                }
            }
        }
        FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(v as i64 as u64);
                }
            }
        }
        FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(v as u64);
                }
            }
        }
        FlatVector::UInt8 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(u64::from(v));
                }
            }
        }
        FlatVector::UInt16 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(u64::from(v));
                }
            }
        }
        FlatVector::UInt32 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(u64::from(v));
                }
            }
        }
        FlatVector::UInt64 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(v);
                }
            }
        }
        FlatVector::Decimal128 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(v as u64);
                }
            }
        }
        FlatVector::Float32 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(u64::from(v.to_bits()));
                }
            }
        }
        FlatVector::Float64 { values, .. } => {
            for (i, &v) in values.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(v.to_bits());
                }
            }
        }
        FlatVector::Boolean { values, len, .. } => {
            for i in 0..*len {
                if nulls.is_none_or(|b| b.is_set(i)) && values.is_set(i) {
                    acc = acc.wrapping_add(1);
                }
            }
        }
        FlatVector::Utf8 { views, .. } => {
            for (i, v) in views.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(u64::from(v.len));
                }
            }
        }
        FlatVector::Binary { views, .. } => {
            for (i, v) in views.as_slice().iter().enumerate() {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    acc = acc.wrapping_add(u64::from(v.0.len));
                }
            }
        }
        _ => {
            acc = acc.wrapping_add(vec.len() as u64);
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
    }
}
