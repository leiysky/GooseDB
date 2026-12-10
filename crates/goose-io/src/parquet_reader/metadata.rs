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

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use parquet::basic::ColumnOrder;
use parquet::basic::ConvertedType;
use parquet::basic::LogicalType;
use parquet::basic::SortOrder;
use parquet::basic::TimeUnit;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::FileMetaData;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;

use super::CachedParquetFile;
use crate::error::IoError;
use crate::object_store::decode_parquet_footer_metadata;
use crate::object_store::fetch_parquet_footer_bytes;
use crate::object_store::load_parquet_metadata_and_tail_with_len;
use crate::object_store::meta_pipeline::metadata_decode_threads;
use crate::object_store::meta_pipeline::run_interleaved_fetch_decode;
use crate::object_store::ObjectStore;
use crate::object_store::PARQUET_FOOTER_PREFETCH_BYTES;
use crate::object_store::PARQUET_TRAILER_BYTES;
use crate::pread::PreadFile;
use crate::stats::ColumnStats;

pub(super) fn load_remote_files<'a>(
    store: &Arc<dyn ObjectStore>,
    keys: impl ExactSizeIterator<Item = &'a str> + Send,
    listed_sizes: &std::collections::HashMap<String, u64>,
    options: &crate::ObjectStoreScanOptions,
    footer_only: bool,
) -> exn::Result<Vec<CachedParquetFile>, IoError> {
    let entries: Vec<(&'a str, Option<u64>)> = keys
        .map(|key| (key, listed_sizes.get(key).copied()))
        .collect();
    load_remote_files_with_known_sizes(store, entries, options, footer_only, None)
}

pub(super) fn load_remote_files_with_known_sizes(
    store: &Arc<dyn ObjectStore>,
    entries: Vec<(&str, Option<u64>)>,
    options: &crate::ObjectStoreScanOptions,
    footer_only: bool,
    table_schema: Option<&Schema>,
) -> exn::Result<Vec<CachedParquetFile>, IoError> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let capacity = options.max_prefetch_bytes.max(1);
    let budget = Arc::new(asyncband::semaphore::Semaphore::new(capacity));
    let io = crate::IoGlobalContext::current();
    let initial_read = if footer_only {
        PARQUET_TRAILER_BYTES
    } else {
        PARQUET_FOOTER_PREFETCH_BYTES
    } as usize;
    let width = match options.mode {
        crate::ObjectStoreScanMode::NaiveSerial => 1,
        _ => options.io_concurrency.min(capacity / initial_read).max(1),
    };
    let entries: Vec<(String, Option<u64>)> = entries
        .into_iter()
        .map(|(key, listed_len)| (key.to_owned(), listed_len))
        .collect();
    let fetch_ctx = (Arc::clone(store), budget, io, capacity, footer_only);
    run_interleaved_fetch_decode(
        fetch_ctx,
        entries,
        width,
        |(store, budget, io, capacity, footer_only), (key, listed_len)| {
            let listed_len = *listed_len;
            let capacity = *capacity;
            let footer_only = *footer_only;
            Box::pin(async move {
                let estimated_bytes = listed_len
                    .unwrap_or(PARQUET_FOOTER_PREFETCH_BYTES)
                    .min(PARQUET_FOOTER_PREFETCH_BYTES);
                io.read(
                    store.as_ref(),
                    estimated_bytes,
                    fetch_parquet_footer_bytes(
                        store,
                        key,
                        footer_only,
                        listed_len,
                        Some((budget.as_ref(), capacity)),
                    ),
                )
                .await
            })
        },
        |(key, listed_len), raw| {
            let (size, meta, footer, tail) = decode_parquet_footer_metadata(key, *listed_len, raw)?;
            build_cached_parquet_file(
                PathBuf::from(key),
                key.clone(),
                None,
                None,
                meta,
                Some((footer, tail)),
                table_schema,
                size,
            )
        },
    )
}

pub(super) fn load_local_files_parallel(
    keys: &[String],
    table_schema: Option<&Schema>,
) -> exn::Result<Vec<CachedParquetFile>, IoError> {
    if keys.len() < 16 {
        return keys
            .iter()
            .map(|key| load_single_parquet_file(key, None, None, table_schema, false))
            .collect();
    }
    let workers = metadata_decode_threads(keys.len());
    let next = std::sync::atomic::AtomicUsize::new(0);
    let failed = std::sync::atomic::AtomicBool::new(false);
    let first_error: parking_lot::Mutex<Option<exn::Exn<IoError>>> = parking_lot::Mutex::new(None);
    let slots: Vec<std::sync::OnceLock<CachedParquetFile>> = (0..keys.len())
        .map(|_| std::sync::OnceLock::new())
        .collect();
    let host = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    let deadline = crate::object_store::io_deadline();

    std::thread::scope(|scope| {
        for _ in 0..workers {
            let next = &next;
            let failed = &failed;
            let first_error = &first_error;
            let slots = &slots;
            let host = host.clone();
            let tenant = tenant.clone();
            scope.spawn(move || {
                let _host = host.enter();
                let _tenant = tenant.enter();
                let _deadline = deadline.replace();
                loop {
                    if failed.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    let idx = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if idx >= keys.len() {
                        break;
                    }
                    match load_single_parquet_file(&keys[idx], None, None, table_schema, false) {
                        Ok(cf) => {
                            let _ = slots[idx].set(cf);
                        }
                        Err(err) => {
                            let mut guard = first_error.lock();
                            if guard.is_none() {
                                *guard = Some(err);
                            }
                            drop(guard);
                            failed.store(true, std::sync::atomic::Ordering::Release);
                            break;
                        }
                    }
                }
            });
        }
    });

    if let Some(err) = first_error.into_inner() {
        return Err(err);
    }
    Ok(slots
        .into_iter()
        .map(|slot| slot.into_inner().expect("parallel local parquet file"))
        .collect())
}

/// Resident BYTE_ARRAY size statistics count the decoded bytes, excluding length
/// prefixes and nulls. Together with lexicographic bounds they constrain NDV.
#[derive(Default)]
pub(super) struct ByteDomain<'a> {
    bounds: Option<(&'a [u8], &'a [u8])>,
    rows: u64,
    bytes: u64,
}
impl<'a> ByteDomain<'a> {
    pub(super) fn add(mut self, stats: &'a ColumnStats, rows: u64, bytes: i64) -> Option<Self> {
        fn as_bytes(v: &ScalarValue) -> Option<&[u8]> {
            match v {
                ScalarValue::Utf8(s) => Some(s.as_bytes()),
                ScalarValue::Binary(b) => Some(b),
                _ => None,
            }
        }
        let lo = as_bytes(stats.min.as_ref()?)?;
        let hi = as_bytes(stats.max.as_ref()?)?;
        self.bounds = Some(
            self.bounds
                .map_or((lo, hi), |(l, h)| (l.min(lo), h.max(hi))),
        );
        self.rows = self
            .rows
            .checked_add(rows.checked_sub(stats.null_count?)?)?;
        self.bytes = self.bytes.checked_add(u64::try_from(bytes).ok()?)?;
        Some(self)
    }

    pub(super) fn ndv(self) -> Option<u64> {
        let (lo, hi) = self.bounds?;
        let prefix = lo.iter().zip(hi).take_while(|(a, b)| a == b).count();
        // All values have the common prefix. When lo extends it, every value
        // has another byte in [lo[prefix], hi[prefix]]. Only this many shortest
        // values exist. Each longer value consumes at least one extra byte.
        let (min_len, shortest) = if let Some(&low) = lo.get(prefix) {
            (prefix + 1, u64::from(hi.get(prefix)?.checked_sub(low)?) + 1)
        } else {
            (prefix, 1)
        };
        let extra = self
            .bytes
            .checked_sub(self.rows.checked_mul(min_len as u64)?)?;
        let bound = shortest.saturating_add(extra);
        (bound < self.rows).then_some(bound)
    }
}

/// Loads one file's footer. With a store, a `known_size` recorded by planning addresses the
/// tail directly, so the read needs no size probe.
pub(super) fn load_single_parquet_file(
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    known_size: Option<u64>,
    table_schema: Option<&Schema>,
    footer_only: bool,
) -> exn::Result<CachedParquetFile, IoError> {
    if let Some(st) = store {
        let (file_size, meta, raw_footer, tail) =
            load_parquet_metadata_and_tail_with_len(st, key, footer_only, known_size)?;
        return build_cached_parquet_file(
            PathBuf::from(key),
            key.to_owned(),
            None,
            None,
            meta,
            Some((raw_footer, tail)),
            table_schema,
            file_size,
        );
    }

    let path = crate::local_path_from_location(key)?;
    let pread = PreadFile::open(&path)?;
    let file_size = parquet::file::reader::Length::len(&pread);
    let reader = Arc::new(SerializedFileReader::new(pread.clone()).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to read parquet metadata {}: {e}",
            path.display()
        ))
    })?);
    let meta = Arc::new(reader.metadata().clone());
    build_cached_parquet_file(
        path,
        key.to_owned(),
        Some(pread),
        Some(reader),
        meta,
        None,
        table_schema,
        file_size,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "CachedParquetFile construction aggregates file paths, handles, metadata, and stats"
)]
pub(super) fn build_cached_parquet_file(
    path: PathBuf,
    key: String,
    pread: Option<PreadFile>,
    reader: Option<Arc<SerializedFileReader<PreadFile>>>,
    metadata: Arc<ParquetMetaData>,
    footer_and_tail: Option<(bytes::Bytes, bytes::Bytes)>,
    table_schema: Option<&Schema>,
    file_size: u64,
) -> exn::Result<CachedParquetFile, IoError> {
    let (file_schema, unsupported) =
        crate::parquet_variant::top_level_parquet_schema_lenient(&metadata)?;
    let root_leaf_ranges = crate::parquet_variant::root_leaf_ranges(&metadata);
    let mut total_rows = 0u64;
    for rg in metadata.row_groups() {
        total_rows = total_rows
            .checked_add(row_group_rows(rg)? as u64)
            .ok_or_else(|| IoError::data_corruption("Parquet file row count overflow"))?;
        for column in rg.columns() {
            validate_chunk_range(column, file_size)?;
        }
    }
    let (footer_bytes, tail_bytes) = footer_and_tail
        .map(|(footer, tail)| (Some(footer), Some(tail)))
        .unwrap_or_default();
    let mut file = CachedParquetFile {
        path,
        key,
        pread,
        reader,
        arrow_cache: crate::parquet_variant::has_nested_parquet_fields(&metadata)
            .then(Arc::default),
        metadata,
        footer_bytes,
        tail_bytes,
        index_cache: Arc::default(),
        file_schema,
        col_map: Vec::new(),
        root_leaf_ranges,
        unsupported,
        rg_stats: Vec::new(),
        total_rows,
        file_size,
    };
    align_file_schema(&mut file, table_schema);
    Ok(file)
}

/// Column chunk offsets and sizes come from the untrusted footer, and readers
/// slice the file with them, so every chunk must lie inside the file.
fn validate_chunk_range(column: &ColumnChunkMetaData, file_size: u64) -> exn::Result<(), IoError> {
    let data_offset = u64::try_from(column.data_page_offset()).ok();
    let dict_offset = column
        .dictionary_page_offset()
        .map(|offset| u64::try_from(offset).ok());
    let start = match (data_offset, dict_offset) {
        (Some(data), None) => Some(data),
        (Some(data), Some(Some(dict))) if dict > 0 && dict < data => Some(dict),
        (Some(data), Some(Some(_))) => Some(data),
        _ => None,
    };
    let end = start
        .zip(u64::try_from(column.compressed_size()).ok())
        .and_then(|(start, len)| start.checked_add(len));
    if end.is_none_or(|end| end > file_size) {
        exn::bail!(IoError::data_corruption(format!(
            "Parquet column chunk '{}' lies outside the {file_size}-byte file",
            column.column_path()
        )));
    }
    Ok(())
}

pub(super) fn align_file_schema(file: &mut CachedParquetFile, table_schema: Option<&Schema>) {
    let table_schema = table_schema.unwrap_or(&file.file_schema);
    let table_names = std::cell::OnceCell::new();
    let file_names = std::cell::OnceCell::new();
    file.col_map = table_schema
        .fields
        .iter()
        .map(|field| {
            let idx = file.file_schema.index_of(&field.name).or_else(|| {
                let key = field.name.to_ascii_lowercase();
                let table_names = table_names.get_or_init(|| {
                    crate::unique_folded_names(
                        table_schema.fields.iter().map(|f| (f.name.as_str(), ())),
                    )
                });
                table_names.get(&key).copied().flatten()?;
                let file_names = file_names.get_or_init(|| {
                    crate::unique_folded_names(
                        file.file_schema
                            .fields
                            .iter()
                            .enumerate()
                            .map(|(i, f)| (f.name.as_str(), i)),
                    )
                });
                file_names.get(&key).copied().flatten()
            })?;
            if file.file_schema.field(idx).data_type == DataType::Null
                && field.data_type != DataType::Null
                && file.unsupported[idx].is_none()
            {
                // An Arrow null type contains no values of its own.
                None
            } else {
                Some(idx)
            }
        })
        .collect();
    file.rg_stats = file
        .metadata
        .row_groups()
        .iter()
        .map(|rg| {
            file.col_map
                .iter()
                .zip(&table_schema.fields)
                .map(|(&root, field)| {
                    let root = root?;
                    if file.file_schema.field(root).data_type != field.data_type
                        || file.unsupported[root].is_some()
                    {
                        return None;
                    }
                    let leaves = &file.root_leaf_ranges[root];
                    if leaves.len() != 1 {
                        return None;
                    }
                    extract_rg_col_stats_with_order(
                        rg,
                        leaves.start,
                        &field.data_type,
                        Some(file.metadata.file_metadata().column_order(leaves.start)),
                    )
                })
                .collect()
        })
        .collect();
}

pub(crate) fn is_column_order_compatible(order: ColumnOrder, descr: &ColumnDescriptor) -> bool {
    let is_float = matches!(
        descr.physical_type(),
        PhysicalType::FLOAT | PhysicalType::DOUBLE
    ) || matches!(descr.logical_type_ref(), Some(LogicalType::Float16));
    match order {
        ColumnOrder::INT96_TIMESTAMP_ORDER
        | ColumnOrder::UNKNOWN
        | ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNDEFINED) => false,
        ColumnOrder::UNDEFINED => matches!(
            (descr.physical_type(), descr.sort_order()),
            (PhysicalType::BOOLEAN, _)
                | (PhysicalType::INT32 | PhysicalType::INT64, SortOrder::SIGNED)
        ),
        ColumnOrder::IEEE_754_TOTAL_ORDER => is_float,
        ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED | SortOrder::TOTAL_ORDER) if is_float => {
            true
        }
        _ => {
            order
                == ColumnOrder::column_order_for_type(
                    descr.logical_type_ref(),
                    descr.converted_type(),
                    descr.physical_type(),
                )
        }
    }
}

pub fn parquet_schema_from_metadata(meta: &ParquetMetaData) -> exn::Result<Schema, IoError> {
    crate::parquet_variant::top_level_parquet_schema_lenient(meta).map(|(schema, _)| schema)
}

pub fn read_parquet_schema(path: &Path) -> exn::Result<Schema, IoError> {
    let pread = PreadFile::open(path)?;
    let reader = SerializedFileReader::new(pread).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to parse parquet footer {}: {e}",
            path.display()
        ))
    })?;
    parquet_schema_from_metadata(reader.metadata())
}

pub(crate) fn map_parquet_type(col: &ColumnDescriptor) -> exn::Result<DataType, IoError> {
    if let Some((data_type, _)) = annotated_scalar_layout(col)? {
        return Ok(data_type);
    }
    let typed = |physical, data_type| {
        validate_storage(col, physical, None)?;
        Ok(data_type)
    };
    if let Some(lt) = col.logical_type_ref() {
        return match lt {
            LogicalType::Decimal(d) => parquet_decimal_type(col, d.precision, d.scale),
            LogicalType::String => typed(PhysicalType::BYTE_ARRAY, DataType::Utf8),
            LogicalType::Json => typed(PhysicalType::BYTE_ARRAY, DataType::Variant),
            LogicalType::Date => typed(PhysicalType::INT32, DataType::Date32),
            LogicalType::Unknown => Ok(DataType::Null),
            LogicalType::Integer(int) => match (int.is_signed, int.bit_width) {
                (true, 8) => typed(PhysicalType::INT32, DataType::Int8),
                (true, 16) => typed(PhysicalType::INT32, DataType::Int16),
                (true, 32) => typed(PhysicalType::INT32, DataType::Int32),
                (true, 64) => typed(PhysicalType::INT64, DataType::Int64),
                (false, 8) => typed(PhysicalType::INT32, DataType::UInt8),
                (false, 16) => typed(PhysicalType::INT32, DataType::UInt16),
                (false, 32) => typed(PhysicalType::INT32, DataType::UInt32),
                (false, 64) => typed(PhysicalType::INT64, DataType::UInt64),
                _ => exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Parquet integer width for column '{}'",
                    col.name(),
                ))),
            },
            other => Err(exn::Exn::new(IoError::data_corruption(format!(
                "Unsupported Parquet logical type {other:?} for column '{}'",
                col.name()
            )))),
        };
    }
    match col.converted_type() {
        ConvertedType::DECIMAL => parquet_decimal_type(col, col.type_precision(), col.type_scale()),
        ConvertedType::UTF8 => typed(PhysicalType::BYTE_ARRAY, DataType::Utf8),
        ConvertedType::JSON => typed(PhysicalType::BYTE_ARRAY, DataType::Variant),
        ConvertedType::DATE => typed(PhysicalType::INT32, DataType::Date32),
        ConvertedType::INT_8 => typed(PhysicalType::INT32, DataType::Int8),
        ConvertedType::INT_16 => typed(PhysicalType::INT32, DataType::Int16),
        ConvertedType::INT_32 => typed(PhysicalType::INT32, DataType::Int32),
        ConvertedType::INT_64 => typed(PhysicalType::INT64, DataType::Int64),
        ConvertedType::UINT_8 => typed(PhysicalType::INT32, DataType::UInt8),
        ConvertedType::UINT_16 => typed(PhysicalType::INT32, DataType::UInt16),
        ConvertedType::UINT_32 => typed(PhysicalType::INT32, DataType::UInt32),
        ConvertedType::UINT_64 => typed(PhysicalType::INT64, DataType::UInt64),
        ConvertedType::NONE => match col.physical_type() {
            PhysicalType::BOOLEAN => Ok(DataType::Boolean),
            PhysicalType::INT32 => Ok(DataType::Int32),
            PhysicalType::INT64 => Ok(DataType::Int64),
            PhysicalType::INT96 => Ok(DataType::TimestampMicros),
            PhysicalType::FLOAT => Ok(DataType::Float32),
            PhysicalType::BYTE_ARRAY => Ok(DataType::Binary),
            PhysicalType::FIXED_LEN_BYTE_ARRAY if col.type_length() > 0 => Ok(DataType::Binary),
            PhysicalType::FIXED_LEN_BYTE_ARRAY => Err(IoError::data_corruption(format!(
                "Invalid fixed-length Parquet binary width for column '{}'",
                col.name()
            ))
            .into()),
            PhysicalType::DOUBLE => Ok(DataType::Float64),
        },
        other => Err(IoError::data_corruption(format!(
            "Unsupported Parquet converted type {other:?} for column '{}'",
            col.name()
        ))
        .into()),
    }
}

fn parquet_decimal_type(
    col: &ColumnDescriptor,
    precision: i32,
    scale: i32,
) -> exn::Result<DataType, IoError> {
    let data_type = goose_ir::decimal::decimal_type(precision, scale).map_err(|error| {
        IoError::data_corruption(format!(
            "Invalid Parquet decimal column '{}': {error}",
            col.name()
        ))
    })?;
    let length = col.type_length();
    let fits = match col.physical_type() {
        PhysicalType::INT32 => precision <= 9,
        PhysicalType::INT64 => precision <= 18,
        PhysicalType::BYTE_ARRAY => true,
        PhysicalType::FIXED_LEN_BYTE_ARRAY if (1..=16).contains(&length) => {
            // Every coefficient of the declared precision must fit in a signed value.
            10u128.pow(precision as u32) <= 1u128 << (length * 8 - 1)
        }
        _ => false,
    };
    if !fits {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid Parquet storage for DECIMAL({precision},{scale}) column '{}'",
            col.name()
        )));
    }
    Ok(data_type)
}

fn validate_storage(
    col: &ColumnDescriptor,
    physical: PhysicalType,
    width: Option<i32>,
) -> exn::Result<(), IoError> {
    if col.physical_type() != physical || width.is_some_and(|len| col.type_length() != len) {
        let expected = match width {
            Some(len) => format!("{physical:?}({len})"),
            None => format!("{physical:?}"),
        };
        exn::bail!(IoError::data_corruption(format!(
            "Invalid Parquet storage for column '{}': expected {expected} for its type annotation",
            col.name()
        )));
    }
    Ok(())
}

/// Parquet scalar storage that must be converted to its logical in-memory representation.
#[derive(Clone, Copy)]
pub(crate) enum ScalarEncoding {
    TimestampMillis,
    TimestampNanos,
    Int96,
    TimeMillis,
    TimeNanos,
    Uuid,
    Float16,
}

fn annotated_scalar_layout(
    descr: &ColumnDescriptor,
) -> exn::Result<Option<(DataType, Option<ScalarEncoding>)>, IoError> {
    use ScalarEncoding::*;

    let timestamp = |unit| {
        let encoding = match unit {
            TimeUnit::MILLIS => Some(TimestampMillis),
            TimeUnit::MICROS => None,
            TimeUnit::NANOS => Some(TimestampNanos),
        };
        (
            DataType::TimestampMicros,
            encoding,
            PhysicalType::INT64,
            None,
        )
    };
    let time = |unit| {
        let (encoding, physical) = match unit {
            TimeUnit::MILLIS => (Some(TimeMillis), PhysicalType::INT32),
            TimeUnit::MICROS => (None, PhysicalType::INT64),
            TimeUnit::NANOS => (Some(TimeNanos), PhysicalType::INT64),
        };
        (DataType::Int64, encoding, physical, None)
    };
    let (data_type, encoding, physical, width) = match descr.logical_type_ref() {
        Some(LogicalType::Timestamp(ts)) => timestamp(ts.unit),
        Some(LogicalType::Time(t)) => time(t.unit),
        Some(LogicalType::Uuid) => (
            DataType::Utf8,
            Some(Uuid),
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            Some(16),
        ),
        Some(LogicalType::Float16) => (
            DataType::Float32,
            Some(Float16),
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            Some(2),
        ),
        None => match descr.converted_type() {
            ConvertedType::TIMESTAMP_MILLIS => timestamp(TimeUnit::MILLIS),
            ConvertedType::TIMESTAMP_MICROS => timestamp(TimeUnit::MICROS),
            ConvertedType::TIME_MILLIS => time(TimeUnit::MILLIS),
            ConvertedType::TIME_MICROS => time(TimeUnit::MICROS),
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    validate_storage(descr, physical, width)?;
    Ok(Some((data_type, encoding)))
}

pub(crate) fn scalar_encoding(
    descr: &ColumnDescriptor,
) -> exn::Result<Option<ScalarEncoding>, IoError> {
    if let Some((_, encoding)) = annotated_scalar_layout(descr)? {
        return Ok(encoding);
    }
    if descr.physical_type() == PhysicalType::INT96 && descr.logical_type_ref().is_none() {
        if descr.converted_type() != ConvertedType::NONE {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid converted type for Parquet INT96 column '{}'",
                descr.name()
            )));
        }
        return Ok(Some(ScalarEncoding::Int96));
    }
    Ok(None)
}

pub(crate) fn is_direct_fixed_storage(descr: &ColumnDescriptor, dt: &DataType) -> bool {
    matches!(scalar_encoding(descr), Ok(None))
        && matches!(
            (descr.physical_type(), dt),
            (PhysicalType::INT32, DataType::Int32 | DataType::Date32)
                | (
                    PhysicalType::INT64,
                    DataType::Int64 | DataType::TimestampMicros
                )
                | (PhysicalType::FLOAT, DataType::Float32)
                | (PhysicalType::DOUBLE, DataType::Float64)
        )
}

pub(crate) fn checked_timestamp_millis(value: i64) -> exn::Result<i64, IoError> {
    value.checked_mul(1_000).ok_or_else(|| {
        IoError::overflow("Parquet timestamp in milliseconds exceeds microsecond range").into()
    })
}

pub(crate) fn int96_to_micros(words: &[u32]) -> exn::Result<i64, IoError> {
    const NANOS_PER_DAY: u64 = 86_400_000_000_000;
    let [lo, hi, julian_day] = words else {
        exn::bail!(IoError::data_corruption("Invalid Parquet INT96 timestamp"));
    };
    let nanos = (u64::from(*hi) << 32) | u64::from(*lo);
    if nanos >= NANOS_PER_DAY {
        exn::bail!(IoError::data_corruption(
            "Invalid Parquet INT96 nanoseconds since midnight"
        ));
    }
    let value =
        (i128::from(*julian_day as i32) - 2_440_588) * 86_400_000_000 + i128::from(nanos / 1_000);
    i64::try_from(value)
        .map_err(|_| IoError::overflow("Parquet INT96 timestamp exceeds microsecond range").into())
}

pub(crate) fn uuid_text(bytes: &[u8]) -> exn::Result<[u8; 36], IoError> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    if bytes.len() != 16 {
        exn::bail!(IoError::data_corruption("Invalid Parquet UUID width"));
    }
    let mut out = [b'-'; 36];
    let mut position = 0;
    for (index, &byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            position += 1;
        }
        out[position] = HEX[usize::from(byte >> 4)];
        out[position + 1] = HEX[usize::from(byte & 0x0f)];
        position += 2;
    }
    Ok(out)
}

pub(crate) fn float16_to_f32(bits: u16) -> f32 {
    let sign = u32::from(bits & 0x8000) << 16;
    let exponent = u32::from((bits >> 10) & 0x1f);
    let fraction = u32::from(bits & 0x03ff);
    let magnitude = match (exponent, fraction) {
        (0, 0) => 0,
        (0, _) => {
            let shift = fraction.leading_zeros() - 21;
            ((113 - shift) << 23) | (((fraction << shift) & 0x03ff) << 13)
        }
        (31, _) => 0x7f80_0000 | (fraction << 13),
        _ => ((exponent + 112) << 23) | (fraction << 13),
    };
    f32::from_bits(sign | magnitude)
}

impl ScalarEncoding {
    pub(crate) fn width(self) -> usize {
        match self {
            Self::TimestampMillis | Self::TimestampNanos | Self::TimeNanos => 8,
            Self::Int96 => 12,
            Self::TimeMillis => 4,
            Self::Uuid => 16,
            Self::Float16 => 2,
        }
    }

    pub(crate) fn decode_i64(self, value: i64) -> exn::Result<ScalarValue, IoError> {
        Ok(match self {
            Self::TimestampMillis => ScalarValue::TimestampMicros(checked_timestamp_millis(value)?),
            Self::TimestampNanos => ScalarValue::TimestampMicros(value.div_euclid(1_000)),
            Self::TimeMillis => ScalarValue::Int64(value * 1_000),
            Self::TimeNanos => ScalarValue::Int64(value.div_euclid(1_000)),
            _ => exn::bail!(IoError::data_corruption(
                "Unexpected Parquet temporal encoding"
            )),
        })
    }

    pub(crate) fn decode(self, bytes: &[u8]) -> exn::Result<ScalarValue, IoError> {
        if bytes.len() != self.width() {
            exn::bail!(IoError::data_corruption(
                "Invalid converted Parquet scalar width"
            ));
        }
        Ok(match self {
            Self::TimestampMillis | Self::TimestampNanos | Self::TimeNanos => {
                self.decode_i64(i64::from_le_bytes(bytes.try_into().unwrap()))?
            }
            Self::TimeMillis => {
                self.decode_i64(i64::from(i32::from_le_bytes(bytes.try_into().unwrap())))?
            }
            Self::Int96 => {
                let words = [
                    u32::from_le_bytes(bytes[..4].try_into().unwrap()),
                    u32::from_le_bytes(bytes[4..8].try_into().unwrap()),
                    u32::from_le_bytes(bytes[8..].try_into().unwrap()),
                ];
                ScalarValue::TimestampMicros(int96_to_micros(&words)?)
            }
            Self::Uuid => ScalarValue::Utf8(
                String::from_utf8(uuid_text(bytes)?.to_vec()).expect("hex is ASCII"),
            ),
            Self::Float16 => ScalarValue::Float32(float16_to_f32(u16::from_le_bytes(
                bytes.try_into().unwrap(),
            ))),
        })
    }
}

pub fn rg_compressed_bytes(rg: &RowGroupMetaData, projection: Option<&[usize]>) -> u64 {
    match projection {
        Some(leaves) => compressed_leaf_bytes(rg, leaves.iter().copied()),
        None => compressed_leaf_bytes(rg, 0..rg.num_columns()),
    }
}

pub(super) fn compressed_leaf_bytes(
    rg: &RowGroupMetaData,
    leaves: impl IntoIterator<Item = usize>,
) -> u64 {
    leaves
        .into_iter()
        .filter_map(|leaf| rg.columns().get(leaf))
        .map(|chunk| chunk.compressed_size().max(0) as u64)
        .fold(0, u64::saturating_add)
}

pub fn extract_rg_stats(rg: &RowGroupMetaData, schema: &Schema) -> Vec<Option<ColumnStats>> {
    schema
        .fields
        .iter()
        .enumerate()
        .map(|(col_idx, field)| extract_rg_col_stats(rg, col_idx, &field.data_type))
        .collect()
}

pub(crate) fn extract_rg_stats_with_metadata(
    rg: &RowGroupMetaData,
    file_meta: &FileMetaData,
    schema: &Schema,
) -> Vec<Option<ColumnStats>> {
    schema
        .fields
        .iter()
        .enumerate()
        .map(|(col_idx, field)| {
            extract_rg_col_stats_with_order(
                rg,
                col_idx,
                &field.data_type,
                Some(file_meta.column_order(col_idx)),
            )
        })
        .collect()
}

pub(crate) fn extract_rg_col_stats(
    rg: &RowGroupMetaData,
    file_col_idx: usize,
    dt: &DataType,
) -> Option<ColumnStats> {
    extract_rg_col_stats_with_order(rg, file_col_idx, dt, None)
}

pub(crate) fn extract_rg_col_stats_with_order(
    rg: &RowGroupMetaData,
    file_col_idx: usize,
    dt: &DataType,
    column_order: Option<ColumnOrder>,
) -> Option<ColumnStats> {
    if *dt == DataType::Variant {
        return None;
    }
    let col_meta = rg.columns().get(file_col_idx)?;
    let stats = col_meta.statistics()?;
    let order_ok =
        column_order.is_none_or(|order| is_column_order_compatible(order, col_meta.column_descr()));
    let (min, max) = if order_ok {
        let min = stats_bytes_to_scalar(stats, true, dt, col_meta.column_descr());
        let max = stats_bytes_to_scalar(stats, false, dt, col_meta.column_descr());
        if matches!((&min, &max), (Some(min), Some(max)) if min.sql_partial_cmp(max).is_some_and(|ord| ord.is_gt()))
        {
            return None;
        }
        (min, max)
    } else {
        (None, None)
    };
    let null_count = stats.null_count_opt();
    Some(ColumnStats {
        min,
        max,
        null_count,
    })
}

pub(crate) fn stats_bytes_to_scalar(
    stats: &Statistics,
    is_min: bool,
    dt: &DataType,
    descr: &ColumnDescriptor,
) -> Option<ScalarValue> {
    if stats.is_min_max_deprecated()
        && !matches!(
            (descr.physical_type(), descr.sort_order()),
            (PhysicalType::BOOLEAN, _)
                | (PhysicalType::INT32 | PhysicalType::INT64, SortOrder::SIGNED)
        )
    {
        // Only physical booleans and signed integers have compatible legacy ordering.
        return None;
    }
    let bytes = if is_min {
        stats.min_bytes_opt()?
    } else {
        stats.max_bytes_opt()?
    };
    decode_statistic_bound(bytes, dt, descr)
}

pub(super) fn decode_statistic_bound(
    bytes: &[u8],
    dt: &DataType,
    descr: &ColumnDescriptor,
) -> Option<ScalarValue> {
    if let Some(conversion) = scalar_encoding(descr).ok()? {
        // INT96 has no defined sort order.
        return match conversion {
            ScalarEncoding::Int96 => None,
            _ => conversion
                .decode(bytes)
                .ok()
                .filter(|v| !matches!(v, ScalarValue::Float32(f) if f.is_nan())),
        };
    }
    match dt {
        DataType::Decimal(p, s) => {
            let val = match descr.physical_type() {
                PhysicalType::INT32 => i128::from(i32::from_le_bytes(bytes.try_into().ok()?)),
                PhysicalType::INT64 => i128::from(i64::from_le_bytes(bytes.try_into().ok()?)),
                PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                    goose_ir::decimal::from_be_bytes(bytes).ok()?
                }
                _ => return None,
            };
            goose_ir::decimal::checked(val, *p, *s).ok()
        }
        DataType::Boolean if !bytes.is_empty() => Some(ScalarValue::Boolean(bytes[0] != 0)),
        DataType::Binary
            if descr.physical_type() != PhysicalType::FIXED_LEN_BYTE_ARRAY
                || usize::try_from(descr.type_length()).ok().filter(|&n| n > 0)
                    == Some(bytes.len()) =>
        {
            Some(ScalarValue::Binary(bytes.to_vec()))
        }
        DataType::Int8 | DataType::Int16 => {
            let n = i32::from_le_bytes(bytes.try_into().ok()?);
            ScalarValue::from_integer(i128::from(n), dt).ok()
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => {
            let n = u32::from_le_bytes(bytes.try_into().ok()?);
            ScalarValue::from_integer(i128::from(n), dt).ok()
        }
        DataType::UInt64 => Some(ScalarValue::UInt64(u64::from_le_bytes(
            bytes.try_into().ok()?,
        ))),
        DataType::Int32 if bytes.len() >= 4 => Some(ScalarValue::Int32(i32::from_le_bytes(
            bytes[..4].try_into().ok()?,
        ))),
        DataType::Date32 if bytes.len() >= 4 => Some(ScalarValue::Date32(i32::from_le_bytes(
            bytes[..4].try_into().ok()?,
        ))),
        DataType::Int64 if bytes.len() >= 8 => Some(ScalarValue::Int64(i64::from_le_bytes(
            bytes[..8].try_into().ok()?,
        ))),
        DataType::TimestampMicros if bytes.len() >= 8 => Some(ScalarValue::TimestampMicros(
            i64::from_le_bytes(bytes[..8].try_into().ok()?),
        )),
        DataType::Float32 => {
            let value = f32::from_le_bytes(bytes.try_into().ok()?);
            (!value.is_nan()).then_some(ScalarValue::Float32(value))
        }
        DataType::Float64 => {
            let value = f64::from_le_bytes(bytes.try_into().ok()?);
            (!value.is_nan()).then_some(ScalarValue::Float64(value))
        }
        DataType::Utf8 => std::str::from_utf8(bytes)
            .ok()
            .map(|s| ScalarValue::Utf8(s.to_string())),
        _ => None,
    }
}

pub(crate) fn row_group_rows(meta: &RowGroupMetaData) -> exn::Result<usize, IoError> {
    usize::try_from(meta.num_rows())
        .map_err(|_| IoError::data_corruption("Invalid Parquet row group row count").into())
}

#[cfg(test)]
mod tests {
    use parquet::data_type::ByteArray;
    use parquet::data_type::FixedLenByteArray;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::ColumnPath;
    use parquet::schema::types::SchemaDescriptor;
    use parquet::schema::types::Type;

    use super::*;

    fn with_storage(
        desc: &ColumnDescriptor,
        physical_type: PhysicalType,
        type_length: i32,
    ) -> ColumnDescriptor {
        ColumnDescriptor::new(
            Arc::new(Type::PrimitiveType {
                basic_info: desc.self_type().get_basic_info().clone(),
                physical_type,
                type_length,
                scale: desc.type_scale(),
                precision: desc.type_precision(),
            }),
            0,
            0,
            ColumnPath::new(vec![desc.name().to_owned()]),
        )
    }

    #[test]
    fn annotated_scalar_layout_rejects_mismatched_storage() {
        let schema = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message root {
                    REQUIRED INT64 stamp (TIMESTAMP(MICROS,false));
                    REQUIRED INT32 time_ms (TIME(MILLIS,false));
                    REQUIRED INT64 time_us (TIME(MICROS,false));
                    REQUIRED INT64 time_ns (TIME(NANOS,false));
                    REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
                    REQUIRED FIXED_LEN_BYTE_ARRAY(2) half (FLOAT16);
                    REQUIRED INT64 legacy_stamp (TIMESTAMP_MILLIS);
                    REQUIRED INT32 legacy_time (TIME_MILLIS);
                }",
            )
            .unwrap(),
        ));
        // The schema parser rejects invalid annotations, so construct the mismatched
        // descriptors directly to exercise the guards before physical decoding.
        for (index, physical_type, type_length) in [
            (0, PhysicalType::INT32, -1),
            (1, PhysicalType::INT64, -1),
            (2, PhysicalType::INT32, -1),
            (3, PhysicalType::INT32, -1),
            (4, PhysicalType::FIXED_LEN_BYTE_ARRAY, 15),
            (4, PhysicalType::BYTE_ARRAY, 16),
            (5, PhysicalType::FIXED_LEN_BYTE_ARRAY, 3),
            (5, PhysicalType::FLOAT, 2),
            (6, PhysicalType::INT32, -1),
            (7, PhysicalType::INT64, -1),
        ] {
            let desc = with_storage(&schema.column(index), physical_type, type_length);
            assert_eq!(
                map_parquet_type(&desc).unwrap_err().code,
                goose_ir::ErrorCode::DataCorruption
            );
            assert!(
                matches!(scalar_encoding(&desc), Err(err) if err.code == goose_ir::ErrorCode::DataCorruption)
            );
        }
    }

    #[test]
    fn scalar_annotations_validate_widths_and_decimal_capacity() {
        use PhysicalType::*;

        let schema = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message root {
                    REQUIRED BINARY dec10 (DECIMAL(10,2));
                    REQUIRED BINARY dec19 (DECIMAL(19,0));
                    REQUIRED BINARY string (STRING);
                    REQUIRED BINARY utf8 (UTF8);
                    REQUIRED BINARY json (JSON);
                    REQUIRED INT32 day (DATE);
                    REQUIRED INT32 small (INTEGER(8,false));
                    REQUIRED INT64 big (INTEGER(64,true));
                    REQUIRED INT64 legacy_big (UINT_64);
                    REQUIRED FIXED_LEN_BYTE_ARRAY(16) bytes;
                    REQUIRED INT96 legacy_timestamp;
                }",
            )
            .unwrap(),
        ));

        for (index, physical, length) in [
            (0, INT32, -1),
            (0, FIXED_LEN_BYTE_ARRAY, 4),
            (0, DOUBLE, -1),
            (1, INT64, -1),
            (1, FIXED_LEN_BYTE_ARRAY, 17),
            (2, FIXED_LEN_BYTE_ARRAY, 16),
            (3, INT96, -1),
            (4, INT64, -1),
            (5, INT64, -1),
            (6, INT64, -1),
            (7, INT32, -1),
            (8, INT32, -1),
            (9, FIXED_LEN_BYTE_ARRAY, 0),
        ] {
            let invalid = with_storage(&schema.column(index), physical, length);
            assert_eq!(
                map_parquet_type(&invalid).unwrap_err().code,
                goose_ir::ErrorCode::DataCorruption
            );
        }

        let fixed = with_storage(&schema.column(0), FIXED_LEN_BYTE_ARRAY, 5);
        assert_eq!(map_parquet_type(&fixed).unwrap(), DataType::Decimal(10, 2));
        assert!(matches!(
            scalar_encoding(&schema.column(10)),
            Ok(Some(ScalarEncoding::Int96))
        ));
        let annotated_int96 = with_storage(&schema.column(3), INT96, -1);
        assert!(matches!(
            scalar_encoding(&annotated_int96),
            Err(err) if err.code == goose_ir::ErrorCode::DataCorruption
        ));
    }

    #[test]
    fn deprecated_statistics_require_boolean_or_signed_integer_physical_order() {
        let schema = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message root {
                    REQUIRED BOOLEAN flag;
                    REQUIRED INT32 day (DATE);
                    REQUIRED INT64 stamp (TIMESTAMP_MILLIS);
                    REQUIRED INT32 unsigned (UINT_32);
                    REQUIRED BINARY text (UTF8);
                    REQUIRED DOUBLE fp;
                }",
            )
            .unwrap(),
        ));
        let cases = [
            (
                Statistics::boolean(Some(false), Some(true), None, Some(0), true),
                Some(ScalarValue::Boolean(false)),
            ),
            (
                Statistics::int32(Some(-1), Some(1), None, Some(0), true),
                Some(ScalarValue::Date32(-1)),
            ),
            (
                Statistics::int64(Some(-1), Some(1), None, Some(0), true),
                Some(ScalarValue::TimestampMicros(-1_000)),
            ),
            (
                Statistics::int32(Some(-1), Some(1), None, Some(0), true),
                None,
            ),
            (
                Statistics::byte_array(
                    Some(ByteArray::from("a")),
                    Some(ByteArray::from("z")),
                    None,
                    Some(0),
                    true,
                ),
                None,
            ),
            (
                Statistics::double(Some(-1.0), Some(1.0), None, Some(0), true),
                None,
            ),
        ];
        for (index, (stats, expected_min)) in cases.into_iter().enumerate() {
            let desc = schema.column(index);
            let dt = map_parquet_type(&desc).unwrap();
            assert_eq!(
                stats_bytes_to_scalar(&stats, true, &dt, &desc),
                expected_min
            );
        }
    }

    #[test]
    fn modern_floating_statistics_skip_nan_bounds_but_keep_infinity() {
        let schema = SchemaDescriptor::new(Arc::new(
            parse_message_type("message root { REQUIRED FLOAT f; REQUIRED DOUBLE d; }").unwrap(),
        ));
        let cases = [
            (
                Statistics::float(Some(f32::NAN), Some(f32::INFINITY), None, Some(0), false),
                ScalarValue::Float32(f32::INFINITY),
            ),
            (
                Statistics::double(Some(f64::NAN), Some(f64::INFINITY), None, Some(0), false),
                ScalarValue::Float64(f64::INFINITY),
            ),
        ];
        for (index, (stats, expected_max)) in cases.into_iter().enumerate() {
            let desc = schema.column(index);
            let dt = map_parquet_type(&desc).unwrap();
            assert!(stats_bytes_to_scalar(&stats, true, &dt, &desc).is_none());
            assert_eq!(
                stats_bytes_to_scalar(&stats, false, &dt, &desc),
                Some(expected_max)
            );
        }
    }

    #[test]
    fn uuid_and_float16_ignore_deprecated_statistics_bounds() {
        let schema = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message root {
                    REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
                    REQUIRED FIXED_LEN_BYTE_ARRAY(2) half (FLOAT16);
                }",
            )
            .unwrap(),
        ));
        for (index, data, expected) in [
            (
                0,
                vec![0; 16],
                ScalarValue::Utf8("00000000-0000-0000-0000-000000000000".to_string()),
            ),
            (1, vec![0, 0xbc], ScalarValue::Float32(-1.0)),
        ] {
            let desc = schema.column(index);
            let ty = map_parquet_type(&desc).unwrap();
            let value = FixedLenByteArray::from(data);
            for deprecated in [true, false] {
                let stats = Statistics::fixed_len_byte_array(
                    Some(value.clone()),
                    Some(value.clone()),
                    None,
                    Some(0),
                    deprecated,
                );
                for is_min in [true, false] {
                    let bound = stats_bytes_to_scalar(&stats, is_min, &ty, &desc);
                    assert_eq!(bound, (!deprecated).then_some(expected.clone()));
                }
            }
        }
    }

    #[test]
    fn column_order_rejects_undefined_non_boolean_non_signed_int_and_empty_fixed_bounds() {
        let schema = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message root {
                    REQUIRED BOOLEAN flag;
                    REQUIRED INT32 i32_col;
                    REQUIRED INT64 i64_col;
                    REQUIRED INT32 uint_col (UINT_32);
                    REQUIRED BINARY text (UTF8);
                    REQUIRED FIXED_LEN_BYTE_ARRAY(2) half (FLOAT16);
                    REQUIRED BINARY dec (DECIMAL(10, 2));
                    REQUIRED FIXED_LEN_BYTE_ARRAY(16) fixed_bin;
                }",
            )
            .unwrap(),
        ));
        assert!(is_column_order_compatible(
            ColumnOrder::UNDEFINED,
            &schema.column(0)
        ));
        assert!(is_column_order_compatible(
            ColumnOrder::UNDEFINED,
            &schema.column(1)
        ));
        assert!(is_column_order_compatible(
            ColumnOrder::UNDEFINED,
            &schema.column(2)
        ));
        for col in [3, 4, 5, 6] {
            assert!(
                !is_column_order_compatible(ColumnOrder::UNDEFINED, &schema.column(col)),
                "UNDEFINED order must be rejected for column {col}"
            );
            assert!(!is_column_order_compatible(
                ColumnOrder::UNKNOWN,
                &schema.column(col)
            ));
        }
        assert!(is_column_order_compatible(
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNSIGNED),
            &schema.column(4)
        ));
        assert!(is_column_order_compatible(
            ColumnOrder::IEEE_754_TOTAL_ORDER,
            &schema.column(5)
        ));
        assert!(is_column_order_compatible(
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
            &schema.column(5)
        ));
        assert!(is_column_order_compatible(
            ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED),
            &schema.column(6)
        ));
        assert!(decode_statistic_bound(b"", &DataType::Binary, &schema.column(7)).is_none());
        assert_eq!(
            decode_statistic_bound(&[0xab; 16], &DataType::Binary, &schema.column(7)),
            Some(ScalarValue::Binary(vec![0xab; 16]))
        );
    }

    #[test]
    fn int96_handles_signed_julian_day_and_rejects_excess_nanos() {
        let negative_julian = (-1_i32) as u32;
        let expected = (i128::from(-1) - 2_440_588) * 86_400_000_000;
        assert_eq!(
            int96_to_micros(&[0, 0, negative_julian]).unwrap(),
            expected as i64
        );
        let invalid_nanos = 86_400_000_000_000_u64;
        let err = int96_to_micros(&[
            invalid_nanos as u32,
            (invalid_nanos >> 32) as u32,
            2_440_588,
        ])
        .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
    }
}
