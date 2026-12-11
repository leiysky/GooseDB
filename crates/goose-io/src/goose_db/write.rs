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

use std::collections::BTreeMap;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::io::Cursor;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_ir::ParquetEncoderProfile;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_vector::RowVector;
use goose_vector::TableSource;
use serde::Deserialize;
use serde::Serialize;

use super::catalog;
use super::catalog::encode_delta_fb;
use super::catalog::encode_snapshot_fb;
use super::catalog::summarize_columns;
use super::catalog::CatalogRead;
use super::catalog::ColumnSummaries;
use super::catalog::DeltaMutation;
use super::catalog::MergedColumnSummary;
use super::catalog::OwnedCatalog;
use super::catalog::OwnedTableEntry;
use super::catalog::ASSIGNED_FIELD_IDS_KEY;
use super::codec::CodecChoice;
use super::encoding::EncodingChoice;
use super::io_error;
use super::paged;
use super::root::check_ro_compat_writable;
use super::root::read_committed_catalog;
use super::root::read_local_root;
use super::root::root_from_tail;
use super::root::write_footer;
use super::root::write_slot;
use super::root::LocationReader;
use super::root::Root;
use super::schema::GooseSchema;
use super::schema::TableHll;
use super::stripe;
use super::stripe::BlockSpan;
use super::stripe::StripeDeltaCollector;
use super::stripe::StripeMeta;
use super::stripe::StripeOptions;
use super::stripe::StripeSizing;
use super::stripe::StripeWriter;
use super::stripe::READ_BATCH_ROWS;
use super::GooseDb;
use super::DATA_START;
use super::FRAGMENT_TABLE;
use crate::adaptive_encoder::EncoderProfile;
use crate::credentials::StorageCredentials;
use crate::object_store::run_io;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;
use crate::sink::SinkWriteMode;
use crate::IoError;
use crate::OpenDalObjectStore;
use crate::PreadFile;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GooseColumnWriteOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encoding: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compression: Option<String>,
}

/// Table-level sort / clustering key specification by column name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GooseSortKey {
    pub column: String,
    pub descending: bool,
    pub nulls_first: bool,
}

impl GooseSortKey {
    /// Ascending sort key (`NULLS LAST`).
    pub fn asc(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            descending: false,
            nulls_first: false,
        }
    }

    /// Descending sort key (`NULLS LAST`).
    pub fn desc(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            descending: true,
            nulls_first: false,
        }
    }
}

/// Summary returned when [`GooseFileWriter::finish`] commits a local `.goose` file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GooseWriteSummary {
    pub rows: u64,
    pub file_bytes: u64,
    pub catalog_uncompressed_bytes: u64,
    pub catalog_compressed_bytes: u64,
}

/// Write settings stored with each table in a Goose container.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GooseWriteOptions {
    pub profile: EncoderProfile,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub column_options: BTreeMap<String, GooseColumnWriteOptions>,
    pub compression: Option<String>,
    pub target_stripe_bytes: Option<u64>,
    pub target_column_chunk_bytes: Option<u64>,
    pub stripe_rows: Option<usize>,
    /// Target rows per page (`None` = default 4,096); stored as advisory hint in
    /// `TableWriteOptions`.
    pub page_rows: Option<usize>,
}

impl GooseWriteOptions {
    pub fn from_sink_options(options: &SinkOptions) -> Self {
        Self {
            profile: match options.profile {
                ParquetEncoderProfile::FastQuery => EncoderProfile::FastQuery,
                ParquetEncoderProfile::Balanced => EncoderProfile::Balanced,
                ParquetEncoderProfile::CompactArchive => EncoderProfile::CompactArchive,
            },
            column_options: options
                .column_options
                .iter()
                .map(|(name, o)| {
                    (
                        name.clone(),
                        GooseColumnWriteOptions {
                            encoding: o.encoding.clone(),
                            compression: o.compression.clone(),
                        },
                    )
                })
                .collect(),
            compression: options.compression.clone(),
            target_stripe_bytes: options.target_row_group_bytes,
            target_column_chunk_bytes: options.target_column_chunk_bytes,
            stripe_rows: options.row_group_rows,
            page_rows: None,
        }
    }

    pub fn to_sink_options(&self) -> SinkOptions {
        SinkOptions {
            profile: match self.profile {
                EncoderProfile::FastQuery => ParquetEncoderProfile::FastQuery,
                EncoderProfile::Balanced => ParquetEncoderProfile::Balanced,
                EncoderProfile::CompactArchive => ParquetEncoderProfile::CompactArchive,
            },
            column_options: self
                .column_options
                .iter()
                .map(|(name, o)| {
                    (
                        name.clone(),
                        goose_ir::ColumnWriteOptions {
                            encoding: o.encoding.clone(),
                            compression: o.compression.clone(),
                        },
                    )
                })
                .collect(),
            compression: self.compression.clone(),
            target_row_group_bytes: self.target_stripe_bytes,
            target_column_chunk_bytes: self.target_column_chunk_bytes,
            row_group_rows: self.stripe_rows,
            ..SinkOptions::default()
        }
    }

    pub(crate) fn is_default(&self) -> bool {
        *self == Self::default()
    }

    pub fn validate_for_schema(&self, schema: &Schema) -> Result<(), IoError> {
        self.prepare(schema).map(|_| ())
    }

    fn prepare(&self, schema: &Schema) -> Result<StripeOptions, IoError> {
        fn dimension(value: u64, key: &str) -> Result<usize, IoError> {
            usize::try_from(value)
                .ok()
                .filter(|&n| n > 0)
                .ok_or_else(|| {
                    IoError::invalid_sql(format!("Goose {key} must be a positive addressable size"))
                        .into()
                })
        }
        let mut sizing = StripeSizing::default().with_exact_rows(self.stripe_rows)?;
        if let Some(value) = self.target_stripe_bytes {
            sizing.target_stripe_bytes = dimension(value, "target_stripe_bytes")?;
        }
        if let Some(value) = self.target_column_chunk_bytes {
            sizing.target_column_chunk_bytes = dimension(value, "target_column_chunk_bytes")?;
        }
        let codec = CodecChoice::parse(self.compression.as_deref())?;
        let mut column_options = BTreeMap::new();
        for (name, opts) in &self.column_options {
            if opts.encoding.is_none() && opts.compression.is_none() {
                exn::bail!(IoError::invalid_sql(format!(
                    "Goose column '{name}' requires an encoding or compression option"
                )));
            }
            let field = schema
                .fields
                .iter()
                .find(|field| &field.name == name)
                .ok_or_else(|| IoError::invalid_sql(format!("Unknown Goose column '{name}'")))?;
            let encoding = EncodingChoice::parse(opts.encoding.as_deref())?;
            if !encoding.compatible(&field.data_type) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Goose encoding {encoding:?} is incompatible with column '{name}' ({})",
                    field.data_type
                )));
            }
            let compression = match &opts.compression {
                Some(value) => CodecChoice::parse(Some(value))?,
                None => codec,
            };
            column_options.insert(name.clone(), (encoding, compression));
        }
        let page_rows = match self.page_rows {
            Some(n) if (1..=stripe::MAX_STRIPE_ROWS).contains(&n) => n,
            Some(_) => exn::bail!(IoError::invalid_sql(
                "Goose page_rows must be between 1 and 1048576"
            )),
            None => paged::V2_PAGE_ROWS,
        };
        Ok(StripeOptions {
            profile: self.profile,
            codec,
            column_options,
            sizing,
            page_rows,
        })
    }
}

pub(super) enum WriteTarget<'a> {
    Owned(&'a mut OwnedTableEntry),
    Delta {
        options: GooseWriteOptions,
        collector: &'a mut StripeDeltaCollector,
    },
}

impl WriteTarget<'_> {
    pub(super) fn prepare_options(&self, schema: &Schema) -> Result<StripeOptions, IoError> {
        match self {
            Self::Owned(t) => t.options.prepare(schema),
            Self::Delta { options, .. } => options.prepare(schema),
        }
    }

    pub(super) fn push_batch(
        &mut self,
        file: &mut (impl Seek + Write),
        writer: &mut StripeWriter,
        batch: &RowVector,
    ) -> Result<(), IoError> {
        match self {
            Self::Owned(t) => writer.push_to_table(file, t, batch),
            Self::Delta { collector, .. } => writer.push_to_delta(file, collector, batch),
        }
    }

    pub(super) fn flush_writer(
        &mut self,
        file: &mut (impl Seek + Write),
        writer: &mut StripeWriter,
    ) -> Result<(), IoError> {
        match self {
            Self::Owned(t) => writer.flush_to_table(file, t),
            Self::Delta { collector, .. } => writer.flush_to_delta(file, collector),
        }
    }

    pub(super) fn push_stripe_and_hlls(
        &mut self,
        stripe: StripeMeta,
        hlls: &[Option<TableHll>],
    ) -> Result<(), IoError> {
        match self {
            Self::Owned(t) => t.push_stripe(stripe, hlls),
            Self::Delta { collector, .. } => collector.push(stripe, hlls),
        }
    }

    fn merge_fragment_summaries(&mut self, frag_sums: &[MergedColumnSummary]) {
        let target_sums = match self {
            Self::Owned(t) => &mut t.column_summaries,
            Self::Delta { collector, .. } => &mut collector.summaries,
        };
        for (dst, src) in target_sums.iter_mut().zip(frag_sums) {
            if let Some(hll) = &src.hll {
                match &mut dst.hll {
                    Some(d) => d.merge_slice(&hll.regs),
                    None => dst.hll = Some(hll.clone()),
                }
            }
        }
    }
}

fn open_existing_for_write(path: &Path) -> Result<Option<(File, CatalogRead, u64)>, IoError> {
    match OpenOptions::new().read(true).write(true).open(path) {
        Ok(file) => {
            let len = file.metadata().map_err(io_error)?.len();
            let reader = PreadFile::from_file(Arc::new(file.try_clone().map_err(io_error)?))?;
            let read = read_local_root(&reader, len)?;
            check_ro_compat_writable(read.root)?;
            let generation = read
                .root
                .generation
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Goose generation overflow"))?;
            if len != read.root.committed_len {
                let device = crate::local_io::Device::for_file(&file.metadata().map_err(io_error)?);
                let _truncate = device.acquire(0).map_err(|e| (*e).clone())?;
                file.set_len(read.root.committed_len).map_err(io_error)?;
                file.sync_data().map_err(io_error)?;
            }
            Ok(Some((file, read, generation)))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(io_error(e).into()),
    }
}

pub(super) fn create_empty_local_locked(path: &Path) -> Result<(), IoError> {
    let (file, staging) = TemporaryDb::create(path)?;
    let mut file = crate::local_io::AdmittedFile::new(file).map_err(io_error)?;
    file.seek(SeekFrom::Start(DATA_START)).map_err(io_error)?;
    let payload = encode_snapshot_fb(&OwnedCatalog::default())?;
    publish_local(&mut file, 1, &payload)?;
    drop(file);
    staging.publish(path)?;
    crate::caching::invalidate_process_cache_version(&path.to_string_lossy());
    Ok(())
}

pub(super) fn drop_table_local_locked(path: &Path, name: &str) -> Result<(), IoError> {
    let Some((file, read, generation)) = open_existing_for_write(path)? else {
        exn::bail!(IoError::table_not_found(format!(
            "Goose table '{name}' does not exist"
        )));
    };
    if !read.catalog.tables.contains_key(name) {
        exn::bail!(IoError::table_not_found(format!(
            "Goose table '{name}' does not exist"
        )));
    }
    let mut file = crate::local_io::AdmittedFile::new(file).map_err(io_error)?;
    file.seek(SeekFrom::Start(read.root.committed_len))
        .map_err(io_error)?;
    let payload = match encode_delta_fb((read.root, read.chain), DeltaMutation::DropTable(name))? {
        Some(delta) => delta,
        None => {
            let mut owned = read.catalog.materialize_owned()?;
            owned.tables.remove(name);
            encode_snapshot_fb(&owned)?
        }
    };
    publish_local(&mut file, generation, &payload)?;
    crate::caching::invalidate_process_cache_version(&path.to_string_lossy());
    Ok(())
}

pub(super) fn write_table_local_locked(
    path: &Path,
    name: &str,
    schema: &Schema,
    mode: SinkWriteMode,
    options: Option<&GooseWriteOptions>,
    write_fn: impl FnOnce(
        &mut crate::local_io::AdmittedFile,
        &mut WriteTarget<'_>,
    ) -> Result<(), IoError>,
) -> Result<(), IoError> {
    if name.is_empty() {
        exn::bail!(IoError::invalid_sql("Goose table name cannot be empty"));
    }
    if let Some((file, read, generation)) = open_existing_for_write(path)? {
        let mut file = crate::local_io::AdmittedFile::new(file).map_err(io_error)?;
        file.seek(SeekFrom::Start(read.root.committed_len))
            .map_err(io_error)?;
        let existing = read.catalog.tables.get(name);
        // Fast zero-materialization delta append when appending to an existing table!
        if mode == SinkWriteMode::Append {
            if let Some(loc) = existing {
                if !loc.ir_schema.same_layout(schema) {
                    exn::bail!(IoError::type_mismatch(format!(
                        "Schema of append does not match Goose table '{name}'"
                    )));
                }
                let mut collector = StripeDeltaCollector::new(loc.next_stripe_id, schema.len());
                let mut target = WriteTarget::Delta {
                    options: loc.options.clone(),
                    collector: &mut collector,
                };
                write_fn(&mut file, &mut target)?;
                let payload = match encode_delta_fb(
                    (read.root, read.chain),
                    DeltaMutation::AppendStripes {
                        table_name: name,
                        stripes: &collector.stripes,
                        delta_summaries: &collector.summaries,
                        added_rows: collector.added_rows,
                        added_storage_bytes: collector.added_storage_bytes,
                    },
                )? {
                    Some(delta) => delta,
                    None => {
                        let mut owned = read.catalog.materialize_owned()?;
                        let tbl = owned.tables.get_mut(name).unwrap();
                        tbl.next_stripe_id = collector.next_stripe_id;
                        tbl.total_rows = tbl.total_rows.saturating_add(collector.added_rows);
                        tbl.total_storage_bytes = tbl
                            .total_storage_bytes
                            .saturating_add(collector.added_storage_bytes);
                        tbl.stripes.extend(collector.stripes);
                        for (dst, src) in tbl.column_summaries.iter_mut().zip(&collector.summaries)
                        {
                            dst.merge_from(src);
                        }
                        encode_snapshot_fb(&owned)?
                    }
                };
                publish_local(&mut file, generation, &payload)?;
                crate::caching::invalidate_process_cache_version(&path.to_string_lossy());
                return Ok(());
            }
        }
        // New table or Overwrite: check ErrorIfExists, write new table entry, emit PutTable delta.
        if mode == SinkWriteMode::ErrorIfExists && existing.is_some() {
            exn::bail!(IoError::cas_conflict(format!(
                "Goose table '{name}' already exists"
            )));
        }
        let table_opts = match (mode, existing, options) {
            (SinkWriteMode::Overwrite, Some(loc), None) => loc.options.clone(),
            (_, _, Some(o)) => o.clone(),
            _ => GooseWriteOptions::default(),
        };
        let mut new_table = OwnedTableEntry::new(name, schema, table_opts);
        let mut target = WriteTarget::Owned(&mut new_table);
        write_fn(&mut file, &mut target)?;
        let payload =
            match encode_delta_fb((read.root, read.chain), DeltaMutation::PutTable(&new_table))? {
                Some(delta) => delta,
                None => {
                    let mut owned = read.catalog.materialize_owned()?;
                    owned.tables.insert(name.to_owned(), new_table);
                    encode_snapshot_fb(&owned)?
                }
            };
        publish_local(&mut file, generation, &payload)?;
        crate::caching::invalidate_process_cache_version(&path.to_string_lossy());
        return Ok(());
    }
    let (file, staging) = TemporaryDb::create(path)?;
    let mut file = crate::local_io::AdmittedFile::new(file).map_err(io_error)?;
    file.seek(SeekFrom::Start(DATA_START)).map_err(io_error)?;
    let mut catalog = OwnedCatalog::default();
    {
        let table = catalog.table_mut(name, schema, mode, options)?;
        let mut target = WriteTarget::Owned(table);
        write_fn(&mut file, &mut target)?;
    }
    let payload = encode_snapshot_fb(&catalog)?;
    publish_local(&mut file, 1, &payload)?;
    drop(file);
    staging.publish(path)?;
    crate::caching::invalidate_process_cache_version(&path.to_string_lossy());
    Ok(())
}

pub(super) fn publish_local(
    file: &mut crate::local_io::AdmittedFile,
    generation: u64,
    payload: &[u8],
) -> Result<Root, IoError> {
    let root = write_footer(file, generation, payload)?;
    file.with_device(0, |raw| {
        raw.sync_data().map_err(io_error)?;
        write_slot(raw, root).map_err(|e| (*e).clone())?;
        raw.sync_data().map_err(io_error)
    })?;
    Ok(root)
}

struct TemporaryDb(PathBuf);

impl TemporaryDb {
    fn create(path: &Path) -> Result<(File, Self), IoError> {
        let staging = path.with_file_name(format!(".goose-tmp-{}.goose", new_run_id()));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&staging)
            .map_err(io_error)?;
        Ok((file, Self(staging)))
    }

    fn publish(self, path: &Path) -> Result<(), IoError> {
        let device = crate::local_io::Device::for_parent(path).map_err(io_error)?;
        let _publish = device.acquire(0).map_err(|e| (*e).clone())?;
        std::fs::rename(&self.0, path).map_err(io_error)?;
        crate::local_io::sync_parent_dir(path).map_err(io_error)?;
        Ok(())
    }
}

impl Drop for TemporaryDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Physical storage and live catalog statistics for a committed snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GooseStorageStats {
    pub generation: u64,
    pub file_bytes: u64,
    pub committed_bytes: u64,
    pub live_data_bytes: u64,
    pub catalog_bytes: u64,
    pub reclaimable_bytes: u64,
    pub catalog_delta_depth: usize,
    pub tables: usize,
    pub stripes: usize,
}

/// Thresholds for opting in to a local compaction rewrite.
#[derive(Debug, Clone, Copy)]
pub struct GooseAutoCompactPolicy {
    pub min_file_bytes: u64,
    pub min_reclaimable_bytes: u64,
    pub min_reclaimable_fraction: f64,
}

impl Default for GooseAutoCompactPolicy {
    fn default() -> Self {
        Self {
            min_file_bytes: 64 << 20,
            min_reclaimable_bytes: 16 << 20,
            min_reclaimable_fraction: 0.25,
        }
    }
}

/// Result of rewriting the live tables into a new local Goose database.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct GooseCompactionReport {
    pub tables: usize,
    pub stripes_before: usize,
    pub stripes_after: usize,
    pub bytes_before: u64,
    pub bytes_after: u64,
    pub bytes_reclaimed: u64,
    pub dry_run: bool,
}

/// Rewrites a local database into a sibling file and publishes it with a single rename.
pub fn compact_goose_db(
    path: impl AsRef<Path>,
    dry_run: bool,
) -> Result<GooseCompactionReport, IoError> {
    let path = path.as_ref();
    let _lock = lock_sink_target(path)?;
    let db = GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default())?;
    compact_goose_db_locked(path, &db, dry_run)
}

/// Compacts a local file when its obsolete bytes meet all configured thresholds.
pub fn compact_goose_db_if_needed(
    path: impl AsRef<Path>,
    policy: &GooseAutoCompactPolicy,
) -> Result<Option<GooseCompactionReport>, IoError> {
    if !(0.0..=1.0).contains(&policy.min_reclaimable_fraction) {
        exn::bail!(IoError::invalid_sql(
            "Goose compaction fraction must be between zero and one"
        ));
    }
    let path = path.as_ref();
    let _lock = lock_sink_target(path)?;
    let db = GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default())?;
    let stats = db.storage_stats();
    if stats.file_bytes < policy.min_file_bytes
        || stats.reclaimable_bytes == 0
        || stats.reclaimable_bytes < policy.min_reclaimable_bytes
        || (stats.reclaimable_bytes as f64)
            < (stats.file_bytes as f64) * policy.min_reclaimable_fraction
    {
        return Ok(None);
    }
    compact_goose_db_locked(path, &db, false).map(Some)
}

fn compact_goose_db_locked(
    path: &Path,
    db: &GooseDb,
    dry_run: bool,
) -> Result<GooseCompactionReport, IoError> {
    check_ro_compat_writable(db.root)?;
    let bytes_before = db.file_len;
    let (file, staging) = TemporaryDb::create(path)?;
    file.set_permissions(std::fs::metadata(path).map_err(io_error)?.permissions())
        .map_err(io_error)?;
    let mut file = crate::local_io::AdmittedFile::new(file).map_err(io_error)?;
    file.seek(SeekFrom::Start(DATA_START)).map_err(io_error)?;
    let mut catalog = OwnedCatalog {
        metadata: db.catalog.file_metadata.clone(),
        tables: BTreeMap::new(),
    };
    let mut stripes_before = 0;
    let mut stripes_after = 0;
    for (name, schema) in db.tables()? {
        let src = db.open_table(&name, Some(&name))?;
        let table = catalog.table_mut(
            &name,
            &schema,
            SinkWriteMode::ErrorIfExists,
            Some(src.write_options()),
        )?;
        if let Some(loc) = db.catalog.tables.get(&name) {
            table.metadata = loc.metadata.clone();
            table.schema = loc.schema.clone();
            table.sort_keys = loc.sort_keys.clone();
        }
        let (morsels, _) = src.plan_morsels(None, &[], READ_BATCH_ROWS)?;
        stripes_before += morsels.len();
        let mut writer = StripeWriter::new(&schema, table.options.prepare(&schema)?);
        for morsel in &morsels {
            let batch = src.read_stripe(morsel, usize::MAX)?;
            writer.push_to_table(&mut file, table, &batch)?;
        }
        writer.flush_to_table(&mut file, table)?;
        stripes_after += table.stripes.len();
    }
    let generation = db
        .root
        .generation
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Goose generation overflow"))?;
    let payload = encode_snapshot_fb(&catalog)?;
    let root = publish_local(&mut file, generation, &payload)?;
    file.with_device(0, |raw| raw.sync_all().map_err(io_error))?;
    drop(file);
    let bytes_after = root.committed_len;
    if !dry_run {
        staging.publish(path)?;
        crate::caching::invalidate_process_cache_version(&path.to_string_lossy());
    }
    Ok(GooseCompactionReport {
        tables: catalog.tables.len(),
        stripes_before,
        stripes_after,
        bytes_before,
        bytes_after,
        bytes_reclaimed: bytes_before.saturating_sub(bytes_after),
        dry_run,
    })
}

/// Streaming local `.goose` v1 container writer for creating one or more tables in a single pass.
///
/// Rows stream into a temporary file in the destination directory. [`GooseFileWriter::finish`]
/// syncs it and renames it over the destination; dropping the writer or a failed write removes
/// the temporary file and leaves any existing file at the destination untouched.
pub struct GooseFileWriter {
    file: File,
    catalog: OwnedCatalog,
    total_rows: u64,
    path: PathBuf,
    staging: TemporaryDb,
}

/// Streaming writer for a single table inside a [`GooseFileWriter`].
pub struct GooseTableWriter<'a> {
    parent: &'a mut GooseFileWriter,
    table: OwnedTableEntry,
    stripes: StripeWriter,
    rows: u64,
}

impl GooseFileWriter {
    /// Starts a new local `.goose` v1 container that replaces any existing file at `path`
    /// only once [`GooseFileWriter::finish`] succeeds.
    pub fn create(path: impl AsRef<Path>) -> Result<Self, IoError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent).map_err(io_error)?;
        }
        let (mut file, staging) = TemporaryDb::create(path)?;
        file.seek(SeekFrom::Start(DATA_START)).map_err(io_error)?;
        Ok(Self {
            file,
            catalog: OwnedCatalog::default(),
            total_rows: 0,
            path: path.to_owned(),
            staging,
        })
    }

    /// Starts streaming a new table into this `.goose` container.
    pub fn begin_table(
        &mut self,
        name: &str,
        schema: &Schema,
        options: GooseWriteOptions,
        sort_keys: &[GooseSortKey],
    ) -> Result<GooseTableWriter<'_>, IoError> {
        if self.catalog.tables.contains_key(name) {
            exn::bail!(IoError::invalid_sql(format!(
                "Goose table '{name}' already exists in writer"
            )));
        }
        let stripe_options = options.prepare(schema)?;
        let mut table = OwnedTableEntry::new(name, schema, options);
        let mut resolved = Vec::with_capacity(sort_keys.len());
        for sk in sort_keys {
            let field = table
                .schema
                .fields
                .iter()
                .find(|f| f.name == sk.column)
                .ok_or_else(|| {
                    IoError::invalid_sql(format!(
                        "Goose sort key column '{}' not found in table '{name}'",
                        sk.column
                    ))
                })?;
            resolved.push(catalog::SortKey {
                field_id: field.id,
                descending: sk.descending,
                nulls_first: sk.nulls_first,
            });
        }
        table.sort_keys = resolved;
        Ok(GooseTableWriter {
            parent: self,
            table,
            stripes: StripeWriter::new(schema, stripe_options),
            rows: 0,
        })
    }

    /// Commits the catalog snapshot, syncs data and dual-slot root, and returns summary stats.
    pub fn finish(mut self) -> Result<GooseWriteSummary, IoError> {
        let payload = encode_snapshot_fb(&self.catalog)?;
        let root = write_footer(&mut self.file, 1, &payload)?;
        self.file.sync_data().map_err(io_error)?;
        write_slot(&mut self.file, root)?;
        self.file.sync_all().map_err(io_error)?;
        let Self {
            file,
            path,
            staging,
            ..
        } = self;
        drop(file);
        // Appends and compaction edit the current file in place under this lock; replacing the
        // file without it would orphan a concurrent commit in the unlinked inode.
        let _lock = lock_sink_target(&path)?;
        staging.publish(&path)?;
        crate::caching::invalidate_process_cache_version(&path.to_string_lossy());
        Ok(GooseWriteSummary {
            rows: self.total_rows,
            file_bytes: root.committed_len,
            catalog_uncompressed_bytes: root.uncompressed_len,
            catalog_compressed_bytes: root.compressed_len,
        })
    }
}

impl GooseTableWriter<'_> {
    /// Streams one `RowVector` batch into the table.
    pub fn write_batch(&mut self, batch: &RowVector) -> Result<(), IoError> {
        self.stripes
            .push_to_table(&mut self.parent.file, &mut self.table, batch)?;
        self.rows = self.rows.saturating_add(batch.active_rows() as u64);
        Ok(())
    }

    /// Flushes remaining buffered rows for this table and registers it in the container catalog.
    pub fn finish(mut self) -> Result<u64, IoError> {
        self.stripes
            .flush_to_table(&mut self.parent.file, &mut self.table)?;
        self.parent.total_rows = self.parent.total_rows.saturating_add(self.rows);
        self.parent
            .catalog
            .tables
            .insert(self.table.name.clone(), self.table);
        Ok(self.rows)
    }
}

pub(crate) struct GooseFragment<W> {
    out: W,
    table: OwnedTableEntry,
    stripes: StripeWriter,
    rows: u64,
}

impl<W: Seek + Write> GooseFragment<W> {
    pub(crate) fn new(
        mut out: W,
        schema: &Schema,
        options: &GooseWriteOptions,
    ) -> Result<Self, IoError> {
        let stripe_options = options.prepare(schema)?;
        out.seek(SeekFrom::Start(DATA_START)).map_err(io_error)?;
        Ok(Self {
            out,
            table: OwnedTableEntry::new(FRAGMENT_TABLE, schema, options.clone()),
            stripes: StripeWriter::new(schema, stripe_options),
            rows: 0,
        })
    }

    pub(crate) fn write_batch(&mut self, batch: &RowVector) -> Result<(), IoError> {
        self.stripes
            .push_to_table(&mut self.out, &mut self.table, batch)?;
        self.rows += batch.active_rows() as u64;
        Ok(())
    }

    /// Starts a fragment whose columns carry caller-assigned field IDs, such as the Apache
    /// Iceberg field IDs of a table's data files.
    pub(crate) fn new_with_field_ids(
        out: W,
        schema: &Schema,
        options: &GooseWriteOptions,
        field_ids: &[i32],
    ) -> Result<Self, IoError> {
        let mut fragment = Self::new(out, schema, options)?;
        fragment.table.schema = GooseSchema::from_ir_with_field_ids(schema, field_ids)?;
        fragment
            .table
            .metadata
            .insert(ASSIGNED_FIELD_IDS_KEY.to_owned(), "true".to_owned());
        Ok(fragment)
    }

    /// Bytes of the stripes flushed so far plus the estimated size of the rows buffered for the
    /// next stripe. Writers that roll files by size compare this with their target, so a large
    /// buffered stripe cannot carry a file far past it.
    pub(crate) fn estimated_bytes_written(&mut self) -> u64 {
        let pending = u64::try_from(self.stripes.pending_bytes()).unwrap_or(u64::MAX);
        self.out
            .stream_position()
            .unwrap_or(0)
            .saturating_add(pending)
    }

    /// Encodes the buffered rows as a stripe now, before they reach the stripe size target, so
    /// a writer under memory pressure can release them.
    pub(crate) fn flush_stripe(&mut self) -> Result<(), IoError> {
        self.stripes.flush_to_table(&mut self.out, &mut self.table)
    }

    pub(crate) fn finish(self) -> Result<(W, u64, u64), IoError> {
        let (out, rows, len, _) = self.finish_with_columns()?;
        Ok((out, rows, len))
    }

    /// Publishes the fragment and returns its file-level column statistics, taken from the
    /// catalog summary it wrote, so a caller needs no read of the finished file.
    pub(crate) fn finish_with_columns(mut self) -> Result<(W, u64, u64, ColumnSummaries), IoError> {
        self.stripes
            .flush_to_table(&mut self.out, &mut self.table)?;
        let columns = summarize_columns(&self.table.schema, &self.table.column_summaries);
        let mut catalog = OwnedCatalog::default();
        catalog.tables.insert(FRAGMENT_TABLE.into(), self.table);
        let payload = encode_snapshot_fb(&catalog)?;
        let root = write_footer(&mut self.out, 1, &payload)?;
        write_slot(&mut self.out, root)?;
        self.out.flush().map_err(io_error)?;
        Ok((self.out, self.rows, root.committed_len, columns))
    }
}

impl<W> GooseFragment<W> {
    /// Estimated size of the rows buffered for the next stripe.
    pub(crate) fn pending_bytes(&self) -> usize {
        self.stripes.pending_bytes()
    }

    /// Number of stripes flushed so far, each of which adds an entry to the fragment's catalog.
    pub(crate) fn stripe_count(&self) -> usize {
        self.table.stripes.len()
    }

    /// Destination of the encoded stripes.
    pub(crate) fn output(&self) -> &W {
        &self.out
    }
}

fn append_fragment(
    out: &mut (impl Seek + Write),
    target: &mut WriteTarget<'_>,
    schema: &Schema,
    reader: &LocationReader,
    key: &str,
    len: Option<u64>,
) -> Result<(), IoError> {
    let CatalogRead { catalog, .. } = reader.root(key, len)?;
    let tv = catalog
        .table(FRAGMENT_TABLE)
        .filter(|_| catalog.tables.len() == 1)
        .ok_or_else(|| IoError::data_corruption("Expected one table in Goose fragment"))?;
    if !tv.loc.ir_schema.same_layout(schema) {
        exn::bail!(IoError::type_mismatch(
            "Goose fragment schema does not match target"
        ));
    }
    for s_idx in 0..tv.num_stripes() {
        let mut stripe = tv.stripe(s_idx)?.to_owned_meta(schema)?;
        for col in &mut stripe.columns {
            let paged = &mut col.paged;
            let data_bytes = reader.read_range(key, paged.data_offset, paged.data_len as usize)?;
            paged.data_offset = out.stream_position().map_err(io_error)?;
            out.write_all(&data_bytes).map_err(io_error)?;
            let mut copy_span = |span: &mut BlockSpan| -> Result<(), IoError> {
                let bytes = reader.read_range(key, span.offset, span.compressed_len as usize)?;
                span.verify(&bytes)?;
                span.offset = out.stream_position().map_err(io_error)?;
                out.write_all(&bytes).map_err(io_error)?;
                Ok(())
            };
            if let Some(span) = &mut paged.dict {
                copy_span(span)?;
            }
            if let Some(span) = &mut paged.fsst {
                copy_span(span)?;
            }
            if let Some(span) = &mut paged.zstd_dict {
                copy_span(span)?;
            }
            copy_span(&mut paged.page_index)?;
            if let Some(span) = &mut col.page_dict_mask {
                copy_span(span)?;
            }
        }
        // Keep the stripe's Bloom filters together after its column chunks.
        for span in stripe.columns.iter_mut().filter_map(|c| c.bloom.as_mut()) {
            let bytes = reader.read_range(key, span.offset, span.compressed_len as usize)?;
            span.verify(&bytes)?;
            span.offset = out.stream_position().map_err(io_error)?;
            out.write_all(&bytes).map_err(io_error)?;
        }
        target.push_stripe_and_hlls(stripe, &[])?;
    }
    // Preserve the fragment's merged 1024-register HLLs across parallel COPY TO fragments!
    target.merge_fragment_summaries(&tv.loc.column_summaries);
    Ok(())
}

pub(crate) fn commit_goose_local(
    path: &Path,
    name: &str,
    schema: &Schema,
    mode: SinkWriteMode,
    options: &GooseWriteOptions,
    fragments: &[crate::sink::StagedDataFile],
) -> Result<(), IoError> {
    write_table_local_locked(path, name, schema, mode, Some(options), |out, target| {
        for fragment in fragments {
            let (reader, len) = LocationReader::open_local(&fragment.staged_path)?;
            append_fragment(out, target, schema, &reader, "", len)?;
        }
        Ok(())
    })
}

fn edit_remote_bytes(
    existing: Option<Bytes>,
    action: impl FnOnce(&mut Cursor<Vec<u8>>, Option<CatalogRead>) -> Result<(Vec<u8>, u64), IoError>,
) -> Result<Vec<u8>, IoError> {
    let (mut out, existing_read) = if let Some(data) = existing {
        let len = data.len() as u64;
        let read = read_committed_catalog(len, root_from_tail(&data, len), |offset, size| {
            let start = usize::try_from(offset)
                .map_err(|_| IoError::data_corruption("Goose catalog offset is too large"))?;
            let end = start
                .checked_add(size)
                .filter(|&end| end <= data.len())
                .ok_or_else(|| IoError::data_corruption("Goose catalog range is outside object"))?;
            Ok(data.slice(start..end))
        })?;
        check_ro_compat_writable(read.root)?;
        let mut out = Cursor::new(data[..read.root.committed_len as usize].to_vec());
        out.set_position(read.root.committed_len);
        (out, Some(read))
    } else {
        let mut out = Cursor::new(Vec::new());
        out.set_position(DATA_START);
        (out, None)
    };
    let (payload, generation) = action(&mut out, existing_read)?;
    let root = write_footer(&mut out, generation, &payload)?;
    write_slot(&mut out, root)?;
    Ok(out.into_inner())
}

pub(super) fn publish_remote_drop(
    store: &OpenDalObjectStore,
    key: &str,
    name: &str,
) -> Result<(), IoError> {
    let st = store.clone();
    let k = key.to_owned();
    let etag = run_io(async move { st.write_etag(&k).await })?;
    let old = etag
        .as_ref()
        .map(|tag| {
            let st = store.clone();
            let k = key.to_owned();
            let tag = tag.clone();
            run_io(async move { st.read_if_match(&k, &tag).await })
        })
        .transpose()?;
    let data = edit_remote_bytes(old, |_out, existing| {
        let Some(read) = existing else {
            exn::bail!(IoError::table_not_found(format!(
                "Goose table '{name}' does not exist"
            )));
        };
        if !read.catalog.tables.contains_key(name) {
            exn::bail!(IoError::table_not_found(format!(
                "Goose table '{name}' does not exist"
            )));
        }
        let generation = read
            .root
            .generation
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Goose generation overflow"))?;
        let payload =
            match encode_delta_fb((read.root, read.chain), DeltaMutation::DropTable(name))? {
                Some(delta) => delta,
                None => {
                    let mut owned = read.catalog.materialize_owned()?;
                    owned.tables.remove(name);
                    encode_snapshot_fb(&owned)?
                }
            };
        Ok((payload, generation))
    })?;
    let st = store.clone();
    let k = key.to_owned();
    match etag {
        Some(tag) => run_io(async move { st.write_if_match(&k, &tag, data).await }),
        None => run_io(async move { st.write_if_not_exists(&k, data).await }),
    }
}

pub(crate) fn commit_goose_remote(
    key: &str,
    name: &str,
    schema: &Schema,
    mode: SinkWriteMode,
    options: &GooseWriteOptions,
    credentials: StorageCredentials,
    fragments: &[crate::sink::StagedDataFile],
) -> Result<(), IoError> {
    let store = Arc::new(OpenDalObjectStore::from_uri(key, credentials)?);
    let reader = LocationReader::Remote(store.clone());
    let st = Arc::clone(&store);
    let k = key.to_owned();
    let etag = run_io(async move { st.write_etag(&k).await })?;
    let old = etag
        .as_ref()
        .map(|tag| {
            let st = Arc::clone(&store);
            let k = key.to_owned();
            let tag = tag.clone();
            run_io(async move { st.read_if_match(&k, &tag).await })
        })
        .transpose()?;
    let result = edit_remote_bytes(old, |out, existing| {
        if let Some(read) = existing {
            let generation = read
                .root
                .generation
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Goose generation overflow"))?;
            let existing_loc = read.catalog.tables.get(name);
            if mode == SinkWriteMode::Append {
                if let Some(loc) = existing_loc {
                    if !loc.ir_schema.same_layout(schema) {
                        exn::bail!(IoError::type_mismatch(format!(
                            "Schema of append does not match Goose table '{name}'"
                        )));
                    }
                    let mut collector = StripeDeltaCollector::new(loc.next_stripe_id, schema.len());
                    let mut target = WriteTarget::Delta {
                        options: loc.options.clone(),
                        collector: &mut collector,
                    };
                    for fragment in fragments {
                        let uri = fragment.remote_uri.as_deref().ok_or_else(|| {
                            IoError::data_corruption("Missing remote Goose fragment location")
                        })?;
                        append_fragment(out, &mut target, schema, &reader, uri, None)?;
                    }
                    let payload = match encode_delta_fb(
                        (read.root, read.chain),
                        DeltaMutation::AppendStripes {
                            table_name: name,
                            stripes: &collector.stripes,
                            delta_summaries: &collector.summaries,
                            added_rows: collector.added_rows,
                            added_storage_bytes: collector.added_storage_bytes,
                        },
                    )? {
                        Some(delta) => delta,
                        None => {
                            let mut owned = read.catalog.materialize_owned()?;
                            let tbl = owned.tables.get_mut(name).unwrap();
                            tbl.next_stripe_id = collector.next_stripe_id;
                            tbl.total_rows = tbl.total_rows.saturating_add(collector.added_rows);
                            tbl.total_storage_bytes = tbl
                                .total_storage_bytes
                                .saturating_add(collector.added_storage_bytes);
                            tbl.stripes.extend(collector.stripes);
                            for (dst, src) in
                                tbl.column_summaries.iter_mut().zip(&collector.summaries)
                            {
                                dst.merge_from(src);
                            }
                            encode_snapshot_fb(&owned)?
                        }
                    };
                    return Ok((payload, generation));
                }
            }
            if mode == SinkWriteMode::ErrorIfExists && existing_loc.is_some() {
                exn::bail!(IoError::cas_conflict(format!(
                    "Goose table '{name}' already exists"
                )));
            }
            let table_opts = match (mode, existing_loc) {
                (SinkWriteMode::Overwrite, Some(_)) => options.clone(),
                _ => options.clone(),
            };
            let mut new_table = OwnedTableEntry::new(name, schema, table_opts);
            let mut target = WriteTarget::Owned(&mut new_table);
            for fragment in fragments {
                let uri = fragment.remote_uri.as_deref().ok_or_else(|| {
                    IoError::data_corruption("Missing remote Goose fragment location")
                })?;
                append_fragment(out, &mut target, schema, &reader, uri, None)?;
            }
            let payload = match encode_delta_fb(
                (read.root, read.chain),
                DeltaMutation::PutTable(&new_table),
            )? {
                Some(delta) => delta,
                None => {
                    let mut owned = read.catalog.materialize_owned()?;
                    owned.tables.insert(name.to_owned(), new_table);
                    encode_snapshot_fb(&owned)?
                }
            };
            Ok((payload, generation))
        } else {
            let mut catalog = OwnedCatalog::default();
            {
                let table = catalog.table_mut(name, schema, mode, Some(options))?;
                let mut target = WriteTarget::Owned(table);
                for fragment in fragments {
                    let uri = fragment.remote_uri.as_deref().ok_or_else(|| {
                        IoError::data_corruption("Missing remote Goose fragment location")
                    })?;
                    append_fragment(out, &mut target, schema, &reader, uri, None)?;
                }
            }
            Ok((encode_snapshot_fb(&catalog)?, 1))
        }
    })
    .and_then(|data| {
        let st = Arc::clone(&store);
        let k = key.to_owned();
        match etag {
            Some(tag) => run_io(async move { st.write_if_match(&k, &tag, data).await }),
            None => run_io(async move { st.write_if_not_exists(&k, data).await }),
        }
    });
    for uri in fragments
        .iter()
        .filter_map(|part| part.remote_uri.as_deref())
    {
        let st = Arc::clone(&store);
        let uri = uri.to_owned();
        let _ = crate::object_store::run_cleanup_io(async move { st.delete_object(&uri).await });
    }
    result
}
