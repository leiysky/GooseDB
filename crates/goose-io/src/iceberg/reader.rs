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

mod deletes;
mod evolution;
mod goose_file;
#[cfg(test)]
mod goose_tests;
mod local_prefetch;
mod morsel;
mod partition;
mod statistics;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use deletes::bind_equality_deletes;
use deletes::LazyDeleteCache;
use deletes::ResolvedDeletes;
use evolution::adapted_rg_stats;
use evolution::build_file_column_mapping;
use goose_file::GooseDataFile;
use goose_file::GooseFileCache;
use goose_file::GooseScanPlanner;
use goose_file::GooseScanRequest;
use goose_file::IcebergGooseMorsel;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use morsel::stream_adapted_iceberg_morsel;
pub use morsel::IcebergAdaptedMorsel;
use parking_lot::RwLock;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::FileReader;
use parquet::file::reader::Length;
use parquet::file::reader::RowGroupReader;
use parquet::file::reader::SerializedFileReader;
use partition::PartitionPruner;
use partition::Transform;

use crate::error::IoError;
use crate::iceberg::manifest::decode_iceberg_bound;
use crate::iceberg::manifest::fetch_snapshot_manifest_bytes_async;
use crate::iceberg::manifest::parse_snapshot_manifest_bytes;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::manifest::read_snapshot_manifest_at;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::LAST_UPDATED_SEQUENCE;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::local_iceberg_path;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::metadata::resolve_iceberg_path_with_location;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;
use crate::local_scan::LocalUringDriver;
use crate::object_store::decode_parquet_footer_metadata;
use crate::object_store::fetch_parquet_footer_bytes;
use crate::object_store::load_parquet_metadata_and_tail_with_len;
use crate::object_store::meta_pipeline::metadata_decode_threads;
use crate::object_store::meta_pipeline::run_staged_interleaved_pipeline;
use crate::object_store::ObjectStore;
use crate::object_store::ObjectStoreChunkReader;
use crate::object_store::RawParquetFooter;
use crate::object_store::PARQUET_FOOTER_PREFETCH_BYTES;
use crate::parquet_reader::extract_rg_stats_with_metadata;
use crate::parquet_reader::page_index::IndexFile;
use crate::parquet_reader::page_index::PageIndexCache;
use crate::parquet_reader::page_index::PageScanPlan;
use crate::parquet_reader::parquet_supports_exact_filter;
use crate::parquet_reader::parquet_supports_exact_runtime_filter;
use crate::parquet_reader::rg_compressed_bytes;
use crate::pread::PreadFile;
use crate::prefetch::MorselPrefetchHub;
use crate::prefetch::ObjectStoreScanMode;
use crate::prefetch::ObjectStoreScanOptions;
use crate::prefetch::RgPrefetchPlan;
use crate::runtime_filter::RuntimeFilter;
use crate::runtime_filter::RuntimeFilterKind;
use crate::stats::can_prune_with_filters;
use crate::stats::ColumnStats;
use crate::table_source::IoMorsel;
use crate::table_source::ObjectStoreMorselContext;
use crate::table_source::ParquetMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

/// Largest page-index region of one Parquet file that planning reads in one request.
const MAX_PAGE_INDEX_PREFETCH_BYTES: u64 = 4 << 20;

/// Parquet files whose page-index regions planning requests at once.
const PAGE_INDEX_PREFETCH_WIDTH: usize = 128;

struct SurvivingDataEntry<'a> {
    file_key: String,
    tracked: &'a TrackedFile,
    lineage: (Option<i64>, i64),
}

struct PrunedManifestScan<'a> {
    surviving: Vec<SurvivingDataEntry<'a>>,
    legacy_pos_deletes: Vec<TrackedFile>,
    legacy_eq_deletes: Vec<TrackedFile>,
}

struct IcebergOpenContext {
    name: String,
    table_dir: PathBuf,
    metadata: IcebergTableMetadata,
    snapshot_id: Option<i64>,
    allowed_keys: Option<HashSet<String>>,
    for_compaction: bool,
    store: Option<Arc<dyn ObjectStore>>,
    storage_credentials: crate::credentials::StorageCredentials,
}

#[derive(Clone)]
pub(crate) enum IcebergParquetReader {
    Local(Arc<SerializedFileReader<PreadFile>>),
    Store(Arc<SerializedFileReader<ObjectStoreChunkReader>>),
}

impl IcebergParquetReader {
    pub(super) fn get_row_group(
        &self,
        rg_idx: usize,
    ) -> exn::Result<Box<dyn RowGroupReader + '_>, IoError> {
        match self {
            Self::Local(r) => r.get_row_group(rg_idx),
            Self::Store(r) => r.get_row_group(rg_idx),
        }
        .map_err(|error| crate::object_store::parquet_error_to_io(error).into())
    }
}

struct ParsedManifest {
    data: Vec<(TrackedFile, (Option<i64>, i64))>,
    pos_deletes: Vec<TrackedFile>,
    eq_deletes: Vec<TrackedFile>,
}

struct CachedIcebergFooter {
    indexes: PageIndexCache,
    file_len: u64,
    metadata: Arc<ParquetMetaData>,
    tail_bytes: Option<bytes::Bytes>,
    local: Option<(PreadFile, Arc<SerializedFileReader<PreadFile>>)>,
}

pub struct IcebergTableSource {
    metadata_location: Option<String>,
    statistics: Option<statistics::SnapshotStatistics>,
    properties: HashMap<String, String>,
    storage_credentials: crate::credentials::StorageCredentials,
    store: Option<Arc<dyn ObjectStore>>,
    object_store_opts: ObjectStoreScanOptions,
    name: String,
    table_dir: PathBuf,
    table_location: String,
    format_version: i32,
    current_snapshot_id: Option<i64>,
    snapshots: Vec<IcebergSnapshot>,
    active_snapshot_summary: HashMap<String, String>,
    next_row_id: Option<i64>,
    schema: Schema,
    ice_fields: Vec<IcebergField>,
    all_schemas: Vec<IcebergSchema>,
    id_to_col_idx: HashMap<i32, usize>,
    name_mapping: Arc<HashMap<String, i32>>,
    default_spec_id: i32,
    partition_specs: HashMap<i32, PartitionSpec>,
    manifest_list: Vec<ManifestListEntry>,
    data_manifest_indices: Vec<usize>,
    delete_manifest_indices: Vec<usize>,
    allowed_keys: Option<HashSet<String>>,
    manifest_cache: RwLock<HashMap<usize, Arc<ParsedManifest>>>,
    delete_cache: RwLock<LazyDeleteCache>,
    footer_cache: RwLock<HashMap<String, Arc<CachedIcebergFooter>>>,
    goose_cache: RwLock<GooseFileCache>,
    resolved_dirs: ResolvedDirs,
    all_data_files: RwLock<Option<Vec<DataFileEntry>>>,
    manifests_loaded: AtomicUsize,
    delete_files_loaded: AtomicUsize,
    footer_reads: AtomicUsize,
    pre_pruned_files: usize,
}

impl IcebergTableSource {
    pub fn write_options(&self) -> exn::Result<goose_ir::SinkOptions, IoError> {
        super::metadata::read_write_options(&self.properties)
    }

    /// File format of new data files, from the table's `write.format.default`.
    pub fn write_data_format(&self) -> exn::Result<IcebergDataFormat, IoError> {
        IcebergDataFormat::from_properties(&self.properties)
    }

    pub fn with_storage_credentials(
        mut self,
        grants: crate::credentials::StorageCredentials,
    ) -> Self {
        self.storage_credentials = grants;
        self
    }

    pub fn storage_credentials(&self) -> Option<&crate::credentials::StorageCredentials> {
        (!self.storage_credentials.is_empty()).then_some(&self.storage_credentials)
    }

    pub(crate) fn from_stage_scan(
        name: &str,
        schema: Schema,
        scan: crate::stage_scan::IcebergStageScan,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let check_file = |raw: &str| {
            let location = resolve_iceberg_location(
                Path::new(&scan.table_dir),
                Some(&scan.table_location),
                raw,
            );
            credentials.location_policy().check_read_path(&location)
        };
        credentials
            .location_policy()
            .check_read_path(&scan.table_location)?;
        let mut id_to_col_idx = HashMap::with_capacity(scan.ice_fields.len());
        for (idx, f) in scan.ice_fields.iter().enumerate() {
            id_to_col_idx.insert(f.id, idx);
        }
        let name_mapping: HashMap<String, i32> = scan.name_mapping.into_iter().collect();
        let partition_specs: HashMap<i32, PartitionSpec> =
            scan.partition_specs.into_iter().collect();

        let mut data = Vec::with_capacity(scan.surviving_data.len());
        let mut total_records = Some(0i64);
        let mut total_bytes = 0i64;
        let mut first_remote: Option<String> =
            crate::is_remote_uri(&scan.table_location).then(|| scan.table_location.clone());
        for entry in scan.surviving_data {
            let tracked = entry.tracked.into_tracked()?;
            check_file(&tracked.file.file_path)?;
            if first_remote.is_none() && crate::is_remote_uri(&tracked.file.file_path) {
                first_remote = Some(tracked.file.file_path.clone());
            }
            total_records = total_records.and_then(|sum| {
                let count = tracked.file.record_count;
                if count < 0 {
                    None
                } else {
                    sum.checked_add(count)
                }
            });
            total_bytes = total_bytes.saturating_add(tracked.file.file_size_in_bytes.max(0));
            data.push((tracked, (entry.first_row_id, entry.sequence_number)));
        }
        let mut pos_deletes = Vec::with_capacity(scan.applicable_pos_deletes.len());
        for d in scan.applicable_pos_deletes {
            let tracked = d.into_tracked()?;
            check_file(&tracked.file.file_path)?;
            if first_remote.is_none() && crate::is_remote_uri(&tracked.file.file_path) {
                first_remote = Some(tracked.file.file_path.clone());
            }
            pos_deletes.push(tracked);
        }
        let mut eq_deletes = Vec::with_capacity(scan.applicable_eq_deletes.len());
        for d in scan.applicable_eq_deletes {
            let tracked = d.into_tracked()?;
            check_file(&tracked.file.file_path)?;
            if first_remote.is_none() && crate::is_remote_uri(&tracked.file.file_path) {
                first_remote = Some(tracked.file.file_path.clone());
            }
            eq_deletes.push(tracked);
        }

        let store: Option<Arc<dyn ObjectStore>> = if data.is_empty() {
            None
        } else if let Some(remote) = first_remote {
            Some(crate::open_store_for_location(
                &remote,
                credentials.clone(),
            )?)
        } else {
            // Local Iceberg data files read directly via OS page cache / pread;
            // never duplicate local filesystem files into the remote object disk cache.
            None
        };

        let mut active_snapshot_summary = HashMap::new();
        if let Some(rows) = total_records {
            active_snapshot_summary.insert("total-records".to_string(), rows.to_string());
        }
        active_snapshot_summary.insert("total-files-size".to_string(), total_bytes.to_string());
        let has_deletes = !pos_deletes.is_empty() || !eq_deletes.is_empty();
        active_snapshot_summary.insert(
            "total-delete-files".to_string(),
            (pos_deletes.len() + eq_deletes.len()).to_string(),
        );

        let mut manifest_list = Vec::new();
        let mut data_manifest_indices = Vec::new();
        let mut delete_manifest_indices = Vec::new();
        let mut manifest_cache: HashMap<usize, Arc<ParsedManifest>> = HashMap::new();
        if !data.is_empty() {
            let idx = manifest_list.len();
            manifest_list.push(ManifestListEntry {
                manifest_path: "<stage-data>".to_string(),
                manifest_length: 0,
                partition_spec_id: scan.default_spec_id,
                content: 0,
                sequence_number: 0,
                min_sequence_number: 0,
                added_snapshot_id: scan.current_snapshot_id.unwrap_or(0),
                added_files_count: data.len() as i32,
                existing_files_count: 0,
                deleted_files_count: 0,
                added_rows_count: total_records,
                existing_rows_count: Some(0),
                deleted_rows_count: 0,
                partitions: None,
                first_row_id: None,
            });
            data_manifest_indices.push(idx);
            manifest_cache.insert(
                idx,
                Arc::new(ParsedManifest {
                    data,
                    pos_deletes: Vec::new(),
                    eq_deletes: Vec::new(),
                }),
            );
            if has_deletes {
                let del_idx = manifest_list.len();
                manifest_list.push(ManifestListEntry {
                    manifest_path: "<stage-deletes>".to_string(),
                    manifest_length: 0,
                    partition_spec_id: scan.default_spec_id,
                    content: 1,
                    sequence_number: 0,
                    min_sequence_number: 0,
                    added_snapshot_id: scan.current_snapshot_id.unwrap_or(0),
                    added_files_count: (pos_deletes.len() + eq_deletes.len()) as i32,
                    existing_files_count: 0,
                    deleted_files_count: 0,
                    added_rows_count: Some(0),
                    existing_rows_count: Some(0),
                    deleted_rows_count: 0,
                    partitions: None,
                    first_row_id: None,
                });
                delete_manifest_indices.push(del_idx);
                manifest_cache.insert(
                    del_idx,
                    Arc::new(ParsedManifest {
                        data: Vec::new(),
                        pos_deletes,
                        eq_deletes,
                    }),
                );
            }
        }

        Ok(Self {
            metadata_location: None,
            statistics: None,
            properties: HashMap::new(),
            storage_credentials: credentials,
            store,
            object_store_opts: ObjectStoreScanOptions::default(),
            name: name.to_owned(),
            table_dir: PathBuf::from(scan.table_dir),
            table_location: scan.table_location,
            format_version: scan.format_version,
            current_snapshot_id: scan.current_snapshot_id,
            snapshots: Vec::new(),
            active_snapshot_summary,
            next_row_id: scan.next_row_id,
            schema,
            ice_fields: scan.ice_fields,
            all_schemas: scan.all_schemas,
            id_to_col_idx,
            name_mapping: Arc::new(name_mapping),
            default_spec_id: scan.default_spec_id,
            partition_specs,
            manifest_list,
            data_manifest_indices,
            delete_manifest_indices,
            allowed_keys: None,
            manifest_cache: RwLock::new(manifest_cache),
            delete_cache: RwLock::new(LazyDeleteCache::default()),
            footer_cache: RwLock::new(HashMap::new()),
            goose_cache: RwLock::new(GooseFileCache::default()),
            resolved_dirs: ResolvedDirs::default(),
            all_data_files: RwLock::new(None),
            manifests_loaded: AtomicUsize::new(0),
            delete_files_loaded: AtomicUsize::new(0),
            footer_reads: AtomicUsize::new(0),
            pre_pruned_files: scan.pre_pruned_files,
        })
    }

    fn open_local_metadata(
        name: String,
        table_dir: PathBuf,
        metadata: IcebergTableMetadata,
        snapshot_id: Option<i64>,
    ) -> exn::Result<Self, IoError> {
        Self::from_metadata_filtered(IcebergOpenContext {
            name,
            table_dir,
            metadata,
            snapshot_id,
            allowed_keys: None,
            for_compaction: false,
            store: None,
            storage_credentials: Default::default(),
        })
    }

    /// Opens an Apache Iceberg table from either a local table directory (containing `metadata/`)
    /// or a direct local path to a `*.metadata.json` file.
    pub fn open(
        name: impl Into<String>,
        table_dir: impl AsRef<Path>,
        snapshot_id: Option<i64>,
    ) -> exn::Result<Self, IoError> {
        let p = table_dir.as_ref();
        let p = goose_ir::GlobalContext::current()
            .absolute_path(p)
            .map_err(|e| crate::local_access_error(p, e))?;
        if p.is_file()
            && p.extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("json"))
        {
            return Self::open_metadata_file(name, p, snapshot_id);
        }
        let table_dir = p;
        let (_, meta_path) =
            super::metadata::find_latest_metadata_file_with_version(&table_dir.join("metadata"))?;
        let metadata = IcebergTableMetadata::load_from_file(&meta_path)?;
        let mut table = Self::open_local_metadata(name.into(), table_dir, metadata, snapshot_id)?;
        table.metadata_location = Some(meta_path.to_string_lossy().into_owned());
        Ok(table)
    }

    pub fn open_metadata_file(
        name: impl Into<String>,
        meta_path: impl AsRef<Path>,
        snapshot_id: Option<i64>,
    ) -> exn::Result<Self, IoError> {
        let meta_path = meta_path.as_ref();
        let meta_path = goose_ir::GlobalContext::current()
            .absolute_path(meta_path)
            .map_err(|e| crate::local_access_error(meta_path, e))?;
        let metadata = IcebergTableMetadata::load_from_file(&meta_path)?;
        let table_dir = derive_local_table_dir(&meta_path, &metadata.location);
        let mut table = Self::open_local_metadata(name.into(), table_dir, metadata, snapshot_id)?;
        table.metadata_location = Some(meta_path.to_string_lossy().into_owned());
        Ok(table)
    }

    /// Opens an Apache Iceberg table from either a remote object-storage URI (`s3://`, `gs://`,
    /// `az://`, `http(s)://`) — pointing to either a table directory or a specific
    /// `*.metadata.json` object — or a local path / `file://` URI, wiring remote tables through
    /// `OpenDalObjectStore` composed under the process-wide `cache2` `CachingObjectStore` when
    /// active.
    pub fn open_location(
        name: impl Into<String>,
        location: &str,
        snapshot_id: Option<i64>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let policy = credentials.location_policy();
        if crate::is_remote_uri(location) || crate::is_stdin_location(location) {
            policy.check_read_path(location)?;
        }
        if crate::is_remote_uri(location) {
            let opendal = Arc::new(crate::OpenDalObjectStore::from_uri(
                location,
                credentials.clone(),
            )?);
            // Share the meter before discovery, which reads metadata using this raw store.
            let store = crate::caching::wrap_with_process_cache(opendal.clone());
            if location.trim_end_matches('/').ends_with(".json") {
                return Self::open_with_store(name, location, snapshot_id, store, credentials);
            }
            let Some((_, meta_uri, metadata)) =
                crate::iceberg::metadata::find_latest_metadata_location_in_store(
                    &opendal, location,
                )?
            else {
                return Err(exn::Exn::new(IoError::table_not_found(format!(
                    "No Iceberg *.metadata.json found under '{}'",
                    crate::redact_uri(location)
                ))));
            };
            return Self::open_loaded_metadata(
                name,
                &meta_uri,
                snapshot_id,
                store,
                credentials,
                metadata,
            );
        }
        let local_path = crate::absolute_local_path(location)?;
        policy.local.check_path(&local_path)?;
        if policy.local == crate::LocalPathPolicy::Unrestricted {
            return Ok(
                Self::open(name, &local_path, snapshot_id)?.with_storage_credentials(credentials)
            );
        }
        let metadata_path = if local_path.is_file() {
            local_path
        } else {
            crate::iceberg::metadata::discover_local_metadata_checked(
                &local_path.join("metadata"),
                &policy.local,
            )?
            .map(|(_, path)| path)
            .ok_or_else(|| {
                IoError::table_not_found("No Iceberg metadata at the requested location")
            })?
        };
        let store = crate::OpenDalObjectStore::with_credentials(credentials.clone());
        Self::open_with_store(
            name,
            &metadata_path.to_string_lossy(),
            snapshot_id,
            Arc::new(store),
            credentials,
        )
    }

    pub(crate) fn open_location_for_compaction(
        name: String,
        location: &str,
        snapshot_id: i64,
        allowed_keys: &HashSet<String>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        if !crate::is_remote_uri(location) {
            let local_path = crate::absolute_local_path(location)?;
            let allowed_paths: HashSet<PathBuf> = allowed_keys.iter().map(PathBuf::from).collect();
            return Self::open_for_compaction(name, &local_path, snapshot_id, &allowed_paths);
        }
        let opendal = Arc::new(crate::OpenDalObjectStore::from_uri(
            location,
            credentials.clone(),
        )?);
        let store = crate::caching::wrap_with_process_cache(opendal.clone());
        let Some((_, _, metadata)) =
            crate::iceberg::metadata::find_latest_metadata_location_in_store(&opendal, location)?
        else {
            return Err(exn::Exn::new(IoError::table_not_found(format!(
                "No Iceberg *.metadata.json found under '{}'",
                crate::redact_uri(location)
            ))));
        };
        Self::from_metadata_filtered(IcebergOpenContext {
            name,
            table_dir: PathBuf::new(),
            metadata,
            snapshot_id: Some(snapshot_id),
            allowed_keys: Some(allowed_keys.clone()),
            for_compaction: true,
            store: Some(store),
            storage_credentials: credentials,
        })
    }

    /// Opens an Apache Iceberg table backed by an explicit [`ObjectStore`] (e.g.
    /// `OpenDalObjectStore`, `CachingObjectStore`, or a test store).
    pub fn open_with_store(
        name: impl Into<String>,
        metadata_location: &str,
        snapshot_id: Option<i64>,
        store: Arc<dyn ObjectStore>,
        credentials: crate::credentials::StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let metadata = IcebergTableMetadata::load_from_store(&store, metadata_location)?;
        Self::open_loaded_metadata(
            name,
            metadata_location,
            snapshot_id,
            store,
            credentials,
            metadata,
        )
    }

    pub(crate) fn open_loaded_metadata(
        name: impl Into<String>,
        metadata_location: &str,
        snapshot_id: Option<i64>,
        store: Arc<dyn ObjectStore>,
        credentials: crate::credentials::StorageCredentials,
        metadata: IcebergTableMetadata,
    ) -> exn::Result<Self, IoError> {
        let table_dir = if crate::is_remote_uri(metadata_location) {
            PathBuf::new()
        } else {
            derive_local_table_dir(&local_iceberg_path(metadata_location), &metadata.location)
        };
        let mut table = Self::from_metadata_filtered(IcebergOpenContext {
            name: name.into(),
            table_dir,
            metadata,
            snapshot_id,
            allowed_keys: None,
            for_compaction: false,
            store: Some(store),
            storage_credentials: credentials,
        })?;
        table.metadata_location = Some(metadata_location.to_owned());
        Ok(table)
    }

    pub(crate) fn open_for_compaction(
        name: String,
        table_dir: &Path,
        snapshot_id: i64,
        allowed_keys: &HashSet<PathBuf>,
    ) -> exn::Result<Self, IoError> {
        let metadata = IcebergTableMetadata::load_from_table_dir(table_dir)?;
        let allowed: HashSet<String> = allowed_keys
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        Self::from_metadata_filtered(IcebergOpenContext {
            name,
            table_dir: table_dir.to_owned(),
            metadata,
            snapshot_id: Some(snapshot_id),
            allowed_keys: Some(allowed),
            for_compaction: true,
            store: None,
            storage_credentials: Default::default(),
        })
    }

    fn from_metadata_filtered(ctx: IcebergOpenContext) -> exn::Result<Self, IoError> {
        let IcebergOpenContext {
            name,
            table_dir,
            metadata,
            snapshot_id,
            allowed_keys,
            for_compaction,
            store,
            storage_credentials,
        } = ctx;
        let table_dir = if table_dir.as_os_str().is_empty() {
            table_dir
        } else {
            goose_ir::GlobalContext::current()
                .absolute_path(&table_dir)
                .map_err(|e| crate::local_access_error(&table_dir, e))?
        };
        let snapshot = metadata.resolve_snapshot(snapshot_id)?;
        let historical_schema_id = snapshot_id
            .filter(|_| !for_compaction)
            .and_then(|_| snapshot.and_then(|s| s.schema_id));
        let ice_schema = if let Some(id) = historical_schema_id {
            metadata
                .schemas
                .iter()
                .find(|schema| schema.schema_id == id)
                .ok_or_else(|| {
                    IoError::data_corruption(format!(
                        "Iceberg snapshot references unknown schema {id}"
                    ))
                })?
        } else {
            metadata.current_schema()?
        };
        let (mut schema, id_to_col_idx) = iceberg_schema_to_ir(ice_schema)?;
        let mut ice_fields = ice_schema.fields.clone();
        if for_compaction && metadata.format_version >= 3 {
            for (id, name) in [
                (ROW_ID, "_row_id"),
                (LAST_UPDATED_SEQUENCE, "_last_updated_sequence_number"),
            ] {
                if schema.index_of(name).is_some() || id_to_col_idx.contains_key(&id) {
                    return Err(exn::Exn::new(IoError::cas_conflict(format!(
                        "Reserved Iceberg lineage field conflicts with user schema: {name}"
                    ))));
                }
                schema
                    .fields
                    .push(goose_ir::Field::new(name, DataType::Int64, true));
                ice_fields.push(IcebergField {
                    id,
                    name: name.into(),
                    required: false,
                    field_type: serde_json::json!("long"),
                    initial_default: None,
                    write_default: None,
                });
            }
        }
        let name_mapping = metadata.name_mapping()?;
        let table_location = metadata.location.clone();
        let default_spec_id = metadata.default_spec_id;
        let partition_specs: HashMap<i32, PartitionSpec> = metadata
            .partition_specs
            .iter()
            .cloned()
            .map(|spec| (spec.spec_id, spec))
            .collect();

        let active_snapshot_summary = snapshot.map(|s| s.summary.clone()).unwrap_or_default();

        // Read ONLY the manifest list during open() — individual manifest Avro files and
        // delete files are loaded lazily after partition pruning in plan_morsels().
        let manifest_list = if let Some(snapshot) = snapshot {
            let ml_key = resolve_iceberg_location(
                &table_dir,
                Some(&table_location),
                &snapshot.manifest_list,
            );
            read_manifest_list_at(store.as_ref(), &ml_key)?
        } else {
            Vec::new()
        };

        let mut data_manifest_indices = Vec::new();
        let mut delete_manifest_indices = Vec::new();
        for (idx, m) in manifest_list.iter().enumerate() {
            if m.content == 1 {
                delete_manifest_indices.push(idx);
            } else {
                data_manifest_indices.push(idx);
            }
        }

        let statistics = snapshot
            .filter(|_| allowed_keys.is_none() && !for_compaction)
            .map(|snapshot| statistics::SnapshotStatistics::new(snapshot.snapshot_id, &metadata));
        Ok(Self {
            metadata_location: None,
            statistics,
            properties: metadata.properties,
            storage_credentials,
            store,
            object_store_opts: ObjectStoreScanOptions::default(),
            name,
            table_dir,
            table_location,
            format_version: metadata.format_version,
            current_snapshot_id: metadata.current_snapshot_id,
            snapshots: metadata.snapshots,
            active_snapshot_summary,
            next_row_id: metadata.next_row_id,
            schema,
            ice_fields,
            all_schemas: metadata.schemas,
            id_to_col_idx,
            name_mapping: Arc::new(name_mapping),
            default_spec_id,
            partition_specs,
            manifest_list,
            data_manifest_indices,
            delete_manifest_indices,
            allowed_keys,
            manifest_cache: RwLock::new(HashMap::new()),
            delete_cache: RwLock::new(LazyDeleteCache::default()),
            footer_cache: RwLock::new(HashMap::new()),
            goose_cache: RwLock::new(GooseFileCache::default()),
            resolved_dirs: ResolvedDirs::default(),
            all_data_files: RwLock::new(None),
            manifests_loaded: AtomicUsize::new(0),
            delete_files_loaded: AtomicUsize::new(0),
            footer_reads: AtomicUsize::new(0),
            pre_pruned_files: 0,
        })
    }

    /// Reopen a snapshot through the same metadata and storage grant that resolved this table.
    pub fn at_snapshot(&self, name: &str, id: i64) -> exn::Result<Self, IoError> {
        let location = self
            .metadata_location
            .as_deref()
            .ok_or_else(|| IoError::invalid_sql("Snapshot metadata unavailable on this source"))?;
        if let Some(store) = &self.store {
            Self::open_with_store(
                name,
                location,
                Some(id),
                store.clone(),
                self.storage_credentials.clone(),
            )
        } else {
            Self::open_location(name, location, Some(id), self.storage_credentials.clone())
        }
    }

    pub fn table_dir(&self) -> &Path {
        &self.table_dir
    }

    pub fn table_location(&self) -> &str {
        &self.table_location
    }

    pub fn object_store(&self) -> Option<&Arc<dyn ObjectStore>> {
        self.store.as_ref()
    }

    pub fn format_version(&self) -> i32 {
        self.format_version
    }

    pub fn current_snapshot_id(&self) -> Option<i64> {
        self.current_snapshot_id
    }

    pub fn snapshots(&self) -> &[IcebergSnapshot] {
        &self.snapshots
    }

    pub fn next_row_id(&self) -> Option<i64> {
        self.next_row_id
    }

    #[cfg(test)]
    pub(super) fn loaded_manifest_count(&self) -> usize {
        self.manifests_loaded.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn loaded_delete_file_count(&self) -> usize {
        self.delete_files_loaded.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn cached_footer_count(&self) -> usize {
        self.footer_cache.read().len()
    }

    #[cfg(test)]
    pub(super) fn parquet_footer_reads(&self) -> usize {
        self.footer_reads.load(Ordering::Relaxed)
    }

    /// Returns all live data files in this snapshot, lazily loading all data manifests and
    /// caching the result only when every manifest succeeds (avoiding permanent error poisoning on
    /// transient object-storage failures).
    pub fn try_data_files(&self) -> exn::Result<Vec<DataFileEntry>, IoError> {
        {
            let guard = self.all_data_files.read();
            if let Some(files) = guard.as_ref() {
                return Ok(files.clone());
            }
        }
        self.prefetch_staged_manifests_and_footers(&[], false, false, false, None)?;
        let mut out = Vec::new();
        for &idx in &self.data_manifest_indices {
            let parsed = self.load_manifest_cached(idx)?;
            for (tf, _) in &parsed.data {
                out.push(tf.file.clone());
            }
        }
        let mut guard = self.all_data_files.write();
        let cached = guard.get_or_insert_with(|| out.clone());
        Ok(cached.clone())
    }

    /// Best-effort convenience wrapper over [`Self::try_data_files`]. Does not poison the cache on
    /// transient errors.
    pub fn data_files(&self) -> Vec<DataFileEntry> {
        self.try_data_files().unwrap_or_default()
    }

    pub fn delete_file_count(&self) -> usize {
        self.try_delete_file_count().unwrap_or_default()
    }

    pub fn try_delete_file_count(&self) -> exn::Result<usize, IoError> {
        if let Some(total) = self
            .active_snapshot_summary
            .get("total-delete-files")
            .and_then(|s| s.parse::<usize>().ok())
        {
            return Ok(total);
        }
        if !self.delete_manifest_indices.is_empty() {
            return Ok(self
                .delete_manifest_indices
                .iter()
                .map(|&idx| {
                    let m = &self.manifest_list[idx];
                    m.added_files_count.max(0) as usize + m.existing_files_count.max(0) as usize
                })
                .sum());
        }
        let mut count = 0usize;
        for &idx in &self.data_manifest_indices {
            let parsed = self.load_manifest_cached(idx)?;
            count += parsed.pos_deletes.len() + parsed.eq_deletes.len();
        }
        Ok(count)
    }

    /// Returns the Iceberg field IDs corresponding to each column in `self.schema()`.
    pub fn field_ids(&self) -> Vec<i32> {
        self.ice_fields
            .iter()
            .take(self.schema.len())
            .map(|f| f.id)
            .collect()
    }

    /// Returns identity partition column names of the active partition spec (useful when
    /// registering an external Iceberg table for subsequent `INSERT INTO`).
    pub fn partition_columns(&self) -> Vec<String> {
        let Some(spec) = self.partition_specs.get(&self.default_spec_id) else {
            return Vec::new();
        };
        if spec
            .fields
            .iter()
            .all(|f| f.transform.eq_ignore_ascii_case("identity"))
        {
            spec.fields.iter().map(|f| f.name.clone()).collect()
        } else {
            Vec::new()
        }
    }

    /// Loads (or returns cached) Parquet metadata for `file_key` — avoiding repeat footer I/O
    /// and Thrift parsing across queries.
    pub fn load_cached_parquet_metadata(
        &self,
        raw_file_path: &str,
    ) -> exn::Result<(u64, Arc<ParquetMetaData>), IoError> {
        let resolved =
            resolve_iceberg_location(&self.table_dir, Some(&self.table_location), raw_file_path);
        let footer = self.load_footer_cached(&resolved, None)?;
        Ok((footer.file_len, Arc::clone(&footer.metadata)))
    }

    /// Returns the split count (Parquet row groups or `.goose` stripes) of a manifest data file.
    pub fn data_file_row_group_count(&self, df: &DataFileEntry) -> exn::Result<usize, IoError> {
        match crate::iceberg::metadata::IcebergDataFormat::of_manifest(&df.file_format) {
            Some(crate::iceberg::metadata::IcebergDataFormat::Parquet) => {
                let (_, pq_meta) = self.load_cached_parquet_metadata(&df.file_path)?;
                Ok(pq_meta.num_row_groups())
            }
            Some(crate::iceberg::metadata::IcebergDataFormat::Goose) => {
                let resolved = resolve_iceberg_location(
                    &self.table_dir,
                    Some(&self.table_location),
                    &df.file_path,
                );
                let known_len = u64::try_from(df.file_size_in_bytes)
                    .ok()
                    .filter(|&len| len > 0);
                let file = self.load_goose_cached(&resolved, known_len)?;
                Ok(file.stripes.len())
            }
            None => exn::bail!(IoError::data_corruption(format!(
                "Unsupported Iceberg data file format '{}' for '{}'",
                df.file_format, df.file_path
            ))),
        }
    }

    fn manifest_expected_bytes(&self, manifest_idx: usize) -> Option<usize> {
        self.manifest_list
            .get(manifest_idx)
            .and_then(|entry| (entry.manifest_length > 0).then_some(entry.manifest_length as usize))
    }

    fn load_manifest_cached(
        &self,
        manifest_idx: usize,
    ) -> exn::Result<Arc<ParsedManifest>, IoError> {
        // The manifest list states every manifest's length, so the read needs no
        // size probe. A zero means the writer did not record it.
        let expected = self.manifest_expected_bytes(manifest_idx);
        self.load_manifest(manifest_idx, expected)
    }

    fn build_parsed_manifest(
        &self,
        manifest_idx: usize,
        entries: Vec<ManifestEntry>,
    ) -> exn::Result<Arc<ParsedManifest>, IoError> {
        let manifest = &self.manifest_list[manifest_idx];
        let mut data = Vec::new();
        let mut pos_deletes = Vec::new();
        let mut eq_deletes = Vec::new();
        for entry in entries {
            if entry.status == 2 {
                continue;
            }
            if !matches!(entry.status, 0 | 1) || entry.data_file.record_count < 0 {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Invalid Iceberg manifest entry status or row count",
                )));
            }
            let tracked = TrackedFile {
                file: entry.data_file,
                spec_id: manifest.partition_spec_id,
                sequence_number: entry.sequence_number.unwrap_or(manifest.sequence_number),
                legacy_mixed_manifest: manifest.content == 0,
            };
            match tracked.file.content {
                0 => {
                    if let Some(ref allowed) = self.allowed_keys {
                        let key = self.data_file_key(&tracked.file.file_path);
                        if !allowed.contains(&key) {
                            continue;
                        }
                    }
                    let lineage = (entry.first_row_id, tracked.sequence_number);
                    data.push((tracked, lineage));
                }
                1 => pos_deletes.push(tracked),
                2 => eq_deletes.push(tracked),
                other => {
                    return Err(exn::Exn::new(IoError::invalid_sql(format!(
                        "Unsupported Iceberg data file content type {other}"
                    ))));
                }
            }
        }
        let parsed = Arc::new(ParsedManifest {
            data,
            pos_deletes,
            eq_deletes,
        });
        let mut guard = self.manifest_cache.write();
        let cached = match guard.entry(manifest_idx) {
            std::collections::hash_map::Entry::Occupied(entry) => Arc::clone(entry.get()),
            std::collections::hash_map::Entry::Vacant(slot) => {
                self.manifests_loaded.fetch_add(1, Ordering::Relaxed);
                Arc::clone(slot.insert(parsed))
            }
        };
        Ok(cached)
    }

    fn load_manifest(
        &self,
        manifest_idx: usize,
        expected_bytes: Option<usize>,
    ) -> exn::Result<Arc<ParsedManifest>, IoError> {
        {
            let guard = self.manifest_cache.read();
            if let Some(parsed) = guard.get(&manifest_idx) {
                return Ok(Arc::clone(parsed));
            }
        }
        let manifest = &self.manifest_list[manifest_idx];
        let m_key = resolve_iceberg_location(
            &self.table_dir,
            Some(&self.table_location),
            &manifest.manifest_path,
        );
        self.storage_credentials
            .location_policy()
            .check_read_path(&m_key)?;
        let entries =
            read_snapshot_manifest_at(self.store.as_ref(), &m_key, manifest, expected_bytes)?;
        self.build_parsed_manifest(manifest_idx, entries)
    }

    fn store_cached_footer(
        &self,
        resolved_key: String,
        footer: Arc<CachedIcebergFooter>,
    ) -> Arc<CachedIcebergFooter> {
        let mut guard = self.footer_cache.write();
        match guard.entry(resolved_key) {
            std::collections::hash_map::Entry::Occupied(entry) => Arc::clone(entry.get()),
            std::collections::hash_map::Entry::Vacant(slot) => {
                self.footer_reads.fetch_add(1, Ordering::Relaxed);
                Arc::clone(slot.insert(footer))
            }
        }
    }

    fn load_footer_cached(
        &self,
        resolved_key: &str,
        known_len: Option<u64>,
    ) -> exn::Result<Arc<CachedIcebergFooter>, IoError> {
        {
            let guard = self.footer_cache.read();
            if let Some(footer) = guard.get(resolved_key) {
                return Ok(Arc::clone(footer));
            }
        }
        let footer = if let Some(ref store) = self.store {
            let (file_len, metadata, _raw_footer, tail) =
                load_parquet_metadata_and_tail_with_len(store, resolved_key, false, known_len)?;
            Arc::new(CachedIcebergFooter {
                indexes: PageIndexCache::default(),
                file_len,
                metadata,
                tail_bytes: Some(tail),
                local: None,
            })
        } else {
            let path = Path::new(resolved_key);
            let pread = PreadFile::open(path)?;
            let file_len = pread.len();
            let reader = Arc::new(SerializedFileReader::new(pread.clone()).map_err(|e| {
                IoError::data_corruption(format!(
                    "Failed to read Parquet footer of {resolved_key}: {e}",
                ))
            })?);
            let metadata = Arc::new(reader.metadata().clone());
            Arc::new(CachedIcebergFooter {
                indexes: PageIndexCache::default(),
                file_len,
                metadata,
                tail_bytes: None,
                local: Some((pread, reader)),
            })
        };
        Ok(self.store_cached_footer(resolved_key.to_owned(), footer))
    }

    fn is_data_file_pruned(&self, tracked: &TrackedFile, zone_filters: &[Expr]) -> bool {
        let part_spec = self.partition_specs.get(&tracked.spec_id);
        let file_stats = self.build_data_file_stats(&tracked.file);
        can_prune_with_filters(zone_filters, &self.schema, &file_stats)
            || part_spec.is_some_and(|spec| {
                self.can_prune_data_partition(&tracked.file, spec, zone_filters)
            })
    }

    /// Runs zero-barrier staged async fetch + parallel CPU decoding across
    /// Stage 1 (Iceberg data & lazily triggered delete manifests) and Stage 2
    /// (surviving data file Parquet footers), populating `manifest_cache` and
    /// `footer_cache` while keeping downstream deterministic planning exact.
    ///
    /// Returns the `.goose` data files it opened or found open, so they stay reachable while
    /// the caller plans the scan.
    fn prefetch_staged_manifests_and_footers(
        &self,
        zone_filters: &[Expr],
        has_empty_rf: bool,
        include_delete_manifests: bool,
        include_footers: bool,
        owned: Option<&HashSet<String>>,
    ) -> exn::Result<Vec<Arc<GooseDataFile>>, IoError> {
        if has_empty_rf {
            return Ok(Vec::new());
        }

        let snapshot_may_have_deletes = self
            .active_snapshot_summary
            .get("total-delete-files")
            .is_none_or(|s| s != "0");

        let mut surviving_data_manifests: Vec<usize> = Vec::new();
        for &m_idx in &self.data_manifest_indices {
            let manifest = &self.manifest_list[m_idx];
            let may_carry_legacy_deletes = snapshot_may_have_deletes
                && manifest
                    .partitions
                    .as_ref()
                    .is_none_or(|ps| ps.is_empty() || ps.iter().any(|p| p.contains_null));
            if !may_carry_legacy_deletes && self.can_prune_manifest(manifest, zone_filters) {
                continue;
            }
            surviving_data_manifests.push(m_idx);
        }

        let mut uncached_data_manifests: Vec<(usize, String, Option<usize>)> = Vec::new();
        let mut cached_data_manifests: Vec<Arc<ParsedManifest>> = Vec::new();
        {
            let guard = self.manifest_cache.read();
            for m_idx in surviving_data_manifests {
                if let Some(parsed) = guard.get(&m_idx) {
                    cached_data_manifests.push(Arc::clone(parsed));
                } else {
                    let manifest = &self.manifest_list[m_idx];
                    let m_key = resolve_iceberg_location(
                        &self.table_dir,
                        Some(&self.table_location),
                        &manifest.manifest_path,
                    );
                    self.storage_credentials
                        .location_policy()
                        .check_read_path(&m_key)?;
                    uncached_data_manifests.push((
                        m_idx,
                        m_key,
                        self.manifest_expected_bytes(m_idx),
                    ));
                }
            }
        }

        let mut uncached_delete_manifests: Vec<(usize, String, Option<usize>)> = Vec::new();
        if include_delete_manifests && !self.delete_manifest_indices.is_empty() {
            let guard = self.manifest_cache.read();
            for &m_idx in &self.delete_manifest_indices {
                let manifest = &self.manifest_list[m_idx];
                if self.can_prune_manifest(manifest, zone_filters) {
                    continue;
                }
                if !guard.contains_key(&m_idx) {
                    let m_key = resolve_iceberg_location(
                        &self.table_dir,
                        Some(&self.table_location),
                        &manifest.manifest_path,
                    );
                    self.storage_credentials
                        .location_policy()
                        .check_read_path(&m_key)?;
                    uncached_delete_manifests.push((
                        m_idx,
                        m_key,
                        self.manifest_expected_bytes(m_idx),
                    ));
                }
            }
        }

        let mut queued: HashSet<String> = self.footer_cache.read().keys().cloned().collect();
        let mut open_goose_files = Vec::new();
        for (key, file) in self.goose_cache.read().live() {
            queued.insert(key.clone());
            open_goose_files.push(file);
        }
        let goose_files = parking_lot::Mutex::new(open_goose_files);
        let queued_footers: parking_lot::Mutex<HashSet<String>> = parking_lot::Mutex::new(queued);
        // `(resolved_key, known_len, is_goose)` of each surviving data file this scan owns
        // whose footer or `.goose` catalog is not cached yet.
        let footer_of = |tracked: &TrackedFile| {
            if owned.is_some_and(|owned| !owned.contains(&tracked.file.file_path)) {
                return None;
            }
            let resolved_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &tracked.file.file_path,
            );
            let known_len = (tracked.file.file_size_in_bytes > 0)
                .then_some(tracked.file.file_size_in_bytes as u64);
            let is_goose = IcebergDataFormat::of_manifest(&tracked.file.file_format)
                == Some(IcebergDataFormat::Goose);
            queued_footers
                .lock()
                .insert(resolved_key.clone())
                .then_some((resolved_key, known_len, is_goose))
        };
        let mut initial_footers: Vec<(String, Option<u64>, bool)> = Vec::new();
        let mut any_surviving_data = false;

        for parsed in &cached_data_manifests {
            for (tracked, _) in &parsed.data {
                if self.is_data_file_pruned(tracked, zone_filters) {
                    continue;
                }
                any_surviving_data = true;
                if include_footers {
                    initial_footers.extend(footer_of(tracked));
                }
            }
        }

        if let Some(ref store) = self.store {
            let width = match self.object_store_opts.mode {
                ObjectStoreScanMode::NaiveSerial => 1,
                _ => self.object_store_opts.io_concurrency.max(1),
            };
            if width <= 1 {
                return Ok(goose_files.into_inner());
            }

            enum StageJob {
                Manifest {
                    idx: usize,
                    key: String,
                    expected_bytes: Option<usize>,
                    is_data: bool,
                },
                Footer {
                    resolved_key: String,
                    known_len: Option<u64>,
                },
                GooseTail {
                    resolved_key: String,
                    len: u64,
                },
            }

            enum StageRaw {
                Manifest(bytes::Bytes),
                Footer(RawParquetFooter),
                GooseTail(bytes::Bytes),
            }

            // A `.goose` catalog prefetch needs the manifest length to place its tail read;
            // without one, planning opens the file lazily.
            let footer_job =
                |(resolved_key, known_len, is_goose): (String, Option<u64>, bool)| match (
                    is_goose, known_len,
                ) {
                    (false, _) => Some(StageJob::Footer {
                        resolved_key,
                        known_len,
                    }),
                    (true, Some(len)) => Some(StageJob::GooseTail { resolved_key, len }),
                    (true, None) => None,
                };

            let pending_delete_manifests: parking_lot::Mutex<Vec<(usize, String, Option<usize>)>> =
                parking_lot::Mutex::new(if any_surviving_data {
                    Vec::new()
                } else {
                    uncached_delete_manifests.clone()
                });

            let mut initial_high: Vec<StageJob> = uncached_data_manifests
                .into_iter()
                .map(|(idx, key, expected_bytes)| StageJob::Manifest {
                    idx,
                    key,
                    expected_bytes,
                    is_data: true,
                })
                .collect();
            if any_surviving_data {
                initial_high.extend(uncached_delete_manifests.into_iter().map(
                    |(idx, key, expected_bytes)| StageJob::Manifest {
                        idx,
                        key,
                        expected_bytes,
                        is_data: false,
                    },
                ));
            }
            let initial_low: Vec<StageJob> =
                initial_footers.into_iter().filter_map(footer_job).collect();

            if initial_high.len() + initial_low.len() <= 1 && initial_high.is_empty() {
                return Ok(goose_files.into_inner());
            }

            let capacity = self.object_store_opts.max_prefetch_bytes.max(1);
            let budget = Arc::new(asyncband::semaphore::Semaphore::new(capacity));
            let io = crate::IoGlobalContext::current();

            let fetch_ctx = (Arc::clone(store), budget, io, capacity);
            run_staged_interleaved_pipeline(
                fetch_ctx,
                initial_high,
                initial_low,
                width,
                |(store, budget, io, capacity), job| {
                    let capacity = *capacity;
                    Box::pin(async move {
                        match job {
                            StageJob::Manifest {
                                key,
                                expected_bytes,
                                ..
                            } => {
                                let bytes = fetch_snapshot_manifest_bytes_async(
                                    store,
                                    key,
                                    *expected_bytes,
                                )
                                .await?;
                                Ok(StageRaw::Manifest(bytes))
                            }
                            StageJob::Footer {
                                resolved_key,
                                known_len,
                            } => {
                                let estimated_bytes = known_len
                                    .unwrap_or(PARQUET_FOOTER_PREFETCH_BYTES)
                                    .min(PARQUET_FOOTER_PREFETCH_BYTES);
                                let raw = io
                                    .read(
                                        store.as_ref(),
                                        estimated_bytes,
                                        fetch_parquet_footer_bytes(
                                            store,
                                            resolved_key,
                                            false,
                                            *known_len,
                                            Some((budget.as_ref(), capacity)),
                                        ),
                                    )
                                    .await?;
                                Ok(StageRaw::Footer(raw))
                            }
                            StageJob::GooseTail { resolved_key, len } => {
                                let (start, size) =
                                    crate::goose_db::GooseDb::remote_tail_range(*len);
                                // Catalog tails share the discovery byte window with footers.
                                let _permit = budget.acquire(size.clamp(1, capacity)).await;
                                let tail = io
                                    .read(
                                        store.as_ref(),
                                        size as u64,
                                        store.get_with_hint(
                                            resolved_key,
                                            start,
                                            size,
                                            crate::CacheHint::HotMetadata,
                                        ),
                                    )
                                    .await?;
                                Ok(StageRaw::GooseTail(tail))
                            }
                        }
                    })
                },
                |job, raw, enqueue_low| match (job, raw) {
                    (
                        StageJob::Manifest {
                            idx,
                            key,
                            expected_bytes,
                            is_data,
                        },
                        StageRaw::Manifest(bytes),
                    ) => {
                        let manifest = &self.manifest_list[idx];
                        let entries = parse_snapshot_manifest_bytes(
                            bytes.as_ref(),
                            &key,
                            manifest,
                            expected_bytes.is_some(),
                        )?;
                        let parsed = self.build_parsed_manifest(idx, entries)?;
                        if is_data {
                            let mut manifest_had_surviving = false;
                            for (tracked, _) in &parsed.data {
                                if self.is_data_file_pruned(tracked, zone_filters) {
                                    continue;
                                }
                                manifest_had_surviving = true;
                                if include_footers {
                                    if let Some(job) = footer_of(tracked).and_then(footer_job) {
                                        enqueue_low(job);
                                    }
                                }
                            }
                            if manifest_had_surviving {
                                let delete_jobs =
                                    std::mem::take(&mut *pending_delete_manifests.lock());
                                for (d_idx, d_key, d_expected) in delete_jobs {
                                    enqueue_low(StageJob::Manifest {
                                        idx: d_idx,
                                        key: d_key,
                                        expected_bytes: d_expected,
                                        is_data: false,
                                    });
                                }
                            }
                        }
                        Ok(())
                    }
                    (
                        StageJob::Footer {
                            resolved_key,
                            known_len,
                        },
                        StageRaw::Footer(raw),
                    ) => {
                        let (file_len, metadata, _raw_footer, tail) =
                            decode_parquet_footer_metadata(&resolved_key, known_len, raw)?;
                        let footer = Arc::new(CachedIcebergFooter {
                            indexes: PageIndexCache::default(),
                            file_len,
                            metadata,
                            tail_bytes: Some(tail),
                            local: None,
                        });
                        let _ = self.store_cached_footer(resolved_key, footer);
                        Ok(())
                    }
                    (StageJob::GooseTail { resolved_key, len }, StageRaw::GooseTail(tail)) => {
                        let db = crate::goose_db::GooseDb::inspect_remote_with_len(
                            &resolved_key,
                            Arc::clone(store),
                            len,
                            Some(tail),
                        )?;
                        let file = Arc::new(GooseDataFile::open(&db, &self.object_store_opts)?);
                        goose_files
                            .lock()
                            .push(self.store_goose_file(resolved_key, file));
                        Ok(())
                    }
                    _ => unreachable!("mismatched staged job and raw payload"),
                },
            )?;
            return Ok(goose_files.into_inner());
        }

        // Local filesystem path: parallelize manifest parsing and footer opens across CPU threads.
        let host = goose_ir::GlobalContext::current();
        let tenant = goose_ir::TenantTag::current();
        let deadline = crate::object_store::io_deadline();

        if uncached_data_manifests.len() >= 4 {
            let next = AtomicUsize::new(0);
            let failed = std::sync::atomic::AtomicBool::new(false);
            let first_err: parking_lot::Mutex<Option<exn::Exn<IoError>>> =
                parking_lot::Mutex::new(None);
            let workers = metadata_decode_threads(uncached_data_manifests.len());
            std::thread::scope(|scope| {
                for _ in 0..workers {
                    let next = &next;
                    let failed = &failed;
                    let first_err = &first_err;
                    let items = &uncached_data_manifests;
                    let host = host.clone();
                    let tenant = tenant.clone();
                    scope.spawn(move || {
                        let _host = host.enter();
                        let _tenant = tenant.enter();
                        let _deadline = deadline.replace();
                        loop {
                            if failed.load(Ordering::Acquire) {
                                break;
                            }
                            let pos = next.fetch_add(1, Ordering::Relaxed);
                            let Some(&(m_idx, _, expected)) = items.get(pos) else {
                                break;
                            };
                            if let Err(err) = self.load_manifest(m_idx, expected) {
                                let mut slot = first_err.lock();
                                if slot.is_none() {
                                    *slot = Some(err);
                                }
                                drop(slot);
                                failed.store(true, Ordering::Release);
                                break;
                            }
                        }
                    });
                }
            });
            if let Some(err) = first_err.into_inner() {
                return Err(err);
            }
        }

        if include_footers {
            let mut local_footers = initial_footers;
            let guard = self.manifest_cache.read();
            for &(m_idx, _, _) in &uncached_data_manifests {
                if let Some(parsed) = guard.get(&m_idx) {
                    for (tracked, _) in &parsed.data {
                        if self.is_data_file_pruned(tracked, zone_filters) {
                            continue;
                        }
                        local_footers.extend(footer_of(tracked));
                    }
                }
            }
            drop(guard);

            if local_footers.len() >= 8 {
                let next = AtomicUsize::new(0);
                let failed = std::sync::atomic::AtomicBool::new(false);
                let first_err: parking_lot::Mutex<Option<exn::Exn<IoError>>> =
                    parking_lot::Mutex::new(None);
                let workers = metadata_decode_threads(local_footers.len());
                let goose_files = &goose_files;
                std::thread::scope(|scope| {
                    for _ in 0..workers {
                        let next = &next;
                        let failed = &failed;
                        let first_err = &first_err;
                        let items = &local_footers;
                        let host = host.clone();
                        let tenant = tenant.clone();
                        scope.spawn(move || {
                            let _host = host.enter();
                            let _tenant = tenant.enter();
                            let _deadline = deadline.replace();
                            loop {
                                if failed.load(Ordering::Acquire) {
                                    break;
                                }
                                let pos = next.fetch_add(1, Ordering::Relaxed);
                                let Some((resolved_key, known_len, is_goose)) = items.get(pos)
                                else {
                                    break;
                                };
                                let loaded = if *is_goose {
                                    self.load_goose_cached(resolved_key, *known_len)
                                        .map(|file| goose_files.lock().push(file))
                                } else {
                                    self.load_footer_cached(resolved_key, None).map(|_| ())
                                };
                                if let Err(err) = loaded {
                                    let mut slot = first_err.lock();
                                    if slot.is_none() {
                                        *slot = Some(err);
                                    }
                                    drop(slot);
                                    failed.store(true, Ordering::Release);
                                    break;
                                }
                            }
                        });
                    }
                });
                if let Some(err) = first_err.into_inner() {
                    return Err(err);
                }
            }
        }

        Ok(goose_files.into_inner())
    }

    pub(super) fn open_parquet_reader(
        &self,
        key: &str,
    ) -> exn::Result<(Arc<ParquetMetaData>, IcebergParquetReader), IoError> {
        if let Some(ref store) = self.store {
            let file_len = {
                let store = Arc::clone(store);
                let key = key.to_owned();
                crate::run_io(async move { store.file_len(&key).await })?
            };
            let chunk_reader =
                ObjectStoreChunkReader::new(Arc::clone(store), key.to_owned(), file_len);
            let reader = Arc::new(
                SerializedFileReader::new(chunk_reader)
                    .map_err(crate::object_store::parquet_error_to_io)?,
            );
            let meta = Arc::new(reader.metadata().clone());
            Ok((meta, IcebergParquetReader::Store(reader)))
        } else {
            let pread = PreadFile::open(Path::new(key))?;
            let reader = Arc::new(SerializedFileReader::new(pread).map_err(|e| {
                IoError::data_corruption(format!("Failed to read parquet {key}: {e}"))
            })?);
            let meta = Arc::new(reader.metadata().clone());
            Ok((meta, IcebergParquetReader::Local(reader)))
        }
    }

    pub(super) fn can_prune_manifest(
        &self,
        manifest: &ManifestListEntry,
        zone_filters: &[Expr],
    ) -> bool {
        if zone_filters.is_empty() {
            return false;
        }
        let (Some(summaries), Some(spec)) = (
            manifest.partitions.as_ref(),
            self.partition_specs.get(&manifest.partition_spec_id),
        ) else {
            return false;
        };
        if summaries.len() != spec.fields.len() || spec.fields.is_empty() {
            return false;
        }
        let mut pruner = PartitionPruner::new(&self.schema);
        for (field, summary) in spec.fields.iter().zip(summaries) {
            if let (Some(&column), Some(transform)) = (
                self.id_to_col_idx.get(&field.source_id),
                Transform::parse(&field.transform),
            ) {
                pruner.add_summary(column, transform, summary);
            }
        }
        pruner.can_prune(zone_filters)
    }

    fn prune_data_manifests(
        &self,
        zone_filters: &[Expr],
        has_empty_rf: bool,
        pruned_counter: &mut usize,
        total_counter: &mut usize,
    ) -> exn::Result<Vec<Arc<ParsedManifest>>, IoError> {
        // Guard against legacy mixed `content == 0` manifests that may embed deletes with unset
        // partition tuples (`contains_null` or missing partition summaries) when the snapshot may
        // contain delete files.
        let snapshot_may_have_deletes = self
            .active_snapshot_summary
            .get("total-delete-files")
            .is_none_or(|s| s != "0");
        let mut surviving_manifests = Vec::new();
        for &m_idx in &self.data_manifest_indices {
            let manifest = &self.manifest_list[m_idx];
            let may_carry_legacy_deletes = snapshot_may_have_deletes
                && manifest
                    .partitions
                    .as_ref()
                    .is_none_or(|ps| ps.is_empty() || ps.iter().any(|p| p.contains_null));
            if has_empty_rf
                || (!may_carry_legacy_deletes && self.can_prune_manifest(manifest, zone_filters))
            {
                let est_files = (manifest.added_files_count.max(0)
                    + manifest.existing_files_count.max(0))
                    as usize;
                let count = est_files.max(1);
                *total_counter += count;
                *pruned_counter += count;
                continue;
            }
            surviving_manifests.push(self.load_manifest_cached(m_idx)?);
        }
        Ok(surviving_manifests)
    }

    fn collect_surviving_data_entries<'a>(
        &self,
        surviving_manifests: &'a [Arc<ParsedManifest>],
        zone_filters: &[Expr],
        has_empty_rf: bool,
        pruned_counter: &mut usize,
        total_counter: &mut usize,
    ) -> exn::Result<PrunedManifestScan<'a>, IoError> {
        let mut surviving = Vec::new();
        let mut legacy_pos_deletes = Vec::new();
        let mut legacy_eq_deletes = Vec::new();
        let mut seen_data_keys = HashSet::new();

        for parsed in surviving_manifests {
            legacy_pos_deletes.extend(parsed.pos_deletes.iter().cloned());
            legacy_eq_deletes.extend(parsed.eq_deletes.iter().cloned());
            for (tracked, lineage) in &parsed.data {
                *total_counter += 1;
                let file_key = self.data_file_key(&tracked.file.file_path);
                if !seen_data_keys.insert(file_key.clone()) {
                    return Err(exn::Exn::new(IoError::internal(
                        "Iceberg snapshot lists a data file more than once",
                    )));
                }
                let part_spec = self.partition_specs.get(&tracked.spec_id);
                let file_stats = self.build_data_file_stats(&tracked.file);
                if has_empty_rf
                    || can_prune_with_filters(zone_filters, &self.schema, &file_stats)
                    || part_spec.is_some_and(|spec| {
                        self.can_prune_data_partition(&tracked.file, spec, zone_filters)
                    })
                {
                    *pruned_counter += 1;
                    continue;
                }
                surviving.push(SurvivingDataEntry {
                    file_key,
                    tracked,
                    lineage: *lineage,
                });
            }
        }

        Ok(PrunedManifestScan {
            surviving,
            legacy_pos_deletes,
            legacy_eq_deletes,
        })
    }

    fn can_prune_data_partition(
        &self,
        file: &DataFileEntry,
        spec: &PartitionSpec,
        filters: &[Expr],
    ) -> bool {
        if filters.is_empty() || spec.fields.is_empty() {
            return false;
        }
        let mut pruner = PartitionPruner::new(&self.schema);
        for field in &spec.fields {
            if let (Some(&column), Some(transform), Some(value)) = (
                self.id_to_col_idx.get(&field.source_id),
                Transform::parse(&field.transform),
                file.partition.get(&field.name),
            ) {
                pruner.add_file(column, transform, value.as_ref());
            }
        }
        pruner.can_prune(filters)
    }

    fn build_data_file_stats(&self, df: &DataFileEntry) -> Vec<Option<ColumnStats>> {
        let mut out = vec![None; self.schema.len()];

        for (&field_id, &col_idx) in &self.id_to_col_idx {
            let dt = &self.schema.field(col_idx).data_type;
            let min = df
                .lower_bounds
                .get(&field_id)
                .and_then(|b| decode_iceberg_bound(b, dt));
            let max = df
                .upper_bounds
                .get(&field_id)
                .and_then(|b| decode_iceberg_bound(b, dt));
            let null_count = df
                .null_value_counts
                .get(&field_id)
                .map(|&c| c.max(0) as u64);
            if min.is_some() || max.is_some() || null_count.is_some() {
                out[col_idx] = Some(ColumnStats {
                    min,
                    max,
                    null_count,
                });
            }
        }

        out
    }
}

impl IcebergTableSource {
    /// Live data-file rows bound the surviving rows even when the snapshot has deletes.
    /// Use complete manifest-list counts or the already loaded files without opening objects.
    fn manifest_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        let from_list = self
            .data_manifest_indices
            .iter()
            .try_fold(0_u64, |sum, &idx| {
                let manifest = &self.manifest_list[idx];
                sum.checked_add(u64::try_from(manifest.added_rows_count?).ok()?)?
                    .checked_add(u64::try_from(manifest.existing_rows_count?).ok()?)
            });
        if let Some(limit) = from_list {
            return Some(goose_ir::stats::Estimate::Upper {
                limit,
                source: goose_ir::stats::Provenance::IcebergManifestList,
            });
        }
        let guard = self.all_data_files.read();
        guard
            .as_ref()
            .and_then(|files| {
                files.iter().try_fold(0_u64, |n, f| {
                    n.checked_add(u64::try_from(f.record_count).ok()?)
                })
            })
            .map(|limit| goose_ir::stats::Estimate::Upper {
                limit,
                source: goose_ir::stats::Provenance::IcebergDataFiles,
            })
    }

    fn manifest_column_stats<'a>(
        &self,
        index: usize,
        files: impl Iterator<Item = &'a DataFileEntry>,
    ) -> Option<goose_ir::ColumnStatistics> {
        // File bounds use the stored type. Evolved and subset scans cannot inherit them.
        if self.all_schemas.len() != 1 || self.allowed_keys.is_some() {
            return None;
        }
        let field = self.ice_fields.get(index)?;
        let ty = &self.schema.field(index).data_type;
        crate::stats::planning_stats(files.map(|file| {
            Some((
                u64::try_from(file.record_count).ok()?,
                ColumnStats {
                    min: file
                        .lower_bounds
                        .get(&field.id)
                        .and_then(|v| decode_iceberg_bound(v, ty)),
                    max: file
                        .upper_bounds
                        .get(&field.id)
                        .and_then(|v| decode_iceberg_bound(v, ty)),
                    null_count: file
                        .null_value_counts
                        .get(&field.id)
                        .and_then(|n| u64::try_from(*n).ok()),
                },
            ))
        }))
    }
}

impl TableSource for IcebergTableSource {
    fn arm_morsels(&self, morsels: &[IoMorsel]) {
        if self.store.is_some() {
            crate::parquet_reader::arm_parquet_prefetch(morsels);
        }
        for morsel in morsels {
            if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
                goose
                    .file
                    .source
                    .arm_morsels(std::slice::from_ref(&goose.inner));
            }
        }
    }

    fn release_morsel(&self, morsel: &IoMorsel) {
        if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            goose.file.source.release_morsel(&goose.inner);
        }
    }

    fn prefers_cache_affinity(&self) -> bool {
        true
    }

    fn scan_tail_rows(&self, split: &IoMorsel) -> usize {
        split
            .downcast_custom::<IcebergGooseMorsel>()
            .filter(|goose| goose.adapt.is_none())
            .map_or(0, |goose| goose.file.source.scan_tail_rows(&goose.inner))
    }

    fn split_scan_tail(
        &self,
        split: &IoMorsel,
        grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        let Some(goose) = split
            .downcast_custom::<IcebergGooseMorsel>()
            .filter(|goose| goose.adapt.is_none())
        else {
            return Ok(None);
        };
        let Some((left, right)) = goose.file.source.split_scan_tail(&goose.inner, grain)? else {
            return Ok(None);
        };
        let wrap = |inner| {
            IoMorsel::custom(IcebergGooseMorsel {
                inner,
                ..goose.clone()
            })
        };
        Ok(Some((wrap(left), wrap(right))))
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn storage_credentials_wire(&self) -> Vec<crate::table_source::WireGrantEntry> {
        self.storage_credentials.to_wire_entries()
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        use crate::stage_scan::encode_io_stage_scan;
        use crate::stage_scan::IcebergStageDataEntry;
        use crate::stage_scan::IcebergStageScan;
        use crate::stage_scan::IoStageScanPayload;
        use crate::stage_scan::WireTrackedFile;

        let mut pre_pruned_files = self.pre_pruned_files;
        let mut _ignored_total = self.pre_pruned_files;
        self.prefetch_staged_manifests_and_footers(filters, false, true, false, None)?;
        let surviving_manifests =
            self.prune_data_manifests(filters, false, &mut pre_pruned_files, &mut _ignored_total)?;
        let PrunedManifestScan {
            surviving: surviving_data,
            legacy_pos_deletes,
            legacy_eq_deletes,
        } = self.collect_surviving_data_entries(
            &surviving_manifests,
            filters,
            false,
            &mut pre_pruned_files,
            &mut _ignored_total,
        )?;

        let mut applicable_pos_deletes: Vec<WireTrackedFile> = Vec::new();
        let mut applicable_eq_deletes: Vec<WireTrackedFile> = Vec::new();

        if !surviving_data.is_empty() {
            let (candidate_pos, candidate_eq) =
                self.collect_candidate_deletes(&legacy_pos_deletes, &legacy_eq_deletes, filters)?;

            let surviving_refs: Vec<(String, &TrackedFile)> = surviving_data
                .iter()
                .map(|entry| (entry.file_key.clone(), entry.tracked))
                .collect();
            let data_index = deletes::SurvivingDataIndex::new(&surviving_refs);
            let live_by_key: HashMap<&str, &TrackedFile> = surviving_data
                .iter()
                .map(|entry| (entry.file_key.as_str(), entry.tracked))
                .collect();

            for delete in &candidate_pos {
                let applies = if let Some(target) = delete.file.referenced_data_file.as_deref() {
                    let target_key = self.data_file_key(target);
                    live_by_key
                        .get(target_key.as_str())
                        .is_some_and(|data| pos_delete_applies(delete, data))
                } else {
                    data_index.any_pos_delete_applies(delete, None)
                };
                if applies {
                    applicable_pos_deletes.push(WireTrackedFile::from(delete));
                }
            }

            for delete in &candidate_eq {
                if data_index.any_eq_delete_applies(delete, &self.partition_specs) {
                    applicable_eq_deletes.push(WireTrackedFile::from(delete));
                }
            }
        }

        let mut name_mapping: Vec<(String, i32)> = self
            .name_mapping
            .iter()
            .map(|(k, &v)| (k.clone(), v))
            .collect();
        name_mapping.sort_by(|a, b| a.0.cmp(&b.0));

        let mut partition_specs: Vec<(i32, PartitionSpec)> = self
            .partition_specs
            .iter()
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        partition_specs.sort_by_key(|(k, _)| *k);

        let wire_data = surviving_data
            .iter()
            .map(|entry| IcebergStageDataEntry {
                tracked: WireTrackedFile::from(entry.tracked),
                first_row_id: entry.lineage.0,
                sequence_number: entry.lineage.1,
            })
            .collect();

        let scan = IcebergStageScan {
            table_dir: self.table_dir.to_string_lossy().into_owned(),
            table_location: self.table_location.clone(),
            format_version: self.format_version,
            current_snapshot_id: self.current_snapshot_id,
            next_row_id: self.next_row_id,
            ice_fields: self.ice_fields.clone(),
            all_schemas: self.all_schemas.clone(),
            name_mapping,
            default_spec_id: self.default_spec_id,
            partition_specs,
            surviving_data: wire_data,
            applicable_pos_deletes,
            applicable_eq_deletes,
            pre_pruned_files,
        };
        let encoded = encode_io_stage_scan(
            &IoStageScanPayload::Iceberg(scan),
            &[],
            self.storage_credentials.location_policy().http,
        )?;
        Ok(Some(encoded))
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        if let Some(sz) = self
            .active_snapshot_summary
            .get("total-files-size")
            .and_then(|s| s.parse::<u64>().ok())
        {
            return Some(sz);
        }
        if self.data_manifest_indices.is_empty() {
            return Some(0);
        }
        let guard = self.all_data_files.read();
        guard.as_ref().map(|files| {
            files
                .iter()
                .map(|f| f.file_size_in_bytes.max(0) as u64)
                .fold(0, u64::saturating_add)
        })
    }

    /// Bytes of the projected columns in the data files that survive manifest and file
    /// pruning, from manifest column sizes or, without them, a share of each file's size.
    fn estimated_scan_input_bytes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        let field_ids = match projection {
            Some(columns) => Some(
                columns
                    .iter()
                    .map(|&column| Some(self.ice_fields.get(column)?.id))
                    .collect::<Option<Vec<_>>>()?,
            ),
            None => None,
        };
        let projected_bytes = |df: &DataFileEntry| -> u64 {
            let size = u64::try_from(df.file_size_in_bytes).unwrap_or(0);
            let Some(ids) = &field_ids else {
                return size;
            };
            if df.column_sizes.is_empty() {
                let share = u128::from(size) * ids.len() as u128 / self.schema.len().max(1) as u128;
                return u64::try_from(share).unwrap_or(size);
            }
            ids.iter()
                .filter_map(|id| df.column_sizes.get(id))
                .map(|&bytes| u64::try_from(bytes).unwrap_or(0))
                .fold(0, u64::saturating_add)
        };
        let manifests = self.manifest_cache.read();
        if self
            .data_manifest_indices
            .iter()
            .all(|idx| manifests.contains_key(idx))
        {
            let mut bytes = 0u64;
            for &idx in &self.data_manifest_indices {
                if self.can_prune_manifest(&self.manifest_list[idx], filters) {
                    continue;
                }
                for (tracked, _) in &manifests[&idx].data {
                    if !self.is_data_file_pruned(tracked, filters) {
                        bytes = bytes.saturating_add(projected_bytes(&tracked.file));
                    }
                }
            }
            return Some(bytes);
        }
        drop(manifests);
        let files = self.all_data_files.read();
        Some(
            files
                .as_ref()?
                .iter()
                .filter(|df| {
                    !can_prune_with_filters(filters, &self.schema, &self.build_data_file_stats(df))
                })
                .map(projected_bytes)
                .fold(0, u64::saturating_add),
        )
    }

    fn prepare_statistics(&self) -> exn::Result<(), IoError> {
        if let Some(statistics) = &self.statistics {
            statistics.prepare(self)?;
        }
        Ok(())
    }

    fn ignored_statistics(&self) -> &[&'static str] {
        self.statistics
            .as_ref()
            .and_then(|s| s.get())
            .map_or(&[], |s| s.ignored.as_slice())
    }

    fn estimated_distinct_count(&self, name: &str) -> Option<u64> {
        self.distinct_estimate(name)
            .map(goose_ir::stats::Estimate::costing_value)
    }

    fn distinct_estimate(&self, name: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        let field = self.ice_fields.get(self.schema.index_of(name)?)?;
        let prepared = self.statistics.as_ref().and_then(|s| s.get());
        prepared
            .and_then(|s| s.distinct_counts.get(&field.id).copied())
            .or_else(|| self.column_stats(name)?.distinct_count)
    }

    fn column_stats(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
        let index = self.schema.index_of(name)?;
        if let Some(stats) = self
            .statistics
            .as_ref()
            .and_then(|s| s.get())
            .and_then(|s| s.bounds.get(&index))
        {
            return Some(stats.clone());
        }
        let files = self.all_data_files.read();
        self.manifest_column_stats(index, files.as_ref()?.iter())
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        if let Some(rc) = self
            .active_snapshot_summary
            .get("total-records")
            .and_then(|s| s.parse::<u64>().ok())
        {
            return Some(goose_ir::stats::Estimate::Upper {
                limit: rc,
                source: goose_ir::stats::Provenance::IcebergSummary,
            });
        }
        self.manifest_row_count()
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        self.manifest_row_count()?.upper_bound()
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        parquet_supports_exact_filter(&self.schema, expr)
    }

    fn supports_exact_runtime_filter(&self, rf: &RuntimeFilter) -> bool {
        parquet_supports_exact_runtime_filter(&self.schema, rf)
    }

    fn supports_unprojected_filters(&self) -> bool {
        true
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_with_runtime_filters(projection, filters, &[], morsel_size)
    }

    fn plan_morsels_with_runtime_filters(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_for_drivers(
            projection,
            filters,
            runtime_filters,
            morsel_size,
            usize::MAX,
        )
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        crate::table_source::collect_morsel(self, morsel, batch_size)
    }

    /// Local Parquet and `.goose` data files opened by planning share one set of driver rings.
    fn create_local_prefetchers(
        &self,
        num_drivers: usize,
    ) -> Vec<Box<dyn goose_vector::LocalScanPrefetcher>> {
        if self.store.is_some() {
            return Vec::new();
        }
        let footers: Vec<Arc<CachedIcebergFooter>> =
            self.footer_cache.read().values().cloned().collect();
        let goose_files: Vec<Arc<GooseDataFile>> = self
            .goose_cache
            .read()
            .live()
            .map(|(_, file)| file)
            .collect();
        let local_files = footers
            .iter()
            .filter_map(|footer| footer.local.as_ref().map(|(pread, _)| pread))
            .chain(goose_files.iter().filter_map(|f| f.source.local_file()));
        LocalUringDriver::acquire_for_files(local_files, num_drivers)
            .into_iter()
            .map(|driver| {
                Box::new(local_prefetch::IcebergLocalPrefetcher { driver })
                    as Box<dyn goose_vector::LocalScanPrefetcher>
            })
            .collect()
    }

    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
        if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            if goose.adapt.is_some() {
                return Ok(None);
            }
            return goose.file.source.open_morsel_cursor(
                &goose.inner,
                batch_size,
                max_window_bytes,
            );
        }
        if morsel.downcast_custom::<IcebergAdaptedMorsel>().is_some() {
            return Ok(None);
        }
        crate::parquet_reader::cursor::open_parquet_or_hive_cursor(
            morsel,
            None,
            None,
            batch_size,
            max_window_bytes,
        )
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        if let Some(adapted) = morsel.downcast_custom::<IcebergAdaptedMorsel>() {
            return stream_adapted_iceberg_morsel(adapted, batch_size, max_window_bytes, on_batch);
        }
        if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            return goose_file::stream_goose_morsel(goose, batch_size, max_window_bytes, on_batch);
        }
        crate::parquet_reader::stream_parquet_or_hive(
            morsel,
            batch_size,
            max_window_bytes,
            on_batch,
        )
    }

    fn plan_morsels_for_drivers(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_scan(
            projection,
            filters,
            runtime_filters,
            morsel_size,
            drivers,
            None,
        )
    }

    /// Lists the surviving data files from their manifests, before any is opened. Every
    /// worker of a stage holds the same snapshot and shared filters, so each derives the same
    /// listing: manifest paths with the lengths the manifests record.
    fn plan_worker_files(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        shared_filters: usize,
        morsel_size: usize,
        drivers: usize,
        assign: &mut goose_vector::source::FileOwners<'_>,
    ) -> exn::Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, IoError> {
        let shared = &runtime_filters[..shared_filters.min(runtime_filters.len())];
        let (zone_filters, has_empty_rf) = self.zone_filters(filters, shared);
        if has_empty_rf {
            return Ok(None);
        }
        let mut listed = ScanPlanStats {
            total_files: self.pre_pruned_files,
            pruned_files: self.pre_pruned_files,
            ..Default::default()
        };
        self.prefetch_staged_manifests_and_footers(&zone_filters, false, false, false, None)?;
        let manifests = self.prune_data_manifests(
            &zone_filters,
            false,
            &mut listed.pruned_files,
            &mut listed.total_files,
        )?;
        let surviving = self
            .collect_surviving_data_entries(
                &manifests,
                &zone_filters,
                false,
                &mut listed.pruned_files,
                &mut listed.total_files,
            )?
            .surviving;
        let files: Vec<(&str, u64)> = surviving
            .iter()
            .map(|entry| {
                let file = &entry.tracked.file;
                let bytes = u64::try_from(file.file_size_in_bytes).unwrap_or(0);
                (file.file_path.as_str(), bytes)
            })
            .collect();
        if files.is_empty() {
            return Ok(None);
        }
        let Some(owners) = assign(&files).filter(|owners| owners.len() == files.len()) else {
            return Ok(None);
        };
        let owned: HashSet<String> = files
            .iter()
            .zip(&owners)
            .filter(|(_, &own)| own)
            .map(|(&(name, _), _)| name.to_owned())
            .collect();
        let (morsels, mut stats) = self.plan_scan(
            projection,
            filters,
            runtime_filters,
            morsel_size,
            drivers,
            Some(&owned),
        )?;
        (stats.total_files, stats.pruned_files) = if owners[0] {
            (listed.total_files, listed.pruned_files)
        } else {
            (0, 0)
        };
        Ok(Some((morsels, stats)))
    }
}

impl IcebergTableSource {
    /// Reads, for each remote flat Parquet file of `entries`, the bytes from its first column
    /// or offset index to the end of the file, when the scan has page predicates. Writers
    /// place the page indexes in front of the footer, so these bytes serve every row group's
    /// page planning from memory instead of one round trip per row group. Files are read
    /// `PAGE_INDEX_PREFETCH_WIDTH` at a time. A region over `MAX_PAGE_INDEX_PREFETCH_BYTES`,
    /// or past the scan's prefetch budget, is left to the per-row-group reads. Returns the
    /// bytes by resolved file key.
    fn prefetch_page_index_regions(
        &self,
        entries: &[SurvivingDataEntry<'_>],
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
    ) -> exn::Result<HashMap<String, bytes::Bytes>, IoError> {
        let mut regions = HashMap::new();
        let Some(store) = self.store.as_ref() else {
            return Ok(regions);
        };
        if crate::parquet_reader::collect_table_early_predicates(
            &self.schema,
            runtime_filters,
            filters,
        )
        .is_empty()
        {
            return Ok(regions);
        }
        let mut budget = self.object_store_opts.max_prefetch_bytes as u64;
        // `(resolved key, region start, bytes before the footer tail, footer tail)`.
        let mut requests = Vec::new();
        for entry in entries {
            let df = &entry.tracked.file;
            if IcebergDataFormat::of_manifest(&df.file_format) == Some(IcebergDataFormat::Goose) {
                continue;
            }
            let resolved_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &df.file_path,
            );
            let known_len = (df.file_size_in_bytes > 0).then_some(df.file_size_in_bytes as u64);
            let footer = self.load_footer_cached(&resolved_key, known_len)?;
            let meta = footer.metadata.as_ref();
            if crate::parquet_variant::has_nested_parquet_fields(meta) {
                continue;
            }
            let tail = footer.tail_bytes.clone().unwrap_or_default();
            let Some(tail_start) = footer.file_len.checked_sub(tail.len() as u64) else {
                continue;
            };
            let first_index = meta
                .row_groups()
                .iter()
                .flat_map(|rg| rg.columns())
                .flat_map(|column| [column.column_index_range(), column.offset_index_range()])
                .flatten()
                .filter(|range| range.start < range.end && range.end <= footer.file_len)
                .map(|range| range.start)
                .min();
            let Some(start) = first_index.filter(|&start| start < tail_start) else {
                continue;
            };
            let len = tail_start - start;
            if len > MAX_PAGE_INDEX_PREFETCH_BYTES || len > budget {
                continue;
            }
            budget -= len;
            requests.push((resolved_key, start, len as usize, tail));
        }
        for wave in requests.chunks(PAGE_INDEX_PREFETCH_WIDTH) {
            let store = Arc::clone(store);
            let ranges: Vec<(String, u64, usize)> = wave
                .iter()
                .map(|(key, start, len, _)| (key.clone(), *start, *len))
                .collect();
            let fetched = crate::run_io(async move {
                let reads = ranges
                    .iter()
                    .map(|(key, start, len)| {
                        store.get_with_hint(key, *start, *len, crate::CacheHint::HotMetadata)
                    })
                    .collect();
                crate::object_store::JoinAllResults::new(reads).await
            })?;
            for ((key, _, len, tail), bytes) in wave.iter().zip(fetched) {
                if bytes.len() != *len {
                    exn::bail!(IoError::data_corruption(format!(
                        "Short Parquet page index read of '{key}'"
                    )));
                }
                let mut region = bytes::BytesMut::with_capacity(len + tail.len());
                region.extend_from_slice(&bytes);
                region.extend_from_slice(tail);
                regions.insert(key.clone(), region.freeze());
            }
        }
        Ok(regions)
    }

    /// Zone-map predicates of a scan under `filters` and `runtime_filters`, and whether a
    /// runtime filter admits no row.
    fn zone_filters(
        &self,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
    ) -> (Vec<Expr>, bool) {
        let has_empty_rf = runtime_filters
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty));
        let mut zone_filters = filters.to_vec();
        for rf in runtime_filters {
            zone_filters.push(rf.to_zone_map_expr_for_schema(&self.schema));
        }
        (zone_filters, has_empty_rf)
    }

    /// Plans the scan's splits, of only the data files whose manifest paths `owned` holds
    /// when it is given.
    fn plan_scan(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
        owned: Option<&HashSet<String>>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let m_size = morsel_size.max(1);
        let proj_opt = projection.map(|p| p.to_vec());
        let proj_indices: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..self.schema.len()).collect(),
        };
        if proj_indices.iter().any(|&col| col >= self.schema.len()) {
            return Err(exn::Exn::new(IoError::internal(
                "Iceberg projection index is outside the table schema",
            )));
        }
        enum PendingIcebergMorsel {
            Parquet(ParquetMorsel, Option<Arc<PageScanPlan>>),
            Adapted(Box<IcebergAdaptedMorsel>),
            /// The next split planned by the scan's [`GooseScanPlanner`].
            Goose,
        }
        let mut raw_morsels: Vec<PendingIcebergMorsel> = Vec::new();
        let mut stats = ScanPlanStats {
            total_files: self.pre_pruned_files,
            pruned_files: self.pre_pruned_files,
            ..Default::default()
        };

        let (zone_filters, has_empty_rf) = self.zone_filters(filters, runtime_filters);
        let rf_arc = Arc::new(runtime_filters.to_vec());
        let sf_arc = Arc::new(filters.to_vec());

        // Phase 1 & 2: Interleaved async prefetch of manifests + surviving Parquet footers,
        // then deterministic manifest-list & data-file pruning over cached entries.
        let _open_goose_files = self.prefetch_staged_manifests_and_footers(
            &zone_filters,
            has_empty_rf,
            true,
            true,
            owned,
        )?;
        let surviving_manifests = self.prune_data_manifests(
            &zone_filters,
            has_empty_rf,
            &mut stats.pruned_files,
            &mut stats.total_files,
        )?;
        let PrunedManifestScan {
            surviving: mut surviving_entries,
            legacy_pos_deletes,
            legacy_eq_deletes,
        } = self.collect_surviving_data_entries(
            &surviving_manifests,
            &zone_filters,
            has_empty_rf,
            &mut stats.pruned_files,
            &mut stats.total_files,
        )?;
        if let Some(owned) = owned {
            surviving_entries.retain(|entry| owned.contains(&entry.tracked.file.file_path));
        }

        if surviving_entries.is_empty() {
            return Ok((Vec::new(), stats));
        }

        // Phase 3: Lazily load ONLY deletes applicable to the surviving data files.
        let surviving_refs: Vec<(String, &TrackedFile)> = surviving_entries
            .iter()
            .map(|entry| (entry.file_key.clone(), entry.tracked))
            .collect();
        let ResolvedDeletes {
            pos: pos_deletes,
            eq: eq_deletes_map,
        } = self.resolve_deletes_for_surviving_files(
            &surviving_refs,
            &legacy_pos_deletes,
            &legacy_eq_deletes,
            &zone_filters,
        )?;

        let enable_prefetch = self.store.is_some()
            && self.object_store_opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced;
        let mut rg_plans: Vec<RgPrefetchPlan> = Vec::new();
        let mut morsel_slot_ids: Vec<Option<usize>> = Vec::new();
        let filter_feedback = (!filters.is_empty() || !runtime_filters.is_empty())
            .then(|| crate::table_source::AdaptiveFilterFeedback::new(self.schema.len()));
        let full_schema_arc = Arc::new(self.schema.clone());
        let proj_arc: Option<Arc<[usize]>> = proj_opt.as_deref().map(Arc::from);
        let mut goose_planner = GooseScanPlanner::new(filter_feedback.clone());
        let goose_request = GooseScanRequest {
            projection,
            proj_indices: &proj_indices,
            filters,
            runtime_filters,
            zone_filters: &zone_filters,
            rf_arc: &rf_arc,
            drivers,
        };

        let mut index_regions =
            self.prefetch_page_index_regions(&surviving_entries, filters, runtime_filters)?;

        // Phase 4: Plan row-group morsels using cached Parquet footers.
        for SurvivingDataEntry {
            file_key,
            tracked,
            lineage,
        } in surviving_entries
        {
            let df = &tracked.file;
            let part_spec = self.partition_specs.get(&tracked.spec_id);
            let resolved_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &df.file_path,
            );
            let resolved_key_arc: Arc<str> = Arc::from(resolved_key.as_str());

            let delete_positions = pos_deletes.get(&file_key).cloned();
            let raw_eq_deletes = eq_deletes_map.get(&file_key);
            if IcebergDataFormat::of_manifest(&df.file_format) == Some(IcebergDataFormat::Goose) {
                let planned = goose_planner.len();
                self.plan_goose_data_file(
                    &goose_request,
                    &resolved_key,
                    tracked,
                    lineage,
                    delete_positions,
                    raw_eq_deletes,
                    &mut goose_planner,
                    &mut stats,
                )?;
                for _ in planned..goose_planner.len() {
                    morsel_slot_ids.push(None);
                    raw_morsels.push(PendingIcebergMorsel::Goose);
                }
                continue;
            }
            // The manifest states the data file's length, so the footer range read
            // needs no size probe. A zero means the writer did not record it.
            let known_len = (df.file_size_in_bytes > 0).then_some(df.file_size_in_bytes as u64);
            let footer = self.load_footer_cached(&resolved_key, known_len)?;
            let meta = footer.metadata.as_ref();

            let (target_schema, target_fields, bound_eq_deletes) =
                bind_equality_deletes(self, raw_eq_deletes)?;
            let (mut column_sources, is_identity) = build_file_column_mapping(
                meta,
                &target_schema,
                &target_fields,
                &self.name_mapping,
                df,
                part_spec,
                lineage,
            )?;
            let use_fast_path = is_identity && bound_eq_deletes.is_empty();
            let eq_deletes_arc = Arc::new(bound_eq_deletes);
            let adapted = if !use_fast_path {
                let (schema, _) = crate::parquet_variant::top_level_parquet_schema_lenient(meta)?;
                let template = ParquetMorsel {
                    file_key: Arc::clone(&resolved_key_arc),
                    row_group_idx: 0,
                    start_row_in_rg: 0,
                    num_rows: 0,
                    rg_file_row_offset: 0,
                    rg_planned_bytes: 0,
                    rg_rows: 0,
                    projection: None,
                    struct_leaf_paths: None,
                    full_schema: Arc::new(schema),
                    delete_positions: None,
                    cached_reader: footer.local.as_ref().map(|(_, r)| r.clone()),
                    pread_file: footer.local.as_ref().map(|(file, _)| file.clone()),
                    runtime_filters: Arc::default(),
                    scan_filters: Arc::default(),
                    filter_feedback: None,
                    object_store: self.store.as_ref().map(|store| {
                        Box::new(ObjectStoreMorselContext {
                            file_metadata: Arc::clone(&footer.metadata),
                            file_len: footer.file_len,
                            store: Arc::clone(store),
                            opts: self.object_store_opts.clone(),
                            prefetch_ticket: None,
                        })
                    }),
                };
                let mut cache = crate::parquet_variant::ArrowScanCache::default();
                for (source, field) in column_sources.iter_mut().zip(&target_fields) {
                    if let evolution::FileColumnSource::Nested { root, leaves } = source {
                        if field.field_type.is_object() {
                            let first = leaves.first().copied().ok_or_else(|| {
                                IoError::data_corruption("Iceberg nested root has no leaves")
                            })?;
                            *leaves = cache.select_iceberg_children(
                                meta,
                                *root,
                                first,
                                field,
                                &self.name_mapping,
                            )?;
                        }
                    }
                }
                Some(Arc::new(morsel::PhysicalColumns {
                    projected: Default::default(),
                    template,
                    metadata: Arc::clone(&footer.metadata),
                    cache,
                }))
            } else {
                None
            };
            let col_sources_arc = (!use_fast_path).then(|| Arc::new(column_sources.clone()));
            // Page statistics use physical leaf ordinals and file types. Constants, promoted
            // values and nested roots are evaluated after schema adaptation.
            let flat = !crate::parquet_variant::has_nested_parquet_fields(meta);
            let direct = |ci: usize| match column_sources.get(ci)? {
                evolution::FileColumnSource::Direct { file_col_idx } => Some(*file_col_idx),
                _ => None,
            };
            let early_predicates = crate::parquet_reader::collect_table_early_predicates(
                &target_schema,
                runtime_filters,
                filters,
            );
            let planned_leaves = evolution::planned_leaves(
                &column_sources,
                proj_indices
                    .iter()
                    .copied()
                    .chain(early_predicates.iter().map(|(column, _)| *column))
                    .chain(
                        eq_deletes_arc
                            .iter()
                            .flat_map(|delete| delete.table_col_indices.iter().copied()),
                    ),
            );
            let page_predicates = early_predicates
                .into_iter()
                .filter_map(|(ci, preds)| Some((direct(ci)?, preds)))
                .collect::<Vec<_>>();
            let index_region = index_regions.remove(&resolved_key);
            let index_file = IndexFile {
                key: &resolved_key,
                metadata: meta,
                file_size: footer.file_len,
                file_schema: adapted
                    .as_ref()
                    .map_or(&self.schema, |f| &f.template.full_schema),
                pread: footer.local.as_ref().map(|(file, _)| file),
                tail_bytes: index_region.as_ref().or(footer.tail_bytes.as_ref()),
            };
            let mut rg_offset = 0u64;
            let mut surviving_groups = Vec::new();
            for rg_idx in 0..meta.num_row_groups() {
                stats.total_row_groups += 1;
                let rg_meta = meta.row_group(rg_idx);
                let rg_rows = crate::parquet_reader::row_group_rows(rg_meta)?;
                let cur_offset = rg_offset;
                rg_offset += rg_rows as u64;

                let rg_stats = if use_fast_path {
                    extract_rg_stats_with_metadata(rg_meta, meta.file_metadata(), &self.schema)
                } else {
                    adapted_rg_stats(
                        &column_sources,
                        &self.schema,
                        rg_meta,
                        meta.file_metadata(),
                        rg_rows,
                    )
                };

                if can_prune_with_filters(&zone_filters, &self.schema, &rg_stats) {
                    stats.pruned_row_groups += 1;
                    continue;
                }
                let pages = if flat {
                    footer.indexes.plan(
                        &index_file,
                        rg_idx,
                        &planned_leaves,
                        Some(&page_predicates),
                        self.store.as_ref(),
                        self.object_store_opts.coalesce,
                    )?
                } else {
                    None
                };
                if pages.as_ref().is_some_and(|p| p.rows.is_empty()) {
                    stats.pruned_row_groups += 1;
                    continue;
                }
                let rg_planned_bytes = rg_compressed_bytes(rg_meta, Some(&planned_leaves));
                stats.bytes_scanned = stats.bytes_scanned.saturating_add(rg_planned_bytes);

                if rg_rows > 0 {
                    surviving_groups.push((rg_idx, rg_rows, cur_offset, pages, rg_planned_bytes));
                }
            }

            // Footers are loaded lazily. Decide from groups that survived in this
            // file, without opening other files just to size the current scan.
            let enough_groups = surviving_groups.len()
                >= crate::parquet_reader::parallel_row_group_threshold(drivers);
            for (rg_idx, rg_rows, cur_offset, pages, rg_planned_bytes) in surviving_groups {
                let rg_meta = meta.row_group(rg_idx);
                let stride =
                    crate::parquet_reader::row_group_stride(rg_rows, m_size, enough_groups);
                let num_morsels_in_rg = rg_rows.div_ceil(stride);
                let slot_id_opt =
                    if pages.is_none() && use_fast_path && enable_prefetch && num_morsels_in_rg > 0
                    {
                        let plan = RgPrefetchPlan::from_column_indices(
                            resolved_key.clone(),
                            footer.file_len,
                            rg_meta,
                            planned_leaves.iter().copied(),
                            num_morsels_in_rg,
                        )?;
                        let sid = rg_plans.len();
                        rg_plans.push(plan);
                        Some(sid)
                    } else {
                        None
                    };

                let all = 0..rg_rows;
                let ranges = pages
                    .as_ref()
                    .map_or(std::slice::from_ref(&all), |p| p.rows.as_slice());
                for range in ranges {
                    for start in range.clone().step_by(stride) {
                        let count = (range.end - start).min(stride);
                        if use_fast_path {
                            morsel_slot_ids.push(slot_id_opt);
                            raw_morsels.push(PendingIcebergMorsel::Parquet(
                                ParquetMorsel {
                                    file_key: Arc::clone(&resolved_key_arc),
                                    row_group_idx: rg_idx,
                                    start_row_in_rg: start,
                                    num_rows: count,
                                    rg_file_row_offset: cur_offset,
                                    rg_rows,
                                    rg_planned_bytes,
                                    projection: proj_arc.as_ref().map(Arc::clone),
                                    struct_leaf_paths: None,
                                    full_schema: Arc::clone(&full_schema_arc),
                                    delete_positions: delete_positions.clone(),
                                    cached_reader: footer
                                        .local
                                        .as_ref()
                                        .map(|(_, r)| Arc::clone(r)),
                                    pread_file: footer.local.as_ref().map(|(p, _)| p.clone()),
                                    runtime_filters: Arc::clone(&rf_arc),
                                    scan_filters: Arc::clone(&sf_arc),
                                    filter_feedback: filter_feedback.as_ref().map(Arc::clone),
                                    object_store: self.store.as_ref().map(|store| {
                                        Box::new(ObjectStoreMorselContext {
                                            file_metadata: Arc::clone(&footer.metadata),
                                            file_len: footer.file_len,
                                            store: Arc::clone(store),
                                            opts: self.object_store_opts.clone(),
                                            prefetch_ticket: None,
                                        })
                                    }),
                                },
                                pages.clone(),
                            ));
                        } else {
                            morsel_slot_ids.push(None);
                            raw_morsels.push(PendingIcebergMorsel::Adapted(Box::new(
                                IcebergAdaptedMorsel {
                                    pages: pages.clone(),
                                    projected: None,
                                    file_key: resolved_key.clone(),
                                    row_group_idx: rg_idx,
                                    start_row_in_rg: start,
                                    num_rows: count,
                                    rg_file_row_offset: cur_offset,
                                    rg_rows,
                                    rg_planned_bytes,
                                    projection: proj_opt.clone().or_else(|| {
                                        (target_schema.len() != self.schema.len())
                                            .then(|| (0..self.schema.len()).collect())
                                    }),
                                    full_schema: target_schema.clone(),
                                    physical: adapted.as_ref().unwrap().clone(),
                                    column_sources: Arc::clone(col_sources_arc.as_ref().unwrap()),
                                    delete_positions: delete_positions.clone(),
                                    eq_deletes: Arc::clone(&eq_deletes_arc),
                                    runtime_filters: Arc::clone(&rf_arc),
                                    scan_filters: Arc::clone(&sf_arc),
                                },
                            )));
                        }
                    }
                }
            }
        }

        if enable_prefetch && !rg_plans.is_empty() {
            let store = Arc::clone(self.store.as_ref().expect("store checked"));
            let hub =
                MorselPrefetchHub::new_deferred(store, self.object_store_opts.clone(), rg_plans);
            for (morsel, slot_id_opt) in raw_morsels.iter_mut().zip(morsel_slot_ids) {
                if let (PendingIcebergMorsel::Parquet(pm, _), Some(slot_id)) = (morsel, slot_id_opt)
                {
                    if let Some(os_ctx) = pm.object_store.as_mut() {
                        os_ctx.prefetch_ticket = Some(hub.new_ticket(slot_id));
                    }
                }
            }
        }

        let mut goose_morsels = goose_planner
            .finish(self.store.as_ref(), &self.object_store_opts)?
            .into_iter();
        let morsels = raw_morsels
            .into_iter()
            .map(|m| match m {
                PendingIcebergMorsel::Parquet(pm, pages) => {
                    Ok(crate::parquet_reader::indexed_morsel(pm, pages))
                }
                PendingIcebergMorsel::Adapted(am) => Ok(IoMorsel::custom(*am)),
                PendingIcebergMorsel::Goose => goose_morsels
                    .next()
                    .ok_or_else(|| IoError::internal("Missing planned Goose split").into()),
            })
            .collect::<exn::Result<_, IoError>>()?;
        Ok((morsels, stats))
    }
}

fn derive_local_table_dir(meta_path: &Path, metadata_location: &str) -> PathBuf {
    let loc_path = local_iceberg_path(metadata_location);
    if !crate::is_remote_uri(metadata_location) && loc_path.exists() {
        loc_path
    } else {
        meta_path
            .parent()
            .and_then(|p| {
                if p.file_name().and_then(|n| n.to_str()) == Some("metadata") {
                    p.parent()
                } else {
                    Some(p)
                }
            })
            .unwrap_or(meta_path)
            .to_path_buf()
    }
}

#[derive(Clone)]
pub(crate) struct TrackedFile {
    pub(crate) file: DataFileEntry,
    pub(crate) spec_id: i32,
    pub(crate) sequence_number: i64,
    // Earlier Goose writers put deletes in a data manifest and left
    // their partition tuples unset. They still carry explicit data paths.
    pub(crate) legacy_mixed_manifest: bool,
}

pub(crate) fn pos_delete_applies(delete: &TrackedFile, data: &TrackedFile) -> bool {
    data.sequence_number <= delete.sequence_number
        && data.spec_id == delete.spec_id
        && (delete.legacy_mixed_manifest
            || same_partition(&data.file.partition, &delete.file.partition))
}

pub(crate) fn eq_delete_applies(
    delete: &TrackedFile,
    data: &TrackedFile,
    partition_specs: &HashMap<i32, PartitionSpec>,
) -> bool {
    // Per Iceberg spec: equality deletes apply strictly to older data files (`data.seq <
    // delete.seq`).
    if data.sequence_number >= delete.sequence_number {
        return false;
    }
    // A spec whose fields all use the `void` transform records no partition, so its deletes
    // are global just like those of a spec without fields.
    let delete_unpartitioned = partition_specs.get(&delete.spec_id).is_none_or(|spec| {
        spec.fields
            .iter()
            .all(|field| field.transform.eq_ignore_ascii_case("void"))
    });
    if delete_unpartitioned {
        return true;
    }
    data.spec_id == delete.spec_id && same_partition(&data.file.partition, &delete.file.partition)
}

/// Manifests written before and after a source column's type promotion record the same
/// partition value in the old and the promoted type. Compare those values in the wider type.
fn same_partition(
    a: &HashMap<String, Option<ScalarValue>>,
    b: &HashMap<String, Option<ScalarValue>>,
) -> bool {
    a.len() == b.len()
        && a.iter().all(|(name, x)| {
            b.get(name).is_some_and(|y| match (x, y) {
                (Some(ScalarValue::Int32(n)), Some(ScalarValue::Int64(w)))
                | (Some(ScalarValue::Int64(w)), Some(ScalarValue::Int32(n))) => i64::from(*n) == *w,
                (Some(ScalarValue::Float32(n)), Some(ScalarValue::Float64(w)))
                | (Some(ScalarValue::Float64(w)), Some(ScalarValue::Float32(n))) => {
                    ScalarValue::Float64(f64::from(*n)) == ScalarValue::Float64(*w)
                }
                _ => x == y,
            })
        })
}

pub(crate) fn data_file_key(
    table_dir: &Path,
    table_location: Option<&str>,
    location: &str,
) -> PathBuf {
    let path = resolve_iceberg_path_with_location(table_dir, table_location, location);
    path.canonicalize().unwrap_or(path)
}

pub(crate) fn normalize_data_file_key(
    table_dir: &Path,
    table_location: Option<&str>,
    location: &str,
) -> String {
    let resolved = resolve_iceberg_location(table_dir, table_location, location);
    if crate::is_remote_uri(&resolved) {
        return resolved;
    }
    let path = PathBuf::from(&resolved);
    path.canonicalize()
        .unwrap_or(path)
        .to_string_lossy()
        .into_owned()
}

/// Resolved directories of one table source's local data files. Resolving a path walks each
/// of its components; a file that is not a symbolic link resolves to its resolved directory
/// joined with its name, so a scan resolves each directory once and checks each file once.
#[derive(Default)]
struct ResolvedDirs(RwLock<HashMap<PathBuf, Option<PathBuf>>>);

impl ResolvedDirs {
    /// The resolved form of an absolute `path` whose last component is an existing entry
    /// other than a symbolic link, or `None` when only a full resolution decides it.
    fn resolve(&self, path: &Path) -> Option<PathBuf> {
        let (dir, name) = (path.parent()?, path.file_name()?);
        if !path.is_absolute()
            || std::fs::symlink_metadata(path)
                .ok()?
                .file_type()
                .is_symlink()
        {
            return None;
        }
        let cached = self.0.read().get(dir).cloned();
        let resolved = match cached {
            Some(resolved) => resolved,
            None => {
                let resolved = dir.canonicalize().ok();
                self.0.write().insert(dir.to_path_buf(), resolved.clone());
                resolved
            }
        };
        Some(resolved?.join(name))
    }
}

impl IcebergTableSource {
    /// [`normalize_data_file_key`] of `location`, resolving each directory once per source.
    fn data_file_key(&self, location: &str) -> String {
        let resolved =
            resolve_iceberg_location(&self.table_dir, Some(&self.table_location), location);
        if crate::is_remote_uri(&resolved) {
            return resolved;
        }
        let path = PathBuf::from(&resolved);
        self.resolved_dirs
            .resolve(&path)
            .unwrap_or_else(|| path.canonicalize().unwrap_or(path))
            .to_string_lossy()
            .into_owned()
    }
}
