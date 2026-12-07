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

//! Append-only single-file storage with checksummed catalog generations and column blocks.

use std::any::Any;
use std::collections::BTreeMap;
use std::fs::File;
use std::fs::OpenOptions;
use std::io::Cursor;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::io::{self};
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::ParquetEncoderProfile;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_vector::CustomMorsel;
use goose_vector::GooseFrame;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::ScanByteBudget;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::WireGrantEntry;
use serde::Deserialize;
use serde::Serialize;

use crate::adaptive_encoder::EncoderProfile;
use crate::credentials::StorageCredentials;
use crate::is_remote_uri;
use crate::local_path_from_location;
use crate::object_store::block_on_io;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::ObjectStore;
use crate::parquet_decoder::EarlyPredicate;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;
use crate::sink::SinkWriteMode;
use crate::stage_scan::encode_io_stage_scan;
use crate::stage_scan::IoStageScanPayload;
use crate::stage_scan::WireSchema;
use crate::stats::can_prune_with_filters;
use crate::IoError;
use crate::OpenDalObjectStore;
use crate::PreadFile;

mod catalog;
mod codec;
mod encoding;
mod fsst;
mod paged;
mod stripe;

use catalog::encode_catalog;
use catalog::read_catalog;
use catalog::CatalogChain;
use catalog::CatalogEdit;
use catalog::CatalogRead;
use codec::CodecChoice;
use codec::ColumnCodec;
use encoding::ColumnEncoding;
use encoding::EncodingChoice;
use fsst::FsstTable;
use paged::decode_dict_vector;
use paged::decode_v2_page;
use paged::eval_v2_page_predicates;
use paged::page_pruned_by_predicates;
use paged::precompute_dict_pred_mask;
use paged::PageDecodeScratch;
use paged::PageIndex;
use paged::V2PageDecompressor;
use stripe::BlockSpan;
use stripe::ColumnChunkMeta;
use stripe::StripeMeta;
use stripe::StripeOptions;
use stripe::StripeSizing;
use stripe::StripeWriter;
use stripe::READ_BATCH_ROWS;

const MAGIC: &[u8; 8] = b"GOOSEDB1";
pub(super) const MIN_VERSION: u16 = 1;
pub(super) const VERSION_V1: u16 = 1;
pub(super) const VERSION_V2: u16 = 2;
pub(super) const VERSION: u16 = VERSION_V2;
const ROOT_BYTES: usize = 64;
// Successive commits alternate between the two publication slots at the start of the file.
const ROOT_SLOTS: usize = 2;
const DATA_START: u64 = (ROOT_SLOTS * ROOT_BYTES) as u64;
const MAX_CATALOG_BYTES: usize = 64 << 20;
const REMOTE_TAIL_BYTES: u64 = 65_536;
const FRAGMENT_TABLE: &str = "data";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Root {
    version: u16,
    generation: u64,
    committed_len: u64,
    catalog_offset: u64,
    compressed_len: u64,
    uncompressed_len: u64,
    catalog_crc32: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RootDecode {
    Valid(Root),
    UnsupportedVersion(u16),
    Invalid,
}

/// Byte offsets in a v1 root. The little-endian CRC covers all bytes preceding it.
/// The header starts with the magic so readers can identify the format from the front;
/// the footer ends with it so a tail read can identify a complete commit.
#[derive(Clone, Copy)]
struct RootLayout {
    magic: usize,
    version: usize,
    fields: usize,
    crc: usize,
}

const HEADER: RootLayout = RootLayout {
    magic: 0,
    version: 8,
    fields: 16,
    crc: 60,
};
const FOOTER: RootLayout = RootLayout {
    magic: 56,
    version: 44,
    fields: 0,
    crc: 52,
};
// Five consecutive u64 fields are followed by the catalog checksum.
// Each version slot stores a u16 and six reserved zero bytes.
const ROOT_FIELD_BYTES: usize = 5 * size_of::<u64>();
const VERSION_SLOT_BYTES: usize = 8;

impl Root {
    fn decode_checked(bytes: &[u8; ROOT_BYTES], layout: RootLayout, actual_len: u64) -> RootDecode {
        let field = layout.fields;
        let u64_at = |i| u64::from_le_bytes(bytes[i..i + size_of::<u64>()].try_into().unwrap());
        let u32_at = |i| u32::from_le_bytes(bytes[i..i + size_of::<u32>()].try_into().unwrap());
        let version_end = layout.version + size_of::<u16>();
        if &bytes[layout.magic..layout.magic + MAGIC.len()] != MAGIC
            || bytes[version_end..layout.version + VERSION_SLOT_BYTES]
                .iter()
                .any(|&b| b != 0)
            || crc32fast::hash(&bytes[..layout.crc]) != u32_at(layout.crc)
        {
            return RootDecode::Invalid;
        }
        let version = u16::from_le_bytes(bytes[layout.version..version_end].try_into().unwrap());
        if !(MIN_VERSION..=VERSION).contains(&version) {
            return RootDecode::UnsupportedVersion(version);
        }
        let [generation, committed_len, catalog_offset, compressed_len, uncompressed_len] =
            std::array::from_fn(|i| u64_at(field + i * size_of::<u64>()));
        let root = Self {
            version,
            generation,
            committed_len,
            catalog_offset,
            compressed_len,
            uncompressed_len,
            catalog_crc32: u32_at(field + ROOT_FIELD_BYTES),
        };
        let valid = root.generation > 0
            && root.committed_len >= DATA_START + ROOT_BYTES as u64
            && root.committed_len <= actual_len
            && root.catalog_offset >= DATA_START
            && root.uncompressed_len > 0
            && root.uncompressed_len <= MAX_CATALOG_BYTES as u64
            && root.compressed_len > 0
            && root.compressed_len
                <= lz4_flex::block::get_maximum_output_size(root.uncompressed_len as usize) as u64
            && root
                .catalog_offset
                .checked_add(root.compressed_len)
                .and_then(|v| v.checked_add(ROOT_BYTES as u64))
                == Some(root.committed_len);
        if valid {
            RootDecode::Valid(root)
        } else {
            RootDecode::Invalid
        }
    }

    fn decode(bytes: &[u8; ROOT_BYTES], layout: RootLayout, actual_len: u64) -> Option<Self> {
        match Self::decode_checked(bytes, layout, actual_len) {
            RootDecode::Valid(root) => Some(root),
            RootDecode::UnsupportedVersion(_) | RootDecode::Invalid => None,
        }
    }

    fn encode(self, layout: RootLayout) -> [u8; ROOT_BYTES] {
        let mut bytes = [0; ROOT_BYTES];
        let field = layout.fields;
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
            let start = field + i * size_of::<u64>();
            bytes[start..start + size_of::<u64>()].copy_from_slice(&value.to_le_bytes());
        }
        let catalog_crc = field + ROOT_FIELD_BYTES;
        bytes[catalog_crc..catalog_crc + size_of::<u32>()]
            .copy_from_slice(&self.catalog_crc32.to_le_bytes());
        bytes[layout.magic..layout.magic + MAGIC.len()].copy_from_slice(MAGIC);
        bytes[layout.version..layout.version + size_of::<u16>()]
            .copy_from_slice(&self.version.to_le_bytes());
        let crc = crc32fast::hash(&bytes[..layout.crc]);
        bytes[layout.crc..layout.crc + size_of::<u32>()].copy_from_slice(&crc.to_le_bytes());
        bytes
    }

    fn slot(self) -> u64 {
        (self.generation - 1) % ROOT_SLOTS as u64 * ROOT_BYTES as u64
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CatalogSnapshot {
    magic: String,
    version: u16,
    tables: BTreeMap<String, GooseTableEntry>,
}

impl Default for CatalogSnapshot {
    fn default() -> Self {
        Self {
            magic: "GOOSEDB1".into(),
            version: VERSION,
            tables: BTreeMap::new(),
        }
    }
}

impl CatalogSnapshot {
    fn validate(&self, end: u64) -> Result<(), IoError> {
        if self.magic.as_bytes() != MAGIC {
            exn::bail!(IoError::data_corruption("Invalid Goose catalog magic"));
        }
        if !(MIN_VERSION..=VERSION).contains(&self.version) {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose catalog version {} (supported: {MIN_VERSION}..={VERSION})",
                self.version
            )));
        }
        for (name, table) in &self.tables {
            table.validate(name, end)?;
        }
        Ok(())
    }

    fn table_mut(
        &mut self,
        name: &str,
        schema: &Schema,
        mode: SinkWriteMode,
        options: Option<&GooseWriteOptions>,
    ) -> Result<&mut GooseTableEntry, IoError> {
        if name.is_empty() {
            exn::bail!(IoError::invalid_sql("Goose table name cannot be empty"));
        }
        use std::collections::btree_map::Entry;
        match self.tables.entry(name.to_owned()) {
            Entry::Vacant(entry) => Ok(entry.insert(GooseTableEntry::new(
                name,
                schema,
                options.cloned().unwrap_or_default(),
            ))),
            Entry::Occupied(mut entry) => {
                match mode {
                    SinkWriteMode::ErrorIfExists => exn::bail!(IoError::cas_conflict(format!(
                        "Goose table '{name}' already exists"
                    ))),
                    SinkWriteMode::Overwrite => {
                        let options = options.unwrap_or(&entry.get().options).clone();
                        *entry.get_mut() = GooseTableEntry::new(name, schema, options);
                    }
                    SinkWriteMode::Append => {
                        if !entry.get().schema.clone().into_ir()?.same_layout(schema) {
                            exn::bail!(IoError::type_mismatch(format!(
                                "Schema of append does not match Goose table '{name}'"
                            )));
                        }
                    }
                }
                Ok(entry.into_mut())
            }
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GooseColumnWriteOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encoding: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compression: Option<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format_version: Option<u16>,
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
            format_version: None,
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

    fn is_default(&self) -> bool {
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
        let codec = CodecChoice::parse(self.profile, self.compression.as_deref())?;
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
                Some(value) => CodecChoice::parse(self.profile, Some(value))?,
                None => codec,
            };
            column_options.insert(name.clone(), (encoding, compression));
        }
        let format_version = self.format_version.unwrap_or(VERSION);
        if !(MIN_VERSION..=VERSION).contains(&format_version) {
            exn::bail!(IoError::invalid_sql(format!(
                "Unsupported Goose format_version {format_version} (supported: {MIN_VERSION}..={VERSION})"
            )));
        }
        Ok(StripeOptions {
            profile: self.profile,
            codec,
            column_options,
            sizing,
            format_version,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct GooseTableEntry {
    name: String,
    schema: WireSchema,
    next_stripe_id: u64,
    stripes: Vec<StripeMeta>,
    #[serde(default, skip_serializing_if = "GooseWriteOptions::is_default")]
    options: GooseWriteOptions,
}

impl GooseTableEntry {
    fn new(name: &str, schema: &Schema, options: GooseWriteOptions) -> Self {
        Self {
            name: name.to_owned(),
            schema: WireSchema::from(schema),
            next_stripe_id: 0,
            stripes: Vec::new(),
            options,
        }
    }

    fn validate(&self, name: &str, end: u64) -> Result<(), IoError> {
        if name.is_empty() || name != self.name {
            exn::bail!(IoError::data_corruption("Invalid Goose table name"));
        }
        let schema = self.schema.clone().into_ir()?;
        self.options.validate_for_schema(&schema).map_err(|err| {
            IoError::data_corruption(format!("Invalid Goose table write options: {err}"))
        })?;
        let mut next_id = 0;
        for stripe in &self.stripes {
            if stripe.stripe_id < next_id || stripe.stripe_id >= self.next_stripe_id {
                exn::bail!(IoError::data_corruption("Invalid Goose stripe ID"));
            }
            next_id = stripe.stripe_id + 1;
            stripe.validate(&schema, end)?;
        }
        Ok(())
    }

    fn push_stripe(&mut self, mut stripe: StripeMeta) -> Result<(), IoError> {
        stripe.stripe_id = self.next_stripe_id;
        self.next_stripe_id = self
            .next_stripe_id
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Goose stripe ID overflow"))?;
        self.stripes.push(stripe);
        Ok(())
    }
}

fn io_error(e: io::Error) -> IoError {
    if let Some(cause) = e.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
        return cause.clone();
    }
    match e.kind() {
        io::ErrorKind::NotFound => IoError::table_not_found(format!("Goose file: {e}")),
        io::ErrorKind::PermissionDenied => IoError::auth_required(format!("Goose file: {e}")),
        _ => IoError::transport(format!("Goose file: {e}")),
    }
}

fn decompress(compressed: &[u8], len: usize) -> Result<Vec<u8>, IoError> {
    let mut dst = vec![0; len];
    ColumnCodec::Lz4.decompress(compressed, &mut dst)?;
    Ok(dst)
}

fn read_local_root(file: &PreadFile, len: u64) -> Result<CatalogRead, IoError> {
    read_local_catalog(file, len, &[])
}

fn read_local_catalog(file: &PreadFile, len: u64, slots: &[u8]) -> Result<CatalogRead, IoError> {
    read_committed_catalog(len, RootDecode::Invalid, |offset, len| {
        if offset < slots.len() as u64 {
            if let Some(bytes) = slots.get(offset as usize..offset as usize + len) {
                return Ok(Bytes::copy_from_slice(bytes));
            }
        }
        let mut bytes = vec![0; len];
        file.read_exact_at(offset, &mut bytes)?;
        Ok(Bytes::from(bytes))
    })
}

fn read_remote_root(store: &dyn ObjectStore, key: &str) -> Result<CatalogRead, IoError> {
    let len = block_on_io(store.file_len(key))?;
    let start = len.saturating_sub(REMOTE_TAIL_BYTES);
    let tail = block_on_io(store.get_with_hint(
        key,
        start,
        (len - start) as usize,
        crate::CacheHint::HotMetadata,
    ))?;
    if tail.len() as u64 != len - start {
        exn::bail!(IoError::data_corruption("Short Goose object tail"));
    }
    read_committed_catalog(len, root_from_tail(&tail, len), |offset, size| {
        if let Some(relative) = offset.checked_sub(start) {
            if let Ok(relative) = usize::try_from(relative) {
                if relative
                    .checked_add(size)
                    .is_some_and(|end| end <= tail.len())
                {
                    return Ok(tail.slice(relative..relative + size));
                }
            }
        }
        block_on_io(store.get_with_hint(key, offset, size, crate::CacheHint::HotMetadata))
    })
}

fn root_from_tail(tail: &[u8], len: u64) -> RootDecode {
    let Some(footer_start) = tail.len().checked_sub(ROOT_BYTES) else {
        return RootDecode::Invalid;
    };
    let Ok(footer) = tail[footer_start..].try_into() else {
        return RootDecode::Invalid;
    };
    match Root::decode_checked(footer, FOOTER, len) {
        RootDecode::Valid(root) if root.committed_len == len => RootDecode::Valid(root),
        RootDecode::Valid(_) => RootDecode::Invalid,
        other => other,
    }
}

fn read_committed_catalog(
    len: u64,
    latest_decode: RootDecode,
    mut read: impl FnMut(u64, usize) -> Result<Bytes, IoError>,
) -> Result<CatalogRead, IoError> {
    fn read_checked(
        root: Root,
        len: u64,
        read: &mut impl FnMut(u64, usize) -> Result<Bytes, IoError>,
    ) -> Result<CatalogRead, IoError> {
        let footer = read(root.committed_len - ROOT_BYTES as u64, ROOT_BYTES)?;
        let decoded = footer
            .as_ref()
            .try_into()
            .ok()
            .and_then(|bytes| Root::decode(bytes, FOOTER, len));
        if decoded != Some(root) {
            exn::bail!(IoError::data_corruption("Invalid Goose committed footer"));
        }
        read_catalog(root, len, |segment| {
            read(segment.offset, segment.compressed_len as usize)
        })
    }

    let mut unsupported_version = match latest_decode {
        RootDecode::UnsupportedVersion(v) => Some(v),
        _ => None,
    };
    let latest = match latest_decode {
        RootDecode::Valid(r) => Some(r),
        _ => None,
    };

    if let Some(root) = latest {
        match read_checked(root, len, &mut read) {
            Ok(catalog) => return Ok(catalog),
            Err(error) if error.code == ErrorCode::DataCorruption => {}
            Err(error) => return Err(error),
        }
    }

    let mut candidates = Vec::new();
    for offset in [0, ROOT_BYTES as u64] {
        if offset + ROOT_BYTES as u64 > len {
            continue;
        }
        let bytes = read(offset, ROOT_BYTES)?;
        let decoded = bytes
            .as_ref()
            .try_into()
            .ok()
            .map_or(RootDecode::Invalid, |raw| {
                Root::decode_checked(raw, HEADER, len)
            });
        match decoded {
            RootDecode::Valid(root) if root.slot() == offset && Some(root) != latest => {
                candidates.push(root);
            }
            RootDecode::UnsupportedVersion(v) => {
                unsupported_version.get_or_insert(v);
            }
            _ => {}
        }
    }
    candidates.sort_by_key(|root| std::cmp::Reverse(root.generation));
    for root in candidates {
        match read_checked(root, len, &mut read) {
            Ok(catalog) => return Ok(catalog),
            Err(error) if error.code == ErrorCode::DataCorruption => {}
            Err(error) => return Err(error),
        }
    }
    if let Some(version) = unsupported_version {
        exn::bail!(IoError::data_corruption(format!(
            "Unsupported Goose format version {version} (supported: {MIN_VERSION}..={VERSION})"
        )));
    }
    exn::bail!(IoError::data_corruption(
        "No valid committed Goose superblock"
    ))
}

fn resolve_committed_version(base_version: Option<u16>, catalog: &CatalogSnapshot) -> u16 {
    let has_v2_stripe = catalog.tables.values().any(|t| {
        t.stripes
            .iter()
            .any(|s| s.columns.iter().any(|c| c.paged.is_some()))
    });
    if has_v2_stripe {
        return VERSION_V2;
    }
    let requested_v1 = !catalog.tables.is_empty()
        && catalog
            .tables
            .values()
            .all(|t| t.options.format_version == Some(VERSION_V1));
    if requested_v1 {
        return VERSION_V1;
    }
    base_version.unwrap_or(VERSION)
}

fn write_footer(
    out: &mut (impl Seek + Write),
    version: u16,
    generation: u64,
    json: &[u8],
) -> Result<Root, IoError> {
    let catalog_offset = out.stream_position().map_err(io_error)?;
    if json.len() > MAX_CATALOG_BYTES {
        exn::bail!(IoError::overflow("Goose catalog exceeds 64 MiB"));
    }
    let compressed = lz4_flex::block::compress(json);
    let committed_len = catalog_offset
        .checked_add(compressed.len() as u64 + ROOT_BYTES as u64)
        .ok_or_else(|| IoError::overflow("Goose file length overflow"))?;
    let root = Root {
        version,
        generation,
        committed_len,
        catalog_offset,
        compressed_len: compressed.len() as u64,
        uncompressed_len: json.len() as u64,
        catalog_crc32: crc32fast::hash(&compressed),
    };
    out.write_all(&compressed).map_err(io_error)?;
    out.write_all(&root.encode(FOOTER)).map_err(io_error)?;
    Ok(root)
}

fn write_slot(out: &mut (impl Seek + Write), root: Root) -> Result<(), IoError> {
    out.seek(SeekFrom::Start(root.slot())).map_err(io_error)?;
    out.write_all(&root.encode(HEADER)).map_err(io_error)?;
    Ok(())
}

#[derive(Clone)]
enum LocationReader {
    Local(Arc<PreadFile>),
    Remote(Arc<dyn ObjectStore>),
}

impl LocationReader {
    fn open(
        location: &str,
        credentials: StorageCredentials,
    ) -> Result<(Self, Option<u64>), IoError> {
        if crate::is_stdin_location(location) || crate::contains_glob(location) {
            exn::bail!(IoError::invalid_sql(
                "Expected a single Goose database file"
            ));
        }
        credentials.location_policy().check_read_path(location)?;
        if is_remote_uri(location) {
            let store = crate::open_store_for_location(location, credentials)?;
            Ok((Self::Remote(store), None))
        } else {
            let path = local_path_from_location(location)?;
            Self::open_local(&path)
        }
    }

    fn open_local(path: &Path) -> Result<(Self, Option<u64>), IoError> {
        if !std::fs::metadata(path).map_err(io_error)?.is_file() {
            exn::bail!(IoError::invalid_sql(
                "Goose database must be a regular file"
            ));
        }
        let file = File::open(path).map_err(io_error)?;
        let meta = file.metadata().map_err(io_error)?;
        if !meta.is_file() {
            exn::bail!(IoError::invalid_sql(
                "Goose database must be a regular file"
            ));
        }
        Ok((
            Self::Local(Arc::new(PreadFile::from_file(Arc::new(file))?)),
            Some(meta.len()),
        ))
    }

    fn root(&self, key: &str, len: Option<u64>) -> Result<CatalogRead, IoError> {
        match self {
            Self::Local(file) => read_local_root(
                file,
                len.ok_or_else(|| IoError::internal("Missing Goose file size"))?,
            ),
            Self::Remote(store) => read_remote_root(store.as_ref(), key),
        }
    }

    fn blocks(&self, key: &str, spans: &[BlockSpan]) -> Result<Vec<Bytes>, IoError> {
        match self {
            Self::Local(file) => spans
                .iter()
                .map(|block| {
                    let mut bytes = vec![0; block.compressed_len as usize];
                    file.read_exact_at(block.offset, &mut bytes)?;
                    Ok(Bytes::from(bytes))
                })
                .collect(),
            Self::Remote(store) => {
                let ranges: Vec<_> = spans
                    .iter()
                    .map(|b| ByteRange::new(b.offset, b.compressed_len as usize))
                    .collect();
                let opts = CoalesceOptions {
                    max_gap_bytes: 0,
                    ..Default::default()
                };
                block_on_io(store.get_ranges_coalesced(key, &ranges, opts))
            }
        }
    }

    fn read_range(&self, key: &str, offset: u64, len: usize) -> Result<Bytes, IoError> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        match self {
            Self::Local(file) => Ok(file.read_column_chunk(offset, len)?.data().clone()),
            Self::Remote(store) => {
                let ranges = [ByteRange::new(offset, len)];
                let opts = CoalesceOptions {
                    max_gap_bytes: 0,
                    ..Default::default()
                };
                let mut res = block_on_io(store.get_ranges_coalesced(key, &ranges, opts))?;
                res.pop()
                    .ok_or_else(|| IoError::data_corruption("Missing Goose range read").into())
            }
        }
    }

    /// Reads multiple byte ranges, coalescing strictly adjacent ranges into single I/O calls.
    fn read_ranges_coalesced(
        &self,
        key: &str,
        ranges: &[(u64, usize)],
    ) -> Result<(Vec<Bytes>, u64), IoError> {
        if ranges.is_empty() {
            return Ok((Vec::new(), 0));
        }
        match self {
            Self::Local(file) => {
                // Coalesce contiguous runs into a single `read_column_chunk` call.
                let mut out = vec![Bytes::new(); ranges.len()];
                let mut total_bytes = 0u64;
                let mut i = 0usize;
                while i < ranges.len() {
                    let run_start = ranges[i].0;
                    let mut run_end = run_start + ranges[i].1 as u64;
                    let mut j = i + 1;
                    while j < ranges.len() && ranges[j].0 == run_end {
                        run_end += ranges[j].1 as u64;
                        j += 1;
                    }
                    let run_len = (run_end - run_start) as usize;
                    let chunk = if run_len == 0 {
                        Bytes::new()
                    } else {
                        total_bytes += run_len as u64;
                        file.read_column_chunk(run_start, run_len)?.data().clone()
                    };
                    let mut rel = 0usize;
                    for k in i..j {
                        let l = ranges[k].1;
                        out[k] = chunk.slice(rel..rel + l);
                        rel += l;
                    }
                    i = j;
                }
                Ok((out, total_bytes))
            }
            Self::Remote(store) => {
                let byte_ranges: Vec<_> = ranges
                    .iter()
                    .map(|&(off, len)| ByteRange::new(off, len))
                    .collect();
                let opts = CoalesceOptions {
                    max_gap_bytes: 0,
                    ..Default::default()
                };
                let res = block_on_io(store.get_ranges_coalesced(key, &byte_ranges, opts))?;
                let total_bytes: u64 = res.iter().map(|b| b.len() as u64).sum();
                Ok((res, total_bytes))
            }
        }
    }
}

/// Whether a path or object URI names a Goose database.
pub fn is_goose_location(location: &str) -> bool {
    let clean = location.split(['?', '#']).next().unwrap_or(location);
    has_native_extension(clean)
}

pub(crate) fn has_native_extension(path: &str) -> bool {
    path.rsplit_once('.')
        .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("goose"))
}

#[derive(Clone)]
struct ParsedCatalog {
    root: Root,
    catalog: Arc<CatalogSnapshot>,
    chain: CatalogChain,
    file_len: u64,
}

impl From<CatalogRead> for ParsedCatalog {
    fn from(read: CatalogRead) -> Self {
        Self {
            root: read.root,
            catalog: Arc::new(read.catalog),
            chain: read.chain,
            file_len: read.file_len,
        }
    }
}

struct CachedCatalog {
    path: String,
    version: (u64, u64),
    slots: [u8; ROOT_SLOTS * ROOT_BYTES],
    parsed: ParsedCatalog,
}

#[derive(Default)]
struct CatalogCache(std::sync::Mutex<Option<CachedCatalog>>);

impl CatalogCache {
    fn inspect(
        location: &str,
        reader: &LocationReader,
        len: Option<u64>,
    ) -> Result<ParsedCatalog, IoError> {
        let (LocationReader::Local(file), Some(len)) = (reader, len) else {
            return reader.root(location, len).map(Into::into);
        };
        let version = || {
            file.metadata()
                .ok()
                .and_then(|m| crate::caching::metadata_version(&m).ok())
        };
        let Some(key) = version().filter(|k| k.0 == len && len >= (ROOT_SLOTS * ROOT_BYTES) as u64)
        else {
            return read_local_root(file, len).map(Into::into);
        };
        // An equal-length slot rewrite can share both filesystem timestamps with the prior write.
        let mut slots = [0; ROOT_SLOTS * ROOT_BYTES];
        file.read_exact_at(0, &mut slots)?;
        let cache = goose_ir::GlobalContext::current().extension_or_init(|_| Self::default());
        if let Some(entry) = cache
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .filter(|entry| entry.path == location && entry.version == key && entry.slots == slots)
        {
            return Ok(entry.parsed.clone());
        }
        let parsed = ParsedCatalog::from(read_local_catalog(file, len, &slots)?);
        if parsed.chain.uncompressed_bytes <= 1024 * 1024
            && version() == Some(key)
            && goose_vector::ContainerMemory::current().is_none()
        {
            *cache.0.lock().unwrap_or_else(|p| p.into_inner()) = Some(CachedCatalog {
                path: location.into(),
                version: key,
                slots,
                parsed: parsed.clone(),
            });
        }
        Ok(parsed)
    }
}

/// A snapshot of a native Goose database. Local snapshots pin the open file across compaction.
pub struct GooseDb {
    location: String,
    reader: LocationReader,
    credentials: StorageCredentials,
    root: Root,
    catalog: Arc<CatalogSnapshot>,
    chain: CatalogChain,
    file_len: u64,
}

impl GooseDb {
    /// Opens an existing database and reads its committed table catalog.
    pub fn inspect_location(
        location: &str,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        let (reader, len) = LocationReader::open(location, credentials.clone())?;
        let location = if len.is_some() {
            std::fs::canonicalize(local_path_from_location(location)?)
                .map_err(io_error)?
                .to_string_lossy()
                .into_owned()
        } else {
            location.to_owned()
        };
        Self::inspect_reader(location, reader, len, credentials)
    }

    fn inspect_reader(
        location: String,
        reader: LocationReader,
        len: Option<u64>,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        let ParsedCatalog {
            root,
            catalog,
            chain,
            file_len,
        } = CatalogCache::inspect(&location, &reader, len)?;
        Ok(Self {
            location,
            reader,
            credentials,
            root,
            catalog,
            chain,
            file_len,
        })
    }

    /// Opens a local database, creating and publishing an empty catalog if needed.
    pub fn open_or_create_local(path: impl AsRef<Path>) -> Result<Self, IoError> {
        let path = path.as_ref();
        if !path.try_exists().map_err(io_error)? {
            let _lock = lock_sink_target(path)?;
            if !path.try_exists().map_err(io_error)? {
                edit_local_locked(path, CatalogEdit::Create, |_, _| Ok(()))?;
            }
        }
        Self::inspect_location(&path.to_string_lossy(), StorageCredentials::default())
    }

    /// Format version recorded in this database's committed superblock (`1` or `2`).
    pub fn format_version(&self) -> u16 {
        self.root.version
    }

    /// Total on-disk bytes occupied by v2 per-page zone-map indexes across all live tables.
    pub fn page_index_bytes(&self) -> u64 {
        self.catalog
            .tables
            .values()
            .flat_map(|t| &t.stripes)
            .flat_map(|s| &s.columns)
            .fold(0u64, |acc, c| acc.saturating_add(c.page_index_bytes()))
    }

    /// Estimates how much of this snapshot the next rewrite could reclaim.
    pub fn storage_stats(&self) -> GooseStorageStats {
        let mut live_data_bytes = 0_u64;
        let mut stripes = 0_usize;
        for table in self.catalog.tables.values() {
            stripes += table.stripes.len();
            for stripe in &table.stripes {
                for column in &stripe.columns {
                    live_data_bytes = live_data_bytes.saturating_add(column.storage_bytes());
                }
            }
        }
        let catalog_bytes =
            self.chain.compressed_bytes + (self.chain.depth as u64 + 1) * ROOT_BYTES as u64;
        let retained = DATA_START
            .saturating_add(live_data_bytes)
            .saturating_add(catalog_bytes);
        GooseStorageStats {
            generation: self.root.generation,
            file_bytes: self.file_len,
            committed_bytes: self.root.committed_len,
            live_data_bytes,
            catalog_bytes,
            reclaimable_bytes: self.file_len.saturating_sub(retained),
            catalog_delta_depth: self.chain.depth,
            tables: self.catalog.tables.len(),
            stripes,
        }
    }

    /// Lists the live tables and their schemas, ordered by table name.
    pub fn tables(&self) -> Result<Vec<(String, Schema)>, IoError> {
        self.catalog
            .tables
            .values()
            .map(|entry| Ok((entry.name.clone(), entry.schema.clone().into_ir()?)))
            .collect()
    }

    /// Opens a named table or infers its name when the database contains one table.
    pub fn open_table(
        &self,
        name: impl Into<String>,
        table: Option<&str>,
    ) -> Result<GooseTableSource, IoError> {
        let entry = match table {
            Some(table) => self.catalog.tables.get(table).ok_or_else(|| {
                IoError::table_not_found(format!("Goose table '{table}' does not exist"))
            })?,
            None if self.catalog.tables.len() == 1 => self.catalog.tables.values().next().unwrap(),
            None => {
                let names = self
                    .catalog
                    .tables
                    .keys()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    .join(", ");
                exn::bail!(IoError::invalid_sql(if names.is_empty() {
                    "Goose database has no tables".into()
                } else {
                    format!("Select a Goose table explicitly. Available tables: {names}")
                }));
            }
        };
        Ok(GooseTableSource {
            name: name.into(),
            schema: entry.schema.clone().into_ir()?,
            write_options: entry.options.clone(),
            reader: self.reader.clone(),
            credentials: self.credentials.clone(),
            scan: GooseStageScan {
                location: self.location.clone(),
                data_end: self.root.catalog_offset,
                stripes: entry.stripes.clone(),
                pre_pruned: 0,
            },
            scan_metrics: Arc::new(GooseScanCounters::default()),
        })
    }

    /// Creates an empty table in a local database.
    pub fn create_table(
        path: impl AsRef<Path>,
        name: &str,
        schema: &Schema,
    ) -> Result<(), IoError> {
        Self::write_batches(path, name, schema, &[], SinkWriteMode::ErrorIfExists, None)
    }

    /// Drops a local table by publishing a new catalog.
    pub fn drop_table(path: impl AsRef<Path>, name: &str) -> Result<(), IoError> {
        let path = path.as_ref();
        let _lock = lock_sink_target(path)?;
        edit_local_locked(path, CatalogEdit::Drop { table: name }, |_, catalog| {
            remove_table(catalog, name)
        })
    }

    /// Creates or replaces an empty table with persistent write settings.
    pub fn create_table_at_with_options(
        location: &str,
        name: &str,
        schema: &Schema,
        replace: bool,
        credentials: StorageCredentials,
        options: GooseWriteOptions,
    ) -> Result<(), IoError> {
        options.validate_for_schema(schema)?;
        credentials.location_policy().check_write_path(location)?;
        let mut config = crate::sink::SinkConfig::new(location).with_credentials(credentials);
        config.goose_options = Some(options);
        config.format = crate::sink::SinkFormat::Goose;
        config.table_name = Some(name.to_owned());
        config.write_mode = if replace {
            SinkWriteMode::Overwrite
        } else {
            SinkWriteMode::ErrorIfExists
        };
        crate::sink::commit_sink(&config, schema, Vec::new())?;
        Ok(())
    }

    /// Drops a table while preserving all other tables in the same database.
    pub fn drop_table_at(
        location: &str,
        name: &str,
        credentials: StorageCredentials,
    ) -> Result<(), IoError> {
        credentials.location_policy().check_write_path(location)?;
        if is_remote_uri(location) {
            let store = OpenDalObjectStore::from_uri(location, credentials)?;
            publish_remote_edit(
                &store,
                location,
                CatalogEdit::Drop { table: name },
                |_, catalog| remove_table(catalog, name),
            )
        } else {
            Self::drop_table(local_path_from_location(location)?, name)
        }
    }

    /// Appends batches to a local table, creating it if absent.
    ///
    /// When appending to an existing v1 file without an explicit `format_version` override,
    /// new stripes stay v1 so older v1 readers can still read the file.
    pub fn append_batches(
        path: impl AsRef<Path>,
        name: &str,
        schema: &Schema,
        batches: &[RowVector],
    ) -> Result<(), IoError> {
        Self::write_batches(path, name, schema, batches, SinkWriteMode::Append, None)
    }

    /// Appends batches to a local table with explicit write options (for example,
    /// `GooseWriteOptions { format_version: Some(2), .. }` to explicitly upgrade a v1 file to v2).
    pub fn append_batches_with_options(
        path: impl AsRef<Path>,
        name: &str,
        schema: &Schema,
        batches: &[RowVector],
        options: Option<&GooseWriteOptions>,
    ) -> Result<(), IoError> {
        Self::write_batches(path, name, schema, batches, SinkWriteMode::Append, options)
    }

    fn write_batches(
        path: impl AsRef<Path>,
        name: &str,
        schema: &Schema,
        batches: &[RowVector],
        mode: SinkWriteMode,
        override_options: Option<&GooseWriteOptions>,
    ) -> Result<(), IoError> {
        let path = path.as_ref();
        let _lock = lock_sink_target(path)?;
        edit_local_locked_with_version(
            path,
            CatalogEdit::Write { table: name, mode },
            |file, catalog, base_version| {
                let table = catalog.table_mut(name, schema, mode, override_options)?;
                let mut stripe_opts = table.options.prepare(schema)?;
                if let Some(v) = override_options.and_then(|o| o.format_version) {
                    if !(MIN_VERSION..=VERSION).contains(&v) {
                        exn::bail!(IoError::invalid_sql(format!(
                            "Unsupported Goose format_version {v} (supported: {MIN_VERSION}..={VERSION})"
                        )));
                    }
                    stripe_opts.format_version = v;
                } else if table.options.format_version.is_none() && base_version == Some(VERSION_V1)
                {
                    // Preserve v1 compatibility on default append to an existing v1 file.
                    stripe_opts.format_version = VERSION_V1;
                }
                let mut writer = StripeWriter::new(schema, stripe_opts);
                for batch in batches {
                    writer.push(file, table, batch)?;
                }
                writer.flush(file, table)
            },
        )
    }
}

fn remove_table(catalog: &mut CatalogSnapshot, name: &str) -> Result<(), IoError> {
    if catalog.tables.remove(name).is_none() {
        exn::bail!(IoError::table_not_found(format!(
            "Goose table '{name}' does not exist"
        )));
    }
    Ok(())
}

fn edit_local_locked<T>(
    path: &Path,
    change: CatalogEdit<'_>,
    edit: impl FnOnce(&mut crate::local_io::AdmittedFile, &mut CatalogSnapshot) -> Result<T, IoError>,
) -> Result<T, IoError> {
    edit_local_locked_with_version(path, change, |file, catalog, _| edit(file, catalog))
}

fn edit_local_locked_with_version<T>(
    path: &Path,
    change: CatalogEdit<'_>,
    edit: impl FnOnce(
        &mut crate::local_io::AdmittedFile,
        &mut CatalogSnapshot,
        Option<u16>,
    ) -> Result<T, IoError>,
) -> Result<T, IoError> {
    let opened = OpenOptions::new().read(true).write(true).open(path);
    let (file, mut catalog, base, generation, end, staging) = match opened {
        Ok(file) => {
            let len = file.metadata().map_err(io_error)?.len();
            let reader = PreadFile::from_file(Arc::new(file.try_clone().map_err(io_error)?))?;
            let CatalogRead {
                root,
                catalog,
                chain,
                ..
            } = read_local_root(&reader, len)?;
            let generation = root
                .generation
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Goose generation overflow"))?;
            if len != root.committed_len {
                let device = crate::local_io::Device::for_file(&file.metadata().map_err(io_error)?);
                let _truncate = device.acquire(0).map_err(|e| (*e).clone())?;
                file.set_len(root.committed_len).map_err(io_error)?;
                file.sync_data().map_err(io_error)?;
            }
            (
                file,
                catalog,
                Some((root, chain)),
                generation,
                root.committed_len,
                None,
            )
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let (file, staging) = TemporaryDb::create(path)?;
            (
                file,
                CatalogSnapshot::default(),
                None,
                1,
                DATA_START,
                Some(staging),
            )
        }
        Err(e) => return Err(io_error(e).into()),
    };
    let base_version = base.as_ref().map(|(root, _)| root.version);
    let mut file = crate::local_io::AdmittedFile::new(file).map_err(io_error)?;
    file.seek(SeekFrom::Start(end)).map_err(io_error)?;
    let base_stripes = change.base_stripes(&catalog);
    let result = edit(&mut file, &mut catalog, base_version)?;
    let out_version = resolve_committed_version(base_version, &catalog);
    let payload = encode_catalog(&catalog, base, change, base_stripes)?;
    publish_local(&mut file, out_version, generation, &payload)?;
    if let Some(staging) = staging {
        drop(file);
        staging.publish(path)?;
    }
    crate::caching::invalidate_process_cache_version(&path.to_string_lossy());
    Ok(result)
}

fn publish_local(
    file: &mut crate::local_io::AdmittedFile,
    version: u16,
    generation: u64,
    payload: &[u8],
) -> Result<Root, IoError> {
    let root = write_footer(file, version, generation, payload)?;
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
        #[cfg(unix)]
        {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            File::open(parent)
                .and_then(|dir| dir.sync_all())
                .map_err(io_error)?;
        }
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
    let bytes_before = db.file_len;
    let (file, staging) = TemporaryDb::create(path)?;
    file.set_permissions(std::fs::metadata(path).map_err(io_error)?.permissions())
        .map_err(io_error)?;
    let mut file = crate::local_io::AdmittedFile::new(file).map_err(io_error)?;
    file.seek(SeekFrom::Start(DATA_START)).map_err(io_error)?;
    let mut catalog = CatalogSnapshot::default();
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
        let (morsels, _) = src.plan_morsels(None, &[], READ_BATCH_ROWS)?;
        stripes_before += morsels.len();
        let mut stripe_opts = table.options.prepare(&schema)?;
        if table.options.format_version.is_none() && db.root.version == VERSION_V1 {
            stripe_opts.format_version = VERSION_V1;
        }
        let mut writer = StripeWriter::new(&schema, stripe_opts);
        for morsel in &morsels {
            let batch = src.read_stripe(morsel, usize::MAX)?;
            writer.push(&mut file, table, &batch)?;
        }
        writer.flush(&mut file, table)?;
        stripes_after += table.stripes.len();
    }
    let generation = db
        .root
        .generation
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Goose generation overflow"))?;
    let out_version = resolve_committed_version(Some(db.root.version), &catalog);
    let payload = encode_catalog(&catalog, None, CatalogEdit::Create, None)?;
    let root = publish_local(&mut file, out_version, generation, &payload)?;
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct GooseStageScan {
    location: String,
    data_end: u64,
    stripes: Vec<StripeMeta>,
    pre_pruned: usize,
}

/// Observed runtime page-pruning and I/O counters for a `GooseTableSource`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GooseScanMetrics {
    pub total_pages: u64,
    pub pruned_pages: u64,
    pub bytes_read: u64,
}

#[derive(Default)]
struct GooseScanCounters {
    total_pages: AtomicU64,
    pruned_pages: AtomicU64,
    bytes_read: AtomicU64,
}

impl GooseScanCounters {
    fn snapshot(&self) -> GooseScanMetrics {
        GooseScanMetrics {
            total_pages: self.total_pages.load(Ordering::Relaxed),
            pruned_pages: self.pruned_pages.load(Ordering::Relaxed),
            bytes_read: self.bytes_read.load(Ordering::Relaxed),
        }
    }
}

/// Native table scan over a committed local or remote catalog snapshot.
pub struct GooseTableSource {
    name: String,
    schema: Schema,
    scan: GooseStageScan,
    write_options: GooseWriteOptions,
    reader: LocationReader,
    credentials: StorageCredentials,
    scan_metrics: Arc<GooseScanCounters>,
}

#[derive(Debug)]
struct GooseMorsel {
    location: String,
    stripe_id: u64,
    num_rows: usize,
    schema: Arc<Schema>,
    columns: Vec<ColumnChunkMeta>,
    predicates: Vec<(usize, Vec<EarlyPredicate>)>,
    projection: Vec<usize>,
    output_schema: Arc<Schema>,
}

impl CustomMorsel for GooseMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn estimated_rows(&self) -> usize {
        self.num_rows
    }
    fn estimated_storage_bytes(&self) -> Option<u64> {
        Some(
            self.columns
                .iter()
                .map(ColumnChunkMeta::storage_bytes)
                .sum(),
        )
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.location)
    }
    fn locality_sub_id(&self) -> u64 {
        self.stripe_id
    }
}

impl GooseTableSource {
    /// The settings persisted for future appends and compaction.
    pub fn write_options(&self) -> &GooseWriteOptions {
        &self.write_options
    }

    /// Cumulative page-pruning and bytes-read counters observed during scans on this source.
    pub fn scan_metrics(&self) -> GooseScanMetrics {
        self.scan_metrics.snapshot()
    }

    pub(crate) fn from_stage(
        name: &str,
        schema: &Schema,
        scan: GooseStageScan,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        let (reader, len) = LocationReader::open(&scan.location, credentials.clone())?;
        if len.is_some_and(|len| scan.data_end > len) {
            exn::bail!(IoError::data_corruption(
                "Goose stage exceeds database length"
            ));
        }
        for stripe in &scan.stripes {
            stripe.validate(schema, scan.data_end)?;
        }
        Ok(Self {
            name: name.to_owned(),
            schema: schema.clone(),
            write_options: GooseWriteOptions::default(),
            scan,
            reader,
            credentials,
            scan_metrics: Arc::new(GooseScanCounters::default()),
        })
    }

    fn prune(&self, stripe: &StripeMeta, filters: &[Expr]) -> Result<bool, IoError> {
        if filters.is_empty() {
            return Ok(false);
        }
        let stats = stripe
            .columns
            .iter()
            .map(|col| col.stats().map(Some))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(can_prune_with_filters(filters, &self.schema, &stats))
    }

    fn read_stripe(
        &self,
        morsel: &IoMorsel,
        max_window_bytes: usize,
    ) -> Result<RowVector, IoError> {
        let gm = morsel
            .downcast_custom::<GooseMorsel>()
            .ok_or_else(|| IoError::data_corruption("Expected a Goose morsel"))?;
        if gm.columns.iter().any(|c| c.paged.is_some()) {
            let mut batches = Vec::new();
            self.read_v2_stripe_streaming(gm, READ_BATCH_ROWS, max_window_bytes, &mut |b| {
                batches.push(b);
                Ok(true)
            })?;
            return if batches.is_empty() {
                Ok(RowVector::empty(gm.output_schema.clone()))
            } else if batches.len() == 1 {
                Ok(batches.pop().unwrap())
            } else {
                RowVector::concat(gm.output_schema.clone(), &batches).map_err(IoError::from_vector)
            };
        }
        let morsel = gm;
        if morsel.location != self.scan.location {
            exn::bail!(IoError::data_corruption(
                "Goose morsel belongs to another database"
            ));
        }
        let mut selection = None;
        let count = morsel.columns.len();
        let mut decoded = vec![None; count];
        let mut charged = 0;
        for (index, predicates) in &morsel.predicates {
            let mut part =
                self.decode_columns(morsel, &[*index], max_window_bytes, &mut charged)?;
            let vector = part.pop().expect("one requested column");
            let active = crate::parquet_decoder::eval_early_predicates(
                predicates,
                &vector,
                selection.as_ref(),
            )?;
            if active.active_count() == 0 {
                return Ok(RowVector::empty(morsel.output_schema.clone()));
            }
            selection = Some(active);
            decoded[*index] = Some(vector);
        }
        let rest: Vec<_> = (0..count).filter(|&i| decoded[i].is_none()).collect();
        let vectors = self.decode_columns(morsel, &rest, max_window_bytes, &mut charged)?;
        for (idx, value) in rest.into_iter().zip(vectors) {
            decoded[idx] = Some(value);
        }
        let cols = morsel
            .projection
            .iter()
            .map(|&i| decoded[i].as_ref().expect("decoded column").clone())
            .collect();
        let mut batch =
            RowVector::new_with_rows(morsel.output_schema.clone(), cols, morsel.num_rows)
                .map_err(IoError::from_vector)?;
        batch.selection = selection;
        Ok(batch)
    }

    fn read_v2_stripe_streaming(
        &self,
        morsel: &GooseMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
    ) -> Result<(), IoError> {
        if morsel.location != self.scan.location {
            exn::bail!(IoError::data_corruption(
                "Goose morsel belongs to another database"
            ));
        }
        let col_count = morsel.columns.len();
        if col_count == 0 {
            if morsel.num_rows > 0 {
                let batch = RowVector::new_with_rows(
                    morsel.output_schema.clone(),
                    Vec::new(),
                    morsel.num_rows,
                )
                .map_err(IoError::from_vector)?;
                crate::table_source::emit_window(batch, batch_size.max(1), on_batch)?;
            }
            return Ok(());
        }

        // Helper to charge memory window and global ScanByteBudget per column right before decode,
        // so hidden filter columns that eliminate all rows never charge payload columns.
        let budget = ScanByteBudget::current();
        let mut charged = 0usize;
        let charge_col = |chunk: &ColumnChunkMeta, charged: &mut usize| -> Result<(), IoError> {
            let need = usize::try_from(chunk.effective_bytes())
                .ok()
                .ok_or_else(|| IoError::overflow("Goose v2 column exceeds addressable size"))?;
            if need > max_window_bytes.saturating_sub(*charged) {
                exn::bail!(IoError::new(
                    ErrorCode::MemoryLimitExceeded,
                    "Goose stripe exceeds scan memory window"
                ));
            }
            budget.charge(need)?;
            *charged += need;
            Ok(())
        };

        // If any column in this stripe is legacy v1, decode those columns upfront and slice per
        // page.
        let mut legacy_cols: Vec<Option<Arc<goose_vector::Vector>>> = vec![None; col_count];
        let v1_indices: Vec<usize> = (0..col_count)
            .filter(|&i| morsel.columns[i].paged.is_none())
            .collect();
        if !v1_indices.is_empty() {
            let vecs = self.decode_columns(morsel, &v1_indices, max_window_bytes, &mut charged)?;
            for (idx, v) in v1_indices.into_iter().zip(vecs) {
                legacy_cols[idx] = Some(v);
            }
        }

        // Load per-column metadata (PageIndex + optional Dict / FSST / ZstdDict) for v2 columns.
        // For unfiltered scans or small/single-page columns, read `[data_offset .. page_index_end]`
        // in ONE single contiguous I/O call (halving remote GETs and local pread syscalls).
        struct V2ColMeta {
            index: PageIndex,
            dict: Option<Arc<goose_vector::Vector>>,
            fsst: Option<Box<FsstTable>>,
            decomp: V2PageDecompressor,
            narrow_decimal_i64: bool,
            prefetched_data: Option<Bytes>,
        }
        let mut col_metas: Vec<Option<V2ColMeta>> = (0..col_count).map(|_| None).collect();
        let mut meta_ranges: Vec<(u64, usize)> = Vec::new();
        // kind: 0=page_index, 1=dict, 2=fsst, 3=zstd_dict, 4=whole_contiguous_column
        let mut meta_slots: Vec<(usize, u8, Option<BlockSpan>)> = Vec::new();
        let pred_col_set: Vec<bool> = {
            let mut s = vec![false; col_count];
            for &(ci, _) in &morsel.predicates {
                s[ci] = true;
            }
            s
        };
        let is_unfiltered = morsel.predicates.is_empty();
        // Only load metadata upfront for predicate columns (or all columns if unfiltered).
        // Payload columns on filtered scans defer even metadata reads until rows survive!
        for (i, chunk) in morsel.columns.iter().enumerate() {
            let Some(p) = &chunk.paged else {
                continue;
            };
            if !is_unfiltered && !pred_col_set[i] {
                continue;
            }
            let contiguous_end = p.page_index.offset + u64::from(p.page_index.compressed_len);
            let contiguous_len = contiguous_end.saturating_sub(p.data_offset);
            let can_coalesce_whole =
                contiguous_len == p.storage_bytes() && (is_unfiltered || p.page_count == 1);
            if can_coalesce_whole {
                meta_ranges.push((p.data_offset, contiguous_len as usize));
                meta_slots.push((i, 4, None));
            } else {
                meta_ranges.push((p.page_index.offset, p.page_index.compressed_len as usize));
                meta_slots.push((i, 0, Some(p.page_index.clone())));
                if let Some(d) = &p.dict {
                    meta_ranges.push((d.offset, d.compressed_len as usize));
                    meta_slots.push((i, 1, Some(d.clone())));
                }
                if let Some(f) = &p.fsst {
                    meta_ranges.push((f.offset, f.compressed_len as usize));
                    meta_slots.push((i, 2, Some(f.clone())));
                }
                if let Some(z) = &p.zstd_dict {
                    meta_ranges.push((z.offset, z.compressed_len as usize));
                    meta_slots.push((i, 3, Some(z.clone())));
                }
            }
        }
        let (meta_bytes, meta_read_bytes) = self
            .reader
            .read_ranges_coalesced(&self.scan.location, &meta_ranges)?;
        self.scan_metrics
            .bytes_read
            .fetch_add(meta_read_bytes, Ordering::Relaxed);

        let mut raw_idx: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_dict: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_fsst: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_zdict: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_data: Vec<Option<Bytes>> = vec![None; col_count];
        for ((col_i, kind, span), bytes) in meta_slots.into_iter().zip(meta_bytes) {
            if kind == 4 {
                let p = morsel.columns[col_i].paged.as_ref().unwrap();
                let base = p.data_offset;
                let slice_span = |s: &BlockSpan| -> Result<Bytes, IoError> {
                    let rel = (s.offset - base) as usize;
                    let sub = bytes.slice(rel..rel + s.compressed_len as usize);
                    s.verify(&sub)?;
                    Ok(sub)
                };
                raw_data[col_i] = Some(bytes.slice(0..p.data_len as usize));
                raw_idx[col_i] = Some(slice_span(&p.page_index)?);
                if let Some(d) = &p.dict {
                    raw_dict[col_i] = Some(slice_span(d)?);
                }
                if let Some(f) = &p.fsst {
                    raw_fsst[col_i] = Some(slice_span(f)?);
                }
                if let Some(z) = &p.zstd_dict {
                    raw_zdict[col_i] = Some(slice_span(z)?);
                }
            } else {
                span.as_ref().unwrap().verify(&bytes)?;
                match kind {
                    0 => raw_idx[col_i] = Some(bytes),
                    1 => raw_dict[col_i] = Some(bytes),
                    2 => raw_fsst[col_i] = Some(bytes),
                    3 => raw_zdict[col_i] = Some(bytes),
                    _ => {}
                }
            }
        }

        let mut page_count = 0usize;
        for (i, chunk) in morsel.columns.iter().enumerate() {
            if raw_idx[i].is_none() {
                continue;
            }
            if let Some(p) = &chunk.paged {
                let field = morsel.schema.field(i);
                let idx_bytes = raw_idx[i].as_ref().unwrap();
                let index = PageIndex::decode(idx_bytes, p.page_count, p.data_len)?;
                if page_count == 0 {
                    page_count = index.pages.len();
                } else if index.pages.len() != page_count {
                    exn::bail!(IoError::data_corruption(
                        "Mismatched Goose v2 page counts across columns"
                    ));
                }
                let dict = match &raw_dict[i] {
                    Some(b) => Some(decode_dict_vector(
                        b,
                        &field.data_type,
                        p.narrow_decimal_i64,
                    )?),
                    None => None,
                };
                let fsst = match &raw_fsst[i] {
                    Some(b) => Some(Box::new(FsstTable::deserialize(b)?)),
                    None => None,
                };
                let decomp = V2PageDecompressor::new(raw_zdict[i].as_deref())?;
                col_metas[i] = Some(V2ColMeta {
                    index,
                    dict,
                    fsst,
                    decomp,
                    narrow_decimal_i64: p.narrow_decimal_i64,
                    prefetched_data: raw_data[i].take(),
                });
            }
        }
        if page_count == 0 {
            return Ok(());
        }
        self.scan_metrics
            .total_pages
            .fetch_add(page_count as u64, Ordering::Relaxed);

        // Compute page row starts for legacy v1 slicing if mixed.
        let sample_meta = col_metas
            .iter()
            .flatten()
            .next()
            .expect("at least one loaded v2 column");
        let mut page_row_starts = Vec::with_capacity(page_count);
        let mut row_cursor = 0usize;
        for p in &sample_meta.index.pages {
            page_row_starts.push((row_cursor, p.num_rows as usize));
            row_cursor += p.num_rows as usize;
        }
        if row_cursor != morsel.num_rows {
            exn::bail!(IoError::data_corruption(
                "Goose v2 page row counts do not sum to stripe num_rows"
            ));
        }

        // Step 1: Per-page zone-map pruning across all predicate columns BEFORE reading data.
        let mut surviving_pages: Vec<usize> = Vec::with_capacity(page_count);
        for p_idx in 0..page_count {
            let mut pruned = false;
            for (col_idx, preds) in &morsel.predicates {
                if let Some(meta) = &col_metas[*col_idx] {
                    if page_pruned_by_predicates(&meta.index.pages[p_idx], preds) {
                        pruned = true;
                        break;
                    }
                }
            }
            if !pruned {
                surviving_pages.push(p_idx);
            }
        }
        let zm_pruned = (page_count - surviving_pages.len()) as u64;
        if zm_pruned > 0 {
            self.scan_metrics
                .pruned_pages
                .fetch_add(zm_pruned, Ordering::Relaxed);
        }
        if surviving_pages.is_empty() {
            return Ok(());
        }

        let mut scratch = PageDecodeScratch::new();
        let projected_set: Vec<bool> = {
            let mut s = vec![false; col_count];
            for &p in &morsel.projection {
                s[p] = true;
            }
            s
        };

        // Fast Path A: Unfiltered full scan — single coalesced read per column, stream page by
        // page.
        if is_unfiltered {
            for (i, chunk) in morsel.columns.iter().enumerate() {
                if chunk.paged.is_some() {
                    charge_col(chunk, &mut charged)?;
                }
                let _ = i;
            }
            let mut col_data: Vec<Option<Bytes>> = vec![None; col_count];
            let mut data_ranges: Vec<(u64, usize)> = Vec::new();
            let mut data_cols: Vec<usize> = Vec::new();
            for (i, chunk) in morsel.columns.iter().enumerate() {
                if let Some(meta) = &mut col_metas[i] {
                    if let Some(pre) = meta.prefetched_data.take() {
                        col_data[i] = Some(pre);
                    } else if let Some(p) = &chunk.paged {
                        data_ranges.push((p.data_offset, p.data_len as usize));
                        data_cols.push(i);
                    }
                }
            }
            if !data_ranges.is_empty() {
                let (chunks, read_bytes) = self
                    .reader
                    .read_ranges_coalesced(&self.scan.location, &data_ranges)?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(read_bytes, Ordering::Relaxed);
                for (i, bytes) in data_cols.into_iter().zip(chunks) {
                    col_data[i] = Some(bytes);
                }
            }

            for p_idx in 0..page_count {
                let (row_start, p_rows) = page_row_starts[p_idx];
                let mut page_vecs: Vec<Option<Arc<goose_vector::Vector>>> = vec![None; col_count];
                for i in 0..col_count {
                    if let Some(meta) = &mut col_metas[i] {
                        let entry = &meta.index.pages[p_idx];
                        let buf = col_data[i].as_ref().unwrap();
                        let s = entry.rel_offset as usize;
                        let e = s + entry.compressed_len as usize;
                        let slice = &buf[s..e];
                        if crc32fast::hash(slice) != entry.crc32 {
                            exn::bail!(IoError::data_corruption("Invalid Goose v2 page checksum"));
                        }
                        let raw = meta.decomp.decompress(
                            slice,
                            entry.uncompressed_len as usize,
                            entry.codec,
                        )?;
                        let vec = decode_v2_page(
                            raw,
                            entry,
                            morsel.schema.field(i),
                            meta.narrow_decimal_i64,
                            meta.dict.as_ref(),
                            meta.fsst.as_deref(),
                            &mut scratch,
                        )?;
                        let field = morsel.schema.field(i);
                        if !field.nullable
                            && vec.may_have_nulls()
                            && (0..p_rows).any(|r| vec.is_null(r))
                        {
                            exn::bail!(IoError::data_corruption(
                                "Invalid null in a nonnullable Goose column"
                            ));
                        }
                        page_vecs[i] = Some(Arc::new(vec));
                    } else {
                        let full = legacy_cols[i].as_ref().unwrap();
                        page_vecs[i] = Some(Arc::new(full.slice(row_start, p_rows)));
                    }
                }
                let cols = morsel
                    .projection
                    .iter()
                    .map(|&i| page_vecs[i].as_ref().unwrap().clone())
                    .collect();
                let batch = RowVector::new_with_rows(morsel.output_schema.clone(), cols, p_rows)
                    .map_err(IoError::from_vector)?;
                if !crate::table_source::emit_window(batch, batch_size.max(1), on_batch)? {
                    return Ok(());
                }
            }
            return Ok(());
        }

        // Fast Path B: Filtered scan with page-level late materialization & FSST/Dict pushdown.
        type ActiveV2Page = (
            usize,
            Option<goose_vector::SelectivityVector>,
            Vec<Option<Arc<goose_vector::Vector>>>,
        );
        let mut active_pages: Vec<ActiveV2Page> = surviving_pages
            .into_iter()
            .map(|p_idx| (p_idx, None, vec![None; col_count]))
            .collect();

        let mut evaluated_col = vec![false; col_count];
        for (col_idx, preds) in &morsel.predicates {
            evaluated_col[*col_idx] = true;
            if active_pages.is_empty() {
                return Ok(());
            }
            if morsel.columns[*col_idx].paged.is_some() {
                charge_col(&morsel.columns[*col_idx], &mut charged)?;
            }
            if let Some(meta) = &mut col_metas[*col_idx] {
                let paged_meta = morsel.columns[*col_idx].paged.as_ref().unwrap();
                let dict_mask = match &meta.dict {
                    Some(dv) => precompute_dict_pred_mask(dv, preds)?,
                    None => None,
                };
                let page_bytes: Vec<Bytes> = if let Some(pre) = &meta.prefetched_data {
                    active_pages
                        .iter()
                        .map(|(p_idx, _, _)| {
                            let e = &meta.index.pages[*p_idx];
                            let s = e.rel_offset as usize;
                            pre.slice(s..s + e.compressed_len as usize)
                        })
                        .collect()
                } else {
                    let ranges: Vec<(u64, usize)> = active_pages
                        .iter()
                        .map(|(p_idx, _, _)| {
                            let e = &meta.index.pages[*p_idx];
                            (
                                paged_meta.data_offset + u64::from(e.rel_offset),
                                e.compressed_len as usize,
                            )
                        })
                        .collect();
                    let (bytes, read_bytes) = self
                        .reader
                        .read_ranges_coalesced(&self.scan.location, &ranges)?;
                    self.scan_metrics
                        .bytes_read
                        .fetch_add(read_bytes, Ordering::Relaxed);
                    bytes
                };

                let field = morsel.schema.field(*col_idx);
                let need_out = projected_set[*col_idx];
                let mut next_active = Vec::with_capacity(active_pages.len());
                for ((p_idx, cur_sel, mut decoded_cols), bytes) in
                    active_pages.into_iter().zip(page_bytes)
                {
                    let entry = &meta.index.pages[p_idx];
                    if crc32fast::hash(&bytes) != entry.crc32 {
                        exn::bail!(IoError::data_corruption("Invalid Goose v2 page checksum"));
                    }
                    let raw = meta.decomp.decompress(
                        &bytes,
                        entry.uncompressed_len as usize,
                        entry.codec,
                    )?;
                    let (sel, opt_vec) = eval_v2_page_predicates(
                        raw,
                        entry,
                        field,
                        meta.narrow_decimal_i64,
                        meta.dict.as_ref(),
                        dict_mask.as_deref(),
                        meta.fsst.as_deref(),
                        preds,
                        cur_sel.as_ref(),
                        need_out,
                        &mut scratch,
                    )?;
                    if sel.active_count() > 0 {
                        if let Some(v) = opt_vec {
                            decoded_cols[*col_idx] = Some(Arc::new(v));
                        }
                        next_active.push((p_idx, Some(sel), decoded_cols));
                    }
                }
                active_pages = next_active;
            } else {
                let full = legacy_cols[*col_idx].as_ref().unwrap();
                let need_out = projected_set[*col_idx];
                let mut next_active = Vec::with_capacity(active_pages.len());
                for (p_idx, cur_sel, mut decoded_cols) in active_pages {
                    let (row_start, p_rows) = page_row_starts[p_idx];
                    let sub = full.slice(row_start, p_rows);
                    let sel = crate::parquet_decoder::eval_early_predicates(
                        preds,
                        &sub,
                        cur_sel.as_ref(),
                    )?;
                    if sel.active_count() > 0 {
                        if need_out {
                            decoded_cols[*col_idx] = Some(Arc::new(sub));
                        }
                        next_active.push((p_idx, Some(sel), decoded_cols));
                    }
                }
                active_pages = next_active;
            }
        }

        if active_pages.is_empty() {
            return Ok(());
        }

        // Late materialization: load metadata + surviving pages for remaining projected columns!
        let payload_cols: Vec<usize> = (0..col_count)
            .filter(|&i| projected_set[i] && !evaluated_col[i])
            .collect();
        let mut p_meta_ranges: Vec<(u64, usize)> = Vec::new();
        let mut p_meta_slots: Vec<(usize, u8, BlockSpan)> = Vec::new();
        for &col_idx in &payload_cols {
            let chunk = &morsel.columns[col_idx];
            if let Some(p) = &chunk.paged {
                charge_col(chunk, &mut charged)?;
                if col_metas[col_idx].is_none() {
                    p_meta_ranges.push((p.page_index.offset, p.page_index.compressed_len as usize));
                    p_meta_slots.push((col_idx, 0, p.page_index.clone()));
                    if let Some(d) = &p.dict {
                        p_meta_ranges.push((d.offset, d.compressed_len as usize));
                        p_meta_slots.push((col_idx, 1, d.clone()));
                    }
                    if let Some(f) = &p.fsst {
                        p_meta_ranges.push((f.offset, f.compressed_len as usize));
                        p_meta_slots.push((col_idx, 2, f.clone()));
                    }
                    if let Some(z) = &p.zstd_dict {
                        p_meta_ranges.push((z.offset, z.compressed_len as usize));
                        p_meta_slots.push((col_idx, 3, z.clone()));
                    }
                }
            }
        }
        if !p_meta_ranges.is_empty() {
            let (p_bytes, read_b) = self
                .reader
                .read_ranges_coalesced(&self.scan.location, &p_meta_ranges)?;
            self.scan_metrics
                .bytes_read
                .fetch_add(read_b, Ordering::Relaxed);
            for ((col_i, kind, span), bytes) in p_meta_slots.into_iter().zip(p_bytes) {
                span.verify(&bytes)?;
                match kind {
                    0 => raw_idx[col_i] = Some(bytes),
                    1 => raw_dict[col_i] = Some(bytes),
                    2 => raw_fsst[col_i] = Some(bytes),
                    3 => raw_zdict[col_i] = Some(bytes),
                    _ => {}
                }
            }
            for &col_idx in &payload_cols {
                if col_metas[col_idx].is_none() {
                    if let Some(p) = &morsel.columns[col_idx].paged {
                        let field = morsel.schema.field(col_idx);
                        let index = PageIndex::decode(
                            raw_idx[col_idx].as_ref().unwrap(),
                            p.page_count,
                            p.data_len,
                        )?;
                        let dict = match &raw_dict[col_idx] {
                            Some(b) => Some(decode_dict_vector(
                                b,
                                &field.data_type,
                                p.narrow_decimal_i64,
                            )?),
                            None => None,
                        };
                        let fsst = match &raw_fsst[col_idx] {
                            Some(b) => Some(Box::new(FsstTable::deserialize(b)?)),
                            None => None,
                        };
                        let decomp = V2PageDecompressor::new(raw_zdict[col_idx].as_deref())?;
                        col_metas[col_idx] = Some(V2ColMeta {
                            index,
                            dict,
                            fsst,
                            decomp,
                            narrow_decimal_i64: p.narrow_decimal_i64,
                            prefetched_data: None,
                        });
                    }
                }
            }
        }

        // Read compressed bytes for each payload column in one coalesced request, then decode and
        // emit one 4K page at a time to keep peak decoded memory bounded and cache-hot.
        let mut payload_raw: Vec<Option<Vec<Bytes>>> = vec![None; col_count];
        for &col_idx in &payload_cols {
            if let Some(meta) = &col_metas[col_idx] {
                let paged_meta = morsel.columns[col_idx].paged.as_ref().unwrap();
                let ranges: Vec<(u64, usize)> = active_pages
                    .iter()
                    .map(|(p_idx, _, _)| {
                        let e = &meta.index.pages[*p_idx];
                        (
                            paged_meta.data_offset + u64::from(e.rel_offset),
                            e.compressed_len as usize,
                        )
                    })
                    .collect();
                let (page_bytes, read_bytes) = self
                    .reader
                    .read_ranges_coalesced(&self.scan.location, &ranges)?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(read_bytes, Ordering::Relaxed);
                payload_raw[col_idx] = Some(page_bytes);
            }
        }

        // Decode payload columns one page at a time, compacting and coalescing sparse filtered
        // pages up to `batch_size` so downstream joins/aggs receive full dense batches instead of
        // many tiny per-page batches.
        let target_batch_rows = batch_size.clamp(1, READ_BATCH_ROWS);
        let mut pending: Vec<RowVector> = Vec::new();
        let mut pending_rows = 0usize;
        let flush_pending = |pending: &mut Vec<RowVector>,
                             pending_rows: &mut usize,
                             on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>|
         -> Result<bool, IoError> {
            if pending.is_empty() {
                return Ok(true);
            }
            let combined = if pending.len() == 1 {
                pending.pop().unwrap()
            } else {
                let b = RowVector::concat(morsel.output_schema.clone(), pending)
                    .map_err(IoError::from_vector)?;
                pending.clear();
                b
            };
            *pending_rows = 0;
            crate::table_source::emit_window(combined, batch_size.max(1), on_batch)
        };

        for (slot, (p_idx, sel, mut decoded_cols)) in active_pages.into_iter().enumerate() {
            let (row_start, p_rows) = page_row_starts[p_idx];
            for &col_idx in &payload_cols {
                if let Some(meta) = &mut col_metas[col_idx] {
                    let entry = &meta.index.pages[p_idx];
                    let bytes = &payload_raw[col_idx].as_ref().unwrap()[slot];
                    if crc32fast::hash(bytes) != entry.crc32 {
                        exn::bail!(IoError::data_corruption("Invalid Goose v2 page checksum"));
                    }
                    let raw = meta.decomp.decompress(
                        bytes,
                        entry.uncompressed_len as usize,
                        entry.codec,
                    )?;
                    let field = morsel.schema.field(col_idx);
                    let vec = decode_v2_page(
                        raw,
                        entry,
                        field,
                        meta.narrow_decimal_i64,
                        meta.dict.as_ref(),
                        meta.fsst.as_deref(),
                        &mut scratch,
                    )?;
                    if !field.nullable
                        && vec.may_have_nulls()
                        && (0..entry.num_rows as usize).any(|r| vec.is_null(r))
                    {
                        exn::bail!(IoError::data_corruption(
                            "Invalid null in a nonnullable Goose column"
                        ));
                    }
                    decoded_cols[col_idx] = Some(Arc::new(vec));
                } else {
                    let full = legacy_cols[col_idx].as_ref().unwrap();
                    decoded_cols[col_idx] = Some(Arc::new(full.slice(row_start, p_rows)));
                }
            }
            let cols = morsel
                .projection
                .iter()
                .map(|&i| decoded_cols[i].as_ref().expect("decoded column").clone())
                .collect();
            let mut batch = RowVector::new_with_rows(morsel.output_schema.clone(), cols, p_rows)
                .map_err(IoError::from_vector)?;
            if let Some(s) = sel {
                if s.active_count() < p_rows {
                    batch.selection = Some(s);
                    batch = batch.compact();
                }
            }
            if batch.num_rows > 0 {
                if pending.is_empty() && batch.num_rows >= target_batch_rows {
                    if !crate::table_source::emit_window(batch, batch_size.max(1), on_batch)? {
                        return Ok(());
                    }
                } else {
                    pending_rows += batch.num_rows;
                    pending.push(batch);
                    if pending_rows >= target_batch_rows
                        && !flush_pending(&mut pending, &mut pending_rows, on_batch)?
                    {
                        return Ok(());
                    }
                }
            }
        }
        flush_pending(&mut pending, &mut pending_rows, on_batch)?;
        Ok(())
    }

    fn decode_columns(
        &self,
        morsel: &GooseMorsel,
        indices: &[usize],
        max_window_bytes: usize,
        charged: &mut usize,
    ) -> Result<Vec<Arc<goose_vector::Vector>>, IoError> {
        let total = indices
            .iter()
            .map(|&i| &morsel.columns[i])
            .try_fold(0usize, |total, chunk| {
                usize::try_from(chunk.effective_bytes())
                    .ok()
                    .and_then(|len| total.checked_add(len))
            })
            .ok_or_else(|| IoError::overflow("Goose stripe exceeds addressable size"))?;
        if total > max_window_bytes.saturating_sub(*charged) {
            exn::bail!(IoError::new(
                goose_ir::ErrorCode::MemoryLimitExceeded,
                "Goose stripe exceeds scan memory window"
            ));
        }
        let budget = ScanByteBudget::current();
        budget.charge(total)?;
        *charged += total;
        let pread = match &self.reader {
            LocationReader::Local(file) => Some(file.as_ref()),
            LocationReader::Remote(_) => None,
        };
        let direct = |chunk: &ColumnChunkMeta| {
            pread.filter(|_| {
                chunk.codec == ColumnCodec::Uncompressed && chunk.encoding == ColumnEncoding::Frame
            })
        };
        let spans: Vec<_> = indices
            .iter()
            .map(|&i| &morsel.columns[i])
            .filter(|chunk| direct(chunk).is_none())
            .flat_map(|chunk| chunk.blocks.iter().cloned())
            .collect();
        let mut compressed = self.reader.blocks(&self.scan.location, &spans)?.into_iter();
        let mut cols = Vec::with_capacity(indices.len());
        for &idx in indices {
            let field = morsel.schema.field(idx);
            let chunk = &morsel.columns[idx];
            let slab = chunk.read_payload(direct(chunk), &mut compressed)?;
            let vector = if chunk.encoding == ColumnEncoding::Frame {
                // Validate external frame structure and values after verifying block checksums.
                let mut one =
                    GooseFrame::mount_slab(slab.freeze()).map_err(IoError::from_vector)?;
                if one.num_rows != morsel.num_rows
                    || one.selection.is_some()
                    || one.schema.len() != 1
                    || one.schema.field(0).name != field.name
                    || one.schema.field(0).data_type != field.data_type
                    || one.schema.field(0).nullable != field.nullable
                {
                    exn::bail!(IoError::data_corruption(
                        "Goose column frame does not match its catalog"
                    ));
                }
                // Limit the actual decoded footprint, including constant and dictionary vectors.
                let extra = one
                    .decoded_bytes()
                    .saturating_sub(chunk.effective_bytes() as usize);
                *charged = charged
                    .checked_add(extra)
                    .filter(|&bytes| bytes <= max_window_bytes)
                    .ok_or_else(|| {
                        IoError::invalid_sql("Goose stripe exceeds scan memory window")
                    })?;
                budget.charge(extra)?;
                one.columns.remove(0)
            } else {
                Arc::new(chunk.encoding.decode_physical(
                    slab.as_slice(),
                    &field.data_type,
                    morsel.num_rows,
                    chunk.logical_bytes as usize,
                )?)
            };
            if !field.nullable
                && vector.may_have_nulls()
                && (0..morsel.num_rows).any(|row| vector.is_null(row))
            {
                exn::bail!(IoError::data_corruption(
                    "Invalid null in a nonnullable Goose column"
                ));
            }
            cols.push(vector);
        }
        Ok(cols)
    }

    fn column_ndv(
        &self,
        index: usize,
        include_null: bool,
    ) -> Option<goose_ir::stats::Estimate<u64>> {
        use goose_ir::stats::Estimate;
        use goose_ir::stats::Provenance;
        use goose_ir::ScalarValue;

        let integer = |v: &ScalarValue| match v {
            ScalarValue::Date32(n) => Some(i128::from(*n)),
            _ => v.as_integer(),
        };
        let mut total_rows = 0u64;
        let mut lo = i128::MAX;
        let mut hi = i128::MIN;
        let mut all_ranges = true;
        let mut single_value: Option<ScalarValue> = None;
        let mut same_value = true;
        let mut distinct_sum = Some(0u64);
        let mut largest_group = 0u64;
        let mut previous_max: Option<ScalarValue> = None;
        let mut shared_endpoints = Some(0u64);
        let mut proven_null = false;
        let mut has_null = false;

        for stripe in &self.scan.stripes {
            let rows = stripe.num_rows;
            total_rows = total_rows.saturating_add(rows);
            if rows == 0 {
                continue;
            }
            let col = stripe.columns.get(index)?;
            let st = col.stats().ok()?;
            has_null |= st.null_count != Some(0);
            proven_null |= st.null_count.is_some_and(|n| n > 0);
            if st.null_count == Some(rows) {
                continue;
            }
            if let Some((l, h)) = st
                .min
                .as_ref()
                .and_then(integer)
                .zip(st.max.as_ref().and_then(integer))
            {
                lo = lo.min(l);
                hi = hi.max(h);
            } else {
                all_ranges = false;
            }
            let constant = st.min.as_ref().filter(|v| {
                !matches!(v, ScalarValue::Float32(_) | ScalarValue::Float64(_))
                    && st.max.as_ref() == Some(*v)
            });
            if let Some(val) = constant {
                if let Some(prev) = &single_value {
                    same_value &= prev == val;
                } else {
                    single_value = Some(val.clone());
                }
            } else {
                same_value = false;
            }
            let count = constant.map(|_| 1u64).or(col.distinct_count);
            shared_endpoints = shared_endpoints.and_then(|shared| {
                let low = st.min.as_ref()?;
                let high = st.max.as_ref()?;
                if low.data_type().is_float() {
                    return None;
                }
                let last = previous_max.replace(high.clone());
                match last.as_ref().map(|v| low.sql_partial_cmp(v)) {
                    None | Some(Some(std::cmp::Ordering::Greater)) => Some(shared),
                    Some(Some(std::cmp::Ordering::Equal)) if integer(low).is_some() => {
                        shared.checked_add(1)
                    }
                    _ => None,
                }
            });
            largest_group = largest_group.max(count.unwrap_or(0));
            distinct_sum = distinct_sum
                .zip(count)
                .map(|(sum, n)| sum.saturating_add(n));
        }

        let span = all_ranges
            .then(|| crate::stats::integer_domain_span(lo, hi))
            .flatten();
        let estimate = if same_value {
            u64::from(single_value.is_some())
        } else {
            span.into_iter().chain(distinct_sum).min()?
        };
        let point = distinct_sum
            .filter(|_| largest_group > 0 && !same_value)
            .map(|sum| {
                shared_endpoints.map_or(largest_group, |n| sum.saturating_sub(n).max(largest_group))
            });
        let limit = estimate
            .saturating_add(u64::from(include_null && has_null))
            .min(total_rows);
        if same_value {
            return Some(Estimate::Exact {
                value: limit,
                source: Provenance::NativeCatalog,
            });
        }
        match point {
            Some(value) => Some(Estimate::Capped {
                point: value
                    .saturating_add(u64::from(include_null && proven_null))
                    .min(limit),
                point_source: Provenance::Distribution,
                limit,
                limit_source: Provenance::NativeCatalog,
            }),
            None => Some(Estimate::Upper {
                limit,
                source: Provenance::NativeCatalog,
            }),
        }
    }
}

impl TableSource for GooseTableSource {
    fn prefers_cache_affinity(&self) -> bool {
        true
    }

    fn host_page_cache(&self) -> bool {
        matches!(self.reader, LocationReader::Local(_))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_scan_input_bytes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        let cols: Vec<usize> = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.len()).collect());
        let mut bytes = 0u64;
        for stripe in &self.scan.stripes {
            if !filters.is_empty() && self.prune(stripe, filters).unwrap_or(false) {
                continue;
            }
            for &idx in &cols {
                if let Some(col) = stripe.columns.get(idx) {
                    bytes = bytes.saturating_add(col.storage_bytes());
                }
            }
        }
        Some(bytes)
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        Some(
            self.scan
                .stripes
                .iter()
                .fold(0u64, |total, stripe| total.saturating_add(stripe.num_rows)),
        )
    }

    fn integer_bounds(&self, name: &str) -> Option<(i128, i128)> {
        let stats = self.column_stats(name)?;
        Some((
            stats.min_value?.as_integer()?,
            stats.max_value?.as_integer()?,
        ))
    }

    fn replayable_integer_bounds(&self, split: &IoMorsel, output: usize) -> Option<(i64, i64)> {
        if !matches!(self.reader, LocationReader::Local(_)) {
            return None;
        }
        let gm = split.downcast_custom::<GooseMorsel>()?;
        if !gm.predicates.is_empty() {
            return None;
        }
        let col_idx = *gm.projection.get(output)?;
        let field = gm.schema.fields.get(col_idx)?;
        if !matches!(
            field.data_type,
            goose_ir::DataType::Int32 | goose_ir::DataType::Int64
        ) {
            return None;
        }
        let chunk = gm.columns.get(col_idx)?;
        let st = chunk.stats().ok()?;
        if st.null_count != Some(0) {
            return None;
        }
        let lo = i64::try_from(st.min?.as_integer()?).ok()?;
        let hi = i64::try_from(st.max?.as_integer()?).ok()?;
        (lo <= hi).then_some((lo, hi))
    }

    fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
        self.schema.fields.get(index)?;
        self.scan.stripes.iter().try_fold(0u64, |bytes, stripe| {
            let logical = stripe.columns.get(index)?.logical_bytes;
            Some(bytes.saturating_add(logical))
        })
    }

    fn column_stats(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
        let index = self.schema.index_of(name)?;
        let mut stats = crate::stats::planning_stats(
            self.scan
                .stripes
                .iter()
                .map(|stripe| Some((stripe.num_rows, stripe.columns.get(index)?.stats().ok()?))),
        )?;
        stats.distinct_count = self.distinct_estimate(name);
        Some(stats)
    }

    fn distinct_estimate(&self, name: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        let index = self.schema.index_of(name)?;
        self.column_ndv(index, true)
    }

    fn equi_join_distinct_estimate(&self, name: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        let index = self.schema.index_of(name)?;
        self.column_ndv(index, false)
    }

    fn estimated_equality_rows(&self, name: &str, value: &goose_ir::ScalarValue) -> Option<f64> {
        let index = self.schema.index_of(name)?;
        if value.is_null()
            || value.data_type().is_float()
            || self.schema.field(index).data_type != value.data_type()
        {
            return None;
        }
        let mut selected = 0.0f64;
        for stripe in &self.scan.stripes {
            let col = stripe.columns.get(index)?;
            let st = col.stats().ok()?;
            let rows = stripe.num_rows.checked_sub(st.null_count?)?;
            if rows == 0 {
                continue;
            }
            let (lo, hi) = (st.min.as_ref()?, st.max.as_ref()?);
            if !value.sql_partial_cmp(lo)?.is_lt() && !value.sql_partial_cmp(hi)?.is_gt() {
                let ndv = if lo == hi { 1 } else { col.distinct_count? };
                selected += rows as f64 / ndv.max(1) as f64;
            }
        }
        Some(selected)
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(
            self.scan
                .stripes
                .iter()
                .flat_map(|s| &s.columns)
                .fold(0u64, |total, col| total.saturating_add(col.storage_bytes())),
        )
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        Some(goose_ir::stats::Estimate::Exact {
            value: self
                .scan
                .stripes
                .iter()
                .fold(0u64, |total, stripe| total.saturating_add(stripe.num_rows)),
            source: goose_ir::stats::Provenance::NativeCatalog,
        })
    }

    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn storage_credentials_wire(&self) -> Vec<WireGrantEntry> {
        self.credentials.to_wire_entries()
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> Result<Option<Vec<u8>>, IoError> {
        let mut scan = self.scan.clone();
        scan.stripes.clear();
        for stripe in &self.scan.stripes {
            if self.prune(stripe, filters)? {
                scan.pre_pruned += 1;
            } else {
                scan.stripes.push(stripe.clone());
            }
        }
        let payload = IoStageScanPayload::Goose(scan);
        Ok(Some(encode_io_stage_scan(
            &payload,
            &[],
            self.credentials.location_policy().http,
        )?))
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_with_runtime_filters(projection, filters, &[], _morsel_size)
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        crate::parquet_reader::parquet_supports_exact_filter(&self.schema, expr)
    }
    fn supports_exact_runtime_filter(&self, filter: &RuntimeFilter) -> bool {
        crate::parquet_reader::parquet_supports_exact_runtime_filter(&self.schema, filter)
    }
    fn supports_unprojected_filters(&self) -> bool {
        true
    }

    fn plan_morsels_with_runtime_filters(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        _morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut combined = filters.to_vec();
        combined.extend(
            runtime_filters
                .iter()
                .map(|rf| rf.to_zone_map_expr_for_schema(&self.schema)),
        );
        let eligible: Vec<_> = filters
            .iter()
            .filter(|expr| self.supports_exact_filter(expr))
            .cloned()
            .collect();
        let mut predicates = crate::parquet_reader::collect_table_early_predicates(
            &self.schema,
            runtime_filters,
            &eligible,
        );
        let projection = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.len()).collect());
        let fields = projection
            .iter()
            .map(|&i| {
                self.schema
                    .fields
                    .get(i)
                    .cloned()
                    .ok_or_else(|| IoError::invalid_sql("Invalid Goose scan projection"))
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let output_schema = Arc::new(Schema::new(fields));
        let mut needed = projection.clone();
        needed.extend(predicates.iter().map(|(idx, _)| *idx));
        needed.sort_unstable();
        needed.dedup();
        let local = |i: &usize| needed.binary_search(i).expect("planned column");
        let projection = projection.iter().map(local).collect::<Vec<_>>();
        for (i, _) in &mut predicates {
            *i = local(i);
        }
        let schema = Arc::new(Schema::new(
            needed
                .iter()
                .map(|&i| self.schema.field(i).clone())
                .collect(),
        ));
        let mut morsels = Vec::new();
        let mut stats = ScanPlanStats {
            total_files: self.scan.stripes.len().saturating_add(self.scan.pre_pruned),
            pruned_files: self.scan.pre_pruned,
            ..Default::default()
        };
        for stripe in &self.scan.stripes {
            if self.prune(stripe, &combined)? {
                stats.pruned_files += 1;
                if let Some(p_cnt) = stripe
                    .columns
                    .iter()
                    .find_map(|c| c.paged.as_ref().map(|p| u64::from(p.page_count)))
                {
                    self.scan_metrics
                        .total_pages
                        .fetch_add(p_cnt, Ordering::Relaxed);
                    self.scan_metrics
                        .pruned_pages
                        .fetch_add(p_cnt, Ordering::Relaxed);
                }
                continue;
            }
            let columns: Vec<_> = needed.iter().map(|&i| stripe.columns[i].clone()).collect();
            for col in &columns {
                stats.bytes_scanned = stats.bytes_scanned.saturating_add(col.storage_bytes());
            }
            morsels.push(IoMorsel::custom(GooseMorsel {
                location: self.scan.location.clone(),
                stripe_id: stripe.stripe_id,
                num_rows: stripe.num_rows as usize,
                schema: schema.clone(),
                columns,
                predicates: predicates.clone(),
                projection: projection.clone(),
                output_schema: output_schema.clone(),
            }));
        }
        stats.total_row_groups = stats.total_files;
        stats.pruned_row_groups = stats.pruned_files;
        Ok((morsels, stats))
    }

    fn read_morsel(&self, morsel: &IoMorsel, batch_size: usize) -> Result<Vec<RowVector>, IoError> {
        crate::table_source::collect_morsel(self, morsel, batch_size)
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
    ) -> Result<(), IoError> {
        let gm = morsel
            .downcast_custom::<GooseMorsel>()
            .ok_or_else(|| IoError::data_corruption("Expected a Goose morsel"))?;
        if gm.columns.iter().any(|c| c.paged.is_some()) {
            return self.read_v2_stripe_streaming(gm, batch_size, max_window_bytes, on_batch);
        }
        let batch = self.read_stripe(morsel, max_window_bytes)?;
        if batch.num_rows > 0 {
            crate::table_source::emit_window(batch, batch_size.max(1), on_batch)?;
        }
        Ok(())
    }
}

pub(crate) struct GooseFragment<W> {
    out: W,
    table: GooseTableEntry,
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
            table: GooseTableEntry::new(FRAGMENT_TABLE, schema, options.clone()),
            stripes: StripeWriter::new(schema, stripe_options),
            rows: 0,
        })
    }

    pub(crate) fn write_batch(&mut self, batch: &RowVector) -> Result<(), IoError> {
        self.stripes.push(&mut self.out, &mut self.table, batch)?;
        self.rows += batch.active_rows() as u64;
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<(W, u64, u64), IoError> {
        self.stripes.flush(&mut self.out, &mut self.table)?;
        let mut catalog = CatalogSnapshot::default();
        catalog.tables.insert(FRAGMENT_TABLE.into(), self.table);
        let out_version = resolve_committed_version(None, &catalog);
        let payload = encode_catalog(&catalog, None, CatalogEdit::Create, None)?;
        let root = write_footer(&mut self.out, out_version, 1, &payload)?;
        write_slot(&mut self.out, root)?;
        self.out.flush().map_err(io_error)?;
        Ok((self.out, self.rows, root.committed_len))
    }
}

fn append_fragment(
    out: &mut (impl Seek + Write),
    table: &mut GooseTableEntry,
    schema: &Schema,
    reader: &LocationReader,
    key: &str,
    len: Option<u64>,
) -> Result<(), IoError> {
    let CatalogRead { mut catalog, .. } = reader.root(key, len)?;
    let fragment = catalog
        .tables
        .remove(FRAGMENT_TABLE)
        .filter(|_| catalog.tables.is_empty())
        .ok_or_else(|| IoError::data_corruption("Expected one table in Goose fragment"))?;
    if !fragment.schema.into_ir()?.same_layout(schema) {
        exn::bail!(IoError::type_mismatch(
            "Goose fragment schema does not match target"
        ));
    }
    for mut stripe in fragment.stripes {
        for col in &mut stripe.columns {
            if let Some(paged) = &mut col.paged {
                let data_bytes =
                    reader.read_range(key, paged.data_offset, paged.data_len as usize)?;
                paged.data_offset = out.stream_position().map_err(io_error)?;
                out.write_all(&data_bytes).map_err(io_error)?;
                let mut copy_span = |span: &mut BlockSpan| -> Result<(), IoError> {
                    let bytes =
                        reader.read_range(key, span.offset, span.compressed_len as usize)?;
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
            } else {
                let chunks = reader.blocks(key, &col.blocks)?;
                for (block, bytes) in col.blocks.iter_mut().zip(chunks) {
                    block.verify(&bytes)?;
                    block.offset = out.stream_position().map_err(io_error)?;
                    out.write_all(&bytes).map_err(io_error)?;
                }
            }
        }
        table.push_stripe(stripe)?;
    }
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
    // The sink dispatcher already holds the target lock.
    edit_local_locked(
        path,
        CatalogEdit::Write { table: name, mode },
        |out, catalog| {
            let table = catalog.table_mut(name, schema, mode, Some(options))?;
            for fragment in fragments {
                let (reader, len) = LocationReader::open_local(&fragment.staged_path)?;
                append_fragment(out, table, schema, &reader, "", len)?;
            }
            Ok(())
        },
    )
}

fn edit_remote(
    existing: Option<Bytes>,
    change: CatalogEdit<'_>,
    edit: impl FnOnce(&mut Cursor<Vec<u8>>, &mut CatalogSnapshot) -> Result<(), IoError>,
) -> Result<Vec<u8>, IoError> {
    let (mut out, mut catalog, base, generation) = if let Some(data) = existing {
        let len = data.len() as u64;
        let CatalogRead {
            root,
            catalog,
            chain,
            ..
        } = read_committed_catalog(len, root_from_tail(&data, len), |offset, size| {
            let start = usize::try_from(offset)
                .map_err(|_| IoError::data_corruption("Goose catalog offset is too large"))?;
            let end = start
                .checked_add(size)
                .filter(|&end| end <= data.len())
                .ok_or_else(|| IoError::data_corruption("Goose catalog range is outside object"))?;
            Ok(data.slice(start..end))
        })?;
        let mut out = Cursor::new(data[..root.committed_len as usize].to_vec());
        out.set_position(root.committed_len);
        let generation = root
            .generation
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Goose generation overflow"))?;
        (out, catalog, Some((root, chain)), generation)
    } else {
        let mut out = Cursor::new(Vec::new());
        out.set_position(DATA_START);
        (out, CatalogSnapshot::default(), None, 1)
    };
    let base_version = base.as_ref().map(|(root, _)| root.version);
    let base_stripes = change.base_stripes(&catalog);
    edit(&mut out, &mut catalog)?;
    let out_version = resolve_committed_version(base_version, &catalog);
    let payload = encode_catalog(&catalog, base, change, base_stripes)?;
    let root = write_footer(&mut out, out_version, generation, &payload)?;
    write_slot(&mut out, root)?;
    Ok(out.into_inner())
}

fn publish_remote_edit(
    store: &OpenDalObjectStore,
    key: &str,
    change: CatalogEdit<'_>,
    edit: impl FnOnce(&mut Cursor<Vec<u8>>, &mut CatalogSnapshot) -> Result<(), IoError>,
) -> Result<(), IoError> {
    let etag = block_on_io(store.write_etag(key))?;
    let old = etag
        .as_ref()
        .map(|tag| block_on_io(store.read_if_match(key, tag)))
        .transpose()?;
    let data = edit_remote(old, change, edit)?;
    match etag {
        Some(tag) => block_on_io(store.write_if_match(key, &tag, data)),
        None => block_on_io(store.write_if_not_exists(key, data)),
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
    let result = publish_remote_edit(
        &store,
        key,
        CatalogEdit::Write { table: name, mode },
        |out, catalog| {
            let table = catalog.table_mut(name, schema, mode, Some(options))?;
            for fragment in fragments {
                let uri = fragment.remote_uri.as_deref().ok_or_else(|| {
                    IoError::data_corruption("Missing remote Goose fragment location")
                })?;
                append_fragment(out, table, schema, &reader, uri, None)?;
            }
            Ok(())
        },
    );
    for uri in fragments
        .iter()
        .filter_map(|part| part.remote_uri.as_deref())
    {
        let _ = crate::object_store::block_on_cleanup_io(store.delete_object(uri));
    }
    result
}

#[cfg(test)]
mod tests;
