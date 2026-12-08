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
use std::collections::HashMap;
use std::fs::File;
use std::fs::OpenOptions;
use std::io::Cursor;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::io::{self};
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;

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
use crate::pread::ColumnChunkSlice;
use crate::prefetch::MorselPrefetchHub;
use crate::prefetch::ObjectStoreScanMode;
use crate::prefetch::ObjectStoreScanOptions;
use crate::prefetch::PrefetchMorselTicket;
use crate::prefetch::RgPrefetchPlan;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;
use crate::sink::SinkWriteMode;
use crate::stage_scan::encode_io_stage_scan;
use crate::stage_scan::IoStageScanPayload;
use crate::stats::can_prune_with_filters;
use crate::IoError;
use crate::OpenDalObjectStore;
use crate::PreadFile;

mod catalog;
mod catalog_generated;
mod codec;
mod encoding;
mod fsst;
mod paged;
mod schema;
mod stripe;

use catalog::compress_catalog_payload;
use catalog::encode_delta_fb;
use catalog::encode_snapshot_fb;
use catalog::read_catalog;
use catalog::CatalogChain;
use catalog::CatalogRead;
use catalog::CatalogView;
use catalog::DeltaMutation;
use catalog::MergedColumnSummary;
use catalog::OwnedCatalog;
use catalog::OwnedTableEntry;
use catalog::StripeRun;
use catalog::VerifiedSegment;
use catalog::CATALOG_CODEC_LZ4;
use catalog::CATALOG_CODEC_NONE;
use codec::CodecChoice;
use codec::ColumnCodec;
use encoding::ColumnEncoding;
use encoding::EncodingChoice;
use fsst::FsstTable;
use paged::decode_dict_vector;
use paged::decode_sub_block_raw;
use paged::decode_v2_page;
use paged::decode_v2_page_selected;
use paged::decode_v2_plain_bytes_owned;
use paged::decode_v2_sub_blocks;
use paged::eval_v2_page_predicates;
use paged::page_pruned_by_predicates;
use paged::precompute_dict_pred_mask;
use paged::PageCodec;
use paged::PageDecodeScratch;
use paged::PageEncoding;
use paged::PageIndex;
use paged::PagedColumnMeta;
use paged::V2PageDecompressor;
use paged::V2StripeDecomp;
use schema::TableHll;
use stripe::BlockSpan;
use stripe::ColumnChunkMeta;
use stripe::ColumnLayout;
use stripe::DistinctCount;
use stripe::StripeDeltaCollector;
use stripe::StripeMeta;
use stripe::StripeOptions;
use stripe::StripeSizing;
use stripe::StripeWriter;
use stripe::READ_BATCH_ROWS;

const MAGIC: &[u8; 8] = b"GOOSEDB1";
pub(super) const VERSION: u16 = 1;
/// Reserved incompatible feature bit for future out-of-line large-value blob regions
/// (`StripeBatch.blob_spans`, e.g. single values `> 256 KiB`). Not yet emitted by this writer;
/// older readers will reject files setting this bit cleanly instead of misreading page bytes.
#[expect(
    dead_code,
    reason = "reserved v1 incompat feature bit for future out-of-line blobs"
)]
pub(super) const INCOMPAT_FEATURE_OUT_OF_LINE_BLOBS: u64 = 1 << 0;
/// Incompatible feature bits understood by this reader.
///
/// Format evolution rule: any future catalog field, layout variant, or physical encoding
/// change that alters how existing bytes are interpreted MUST allocate a bit here and set
/// it in `Root::incompat_features`, so older readers fail explicitly instead of misreading.
pub(super) const SUPPORTED_INCOMPAT_FEATURES: u64 = 0;
/// Read-only-compatible feature bits understood by this writer.
/// Unknown bits allow read-only queries to succeed while rejecting writes/appends/drops.
pub(super) const SUPPORTED_RO_COMPAT_FEATURES: u64 = 0;
const ROOT_BYTES: usize = 80;
// Successive commits alternate between the two publication slots at the start of the file.
const ROOT_SLOTS: usize = 2;
const DATA_START: u64 = (ROOT_SLOTS * ROOT_BYTES) as u64;
const MAX_CATALOG_BYTES: usize = 64 << 20;
const REMOTE_TAIL_BYTES: u64 = 65_536;
/// Opens of a local file that grows while it is read. Each retry follows a commit that landed
/// between taking the file length and reading the root slots.
const LOCAL_OPEN_ATTEMPTS: usize = 4;
const FRAGMENT_TABLE: &str = "data";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Root {
    version: u16,
    catalog_codec: u8,
    incompat_features: u64,
    ro_compat_features: u64,
    generation: u64,
    committed_len: u64,
    catalog_offset: u64,
    compressed_len: u64,
    uncompressed_len: u64,
    catalog_crc32: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum RootDecode {
    Valid(Root),
    Unsupported(String),
    Invalid,
}

/// Byte offsets in an 80-byte v1 root. The little-endian CRC covers all bytes preceding it.
/// The header starts with the magic so readers can identify the format from the front;
/// the footer ends with it so a tail read can identify a complete commit.
///
/// Layout:
/// - HEADER (80 B): `magic[0..8]`, `version[8..10]`, `catalog_codec[10]`, `reserved[11..16]`,
///   `incompat_features[16..24]`, `ro_compat_features[24..32]`, `fields[32..76]`, `crc[76..80]`
/// - FOOTER (80 B): `fields[0..44]`, `incompat_features[44..52]`, `ro_compat_features[52..60]`,
///   `version[60..62]`, `catalog_codec[62]`, `reserved[63..68]`, `crc[68..72]`, `magic[72..80]`
#[derive(Clone, Copy)]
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
// Five consecutive u64 fields are followed by the catalog checksum.
// Each version slot stores `version: u16`, `catalog_codec: u8`, and 5 reserved zero bytes.
const ROOT_FIELD_BYTES: usize = 5 * size_of::<u64>();
const VERSION_SLOT_BYTES: usize = 8;

impl Root {
    fn decode_checked(bytes: &[u8; ROOT_BYTES], layout: RootLayout, actual_len: u64) -> RootDecode {
        let field = layout.fields;
        let u64_at = |i| u64::from_le_bytes(bytes[i..i + size_of::<u64>()].try_into().unwrap());
        let u32_at = |i| u32::from_le_bytes(bytes[i..i + size_of::<u32>()].try_into().unwrap());
        // Verify magic and CRC first: a torn or unwritten slot fails here and may fall back.
        if &bytes[layout.magic..layout.magic + MAGIC.len()] != MAGIC
            || crc32fast::hash(&bytes[..layout.crc]) != u32_at(layout.crc)
        {
            return RootDecode::Invalid;
        }
        // CRC is valid: any unknown version, non-zero reserved byte, unknown catalog codec, or
        // unknown incompatible feature flag must fail explicitly and NEVER roll back.
        let version = u16::from_le_bytes(
            bytes[layout.version..layout.version + 2]
                .try_into()
                .unwrap(),
        );
        if version != VERSION {
            return RootDecode::Unsupported(format!(
                "Unsupported Goose format version {version} (supported: {VERSION})"
            ));
        }
        let catalog_codec = bytes[layout.version + 2];
        if !matches!(catalog_codec, CATALOG_CODEC_NONE | CATALOG_CODEC_LZ4) {
            return RootDecode::Unsupported(format!(
                "Unsupported Goose catalog codec {catalog_codec}"
            ));
        }
        if bytes[layout.version + 3..layout.version + VERSION_SLOT_BYTES]
            .iter()
            .any(|&b| b != 0)
        {
            return RootDecode::Unsupported(
                "Unsupported Goose root header: non-zero reserved bytes".to_owned(),
            );
        }
        let incompat_features = u64_at(layout.features);
        let ro_compat_features = u64_at(layout.features + size_of::<u64>());
        let unknown_incompat = incompat_features & !SUPPORTED_INCOMPAT_FEATURES;
        if unknown_incompat != 0 {
            return RootDecode::Unsupported(format!(
                "Unsupported Goose incompatible feature flags 0x{unknown_incompat:016x}"
            ));
        }
        let [generation, committed_len, catalog_offset, compressed_len, uncompressed_len] =
            std::array::from_fn(|i| u64_at(field + i * size_of::<u64>()));
        let root = Self {
            version,
            catalog_codec,
            incompat_features,
            ro_compat_features,
            generation,
            committed_len,
            catalog_offset,
            compressed_len,
            uncompressed_len,
            catalog_crc32: u32_at(field + ROOT_FIELD_BYTES),
        };
        let uncomp_ok =
            root.uncompressed_len > 0 && root.uncompressed_len <= MAX_CATALOG_BYTES as u64;
        let max_compressed = if uncomp_ok {
            match root.catalog_codec {
                CATALOG_CODEC_NONE => root.uncompressed_len,
                CATALOG_CODEC_LZ4 => {
                    lz4_flex::block::get_maximum_output_size(root.uncompressed_len as usize) as u64
                }
                _ => 0,
            }
        } else {
            0
        };
        let valid = root.generation > 0
            && root.committed_len >= DATA_START + ROOT_BYTES as u64
            && root.committed_len <= actual_len
            && root.catalog_offset >= DATA_START
            && uncomp_ok
            && root.compressed_len > 0
            && root.compressed_len <= max_compressed
            && root
                .catalog_offset
                .checked_add(root.compressed_len)
                .and_then(|v| v.checked_add(ROOT_BYTES as u64))
                == Some(root.committed_len);
        if valid {
            RootDecode::Valid(root)
        } else {
            // Magic and root CRC32 both passed, so this root was genuinely written rather than
            // torn/uninitialized; bounds mismatch (e.g. truncated file) MUST be fatal, never fall
            // back.
            RootDecode::Unsupported("Corrupted or truncated Goose root bounds".into())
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
        bytes[layout.features..layout.features + 8]
            .copy_from_slice(&self.incompat_features.to_le_bytes());
        bytes[layout.features + 8..layout.features + 16]
            .copy_from_slice(&self.ro_compat_features.to_le_bytes());
        bytes[layout.magic..layout.magic + MAGIC.len()].copy_from_slice(MAGIC);
        bytes[layout.version..layout.version + 2].copy_from_slice(&self.version.to_le_bytes());
        bytes[layout.version + 2] = self.catalog_codec;
        let crc = crc32fast::hash(&bytes[..layout.crc]);
        bytes[layout.crc..layout.crc + size_of::<u32>()].copy_from_slice(&crc.to_le_bytes());
        bytes
    }

    fn slot(self) -> u64 {
        (self.generation - 1) % ROOT_SLOTS as u64 * ROOT_BYTES as u64
    }
}

// CatalogSnapshot and GooseTableEntry have been replaced by zero-copy FlatBuffers
// `catalog::CatalogView` (read path) and `catalog::OwnedCatalog` (write path).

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

    pub(super) fn is_default(&self) -> bool {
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
        RootDecode::Valid(_) => RootDecode::Unsupported(
            "Goose tail footer committed_len does not match file length".into(),
        ),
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
            .map_or(RootDecode::Invalid, |bytes| {
                Root::decode_checked(bytes, FOOTER, len)
            });
        match decoded {
            RootDecode::Valid(r) if r == root => {}
            RootDecode::Unsupported(msg) => {
                exn::bail!(IoError::data_corruption(msg));
            }
            _ => {
                exn::bail!(IoError::data_corruption("Invalid Goose committed footer"));
            }
        }
        read_catalog(root, len, |segment| {
            read(segment.offset, segment.compressed_len as usize)
        })
    }

    if let RootDecode::Unsupported(msg) = latest_decode {
        exn::bail!(IoError::data_corruption(msg));
    }
    // Only an invalid root-slot CRC may fall back to another root slot. Once a root slot's own
    // CRC passes, `publish_local` has already `sync_data`'d its catalog & footer; any subsequent
    // footer/catalog CRC, bounds, decompression, or verification error is fatal and MUST NOT
    // silently roll back to an older generation (which would risk truncating newer data on append).
    if let RootDecode::Valid(root) = latest_decode {
        return read_checked(root, len, &mut read);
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
            RootDecode::Valid(root) if root.slot() == offset => {
                candidates.push(root);
            }
            RootDecode::Valid(_) => {
                exn::bail!(IoError::data_corruption(
                    "Goose root placed in wrong header slot"
                ));
            }
            RootDecode::Unsupported(msg) => {
                exn::bail!(IoError::data_corruption(msg));
            }
            RootDecode::Invalid => {}
        }
    }
    candidates.sort_by_key(|root| std::cmp::Reverse(root.generation));
    if let Some(root) = candidates.into_iter().next() {
        return read_checked(root, len, &mut read);
    }
    exn::bail!(IoError::data_corruption(
        "No valid committed Goose superblock"
    ))
}

fn check_ro_compat_writable(root: Root) -> Result<(), IoError> {
    let unknown = root.ro_compat_features & !SUPPORTED_RO_COMPAT_FEATURES;
    if unknown != 0 {
        exn::bail!(IoError::invalid_sql(format!(
            "Cannot modify Goose file: unsupported read-only-compatible feature flags 0x{unknown:016x}"
        )));
    }
    Ok(())
}

fn write_footer(
    out: &mut (impl Seek + Write),
    generation: u64,
    fb_bytes: &[u8],
) -> Result<Root, IoError> {
    let catalog_offset = out.stream_position().map_err(io_error)?;
    if fb_bytes.len() > MAX_CATALOG_BYTES {
        exn::bail!(IoError::overflow("Goose catalog exceeds 64 MiB"));
    }
    let (payload, catalog_codec) = compress_catalog_payload(fb_bytes);
    let committed_len = catalog_offset
        .checked_add(payload.len() as u64 + ROOT_BYTES as u64)
        .ok_or_else(|| IoError::overflow("Goose file length overflow"))?;
    let root = Root {
        version: VERSION,
        catalog_codec,
        incompat_features: SUPPORTED_INCOMPAT_FEATURES,
        ro_compat_features: SUPPORTED_RO_COMPAT_FEATURES,
        generation,
        committed_len,
        catalog_offset,
        compressed_len: payload.len() as u64,
        uncompressed_len: fb_bytes.len() as u64,
        catalog_crc32: crc32fast::hash(&payload),
    };
    out.write_all(&payload).map_err(io_error)?;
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

    /// Reads multiple byte ranges, coalescing ranges separated by <= `max_gap_bytes` into single
    /// I/O calls.
    fn read_ranges_coalesced_with_gap(
        &self,
        key: &str,
        ranges: &[(u64, usize)],
        max_gap_bytes: u64,
    ) -> Result<(Vec<Bytes>, u64), IoError> {
        const COALESCE_MAX_RUN_BYTES: u64 = 16 << 20;
        if ranges.is_empty() {
            return Ok((Vec::new(), 0));
        }
        match self {
            Self::Local(file) => {
                // Sort range indices by file offset and coalesce gaps <= `max_gap_bytes` (up to
                // 16 MiB) into a single `pread`, minimizing syscalls without over-reading across
                // sub-stripe morsels when `max_gap_bytes == 0`.
                let mut order: Vec<usize> = (0..ranges.len()).collect();
                order.sort_by_key(|&idx| (ranges[idx].0, ranges[idx].1));
                let mut out = vec![Bytes::new(); ranges.len()];
                let mut total_bytes = 0u64;
                let mut i = 0usize;
                while i < order.len() {
                    let first = ranges[order[i]];
                    let run_start = first.0;
                    let mut run_end = run_start.saturating_add(first.1 as u64);
                    let mut j = i + 1;
                    while j < order.len() {
                        let (off, len) = ranges[order[j]];
                        let next_end = run_end.max(off.saturating_add(len as u64));
                        if off <= run_end.saturating_add(max_gap_bytes)
                            && next_end.saturating_sub(run_start) <= COALESCE_MAX_RUN_BYTES
                        {
                            run_end = next_end;
                            j += 1;
                        } else {
                            break;
                        }
                    }
                    let run_len = (run_end - run_start) as usize;
                    let chunk = if run_len == 0 {
                        Bytes::new()
                    } else {
                        total_bytes += run_len as u64;
                        file.read_column_chunk(run_start, run_len)?.data().clone()
                    };
                    for &orig_idx in &order[i..j] {
                        let (off, len) = ranges[orig_idx];
                        let rel = (off - run_start) as usize;
                        out[orig_idx] = chunk.slice(rel..rel + len);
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
                    max_gap_bytes: max_gap_bytes as usize,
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
    catalog: Arc<CatalogView>,
    chain: CatalogChain,
    file_len: u64,
}

impl From<CatalogRead> for ParsedCatalog {
    fn from(read: CatalogRead) -> Self {
        Self {
            root: read.root,
            catalog: read.catalog,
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
    catalog: Arc<CatalogView>,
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
        let Some(len) = len else {
            return Self::inspect_reader(location.to_owned(), reader, None, credentials);
        };
        let path = std::fs::canonicalize(local_path_from_location(location)?).map_err(io_error)?;
        Self::inspect_local(&path, reader, len, credentials)
    }

    /// Reads the committed catalog of a local file that a concurrent writer may extend. A writer
    /// syncs its data and footer before it publishes the root slot, so a root pointing past the
    /// length this reader observed belongs to a newer commit, and reopening the file reads it.
    /// A file whose length is unchanged fails immediately.
    fn inspect_local(
        path: &Path,
        mut reader: LocationReader,
        mut len: u64,
        credentials: StorageCredentials,
    ) -> Result<Self, IoError> {
        let location = path.to_string_lossy().into_owned();
        let mut attempts = 1;
        loop {
            match Self::inspect_reader(location.clone(), reader, Some(len), credentials.clone()) {
                Err(_)
                    if attempts < LOCAL_OPEN_ATTEMPTS
                        && std::fs::metadata(path).is_ok_and(|m| m.len() != len) =>
                {
                    attempts += 1;
                    let (next, next_len) = LocationReader::open_local(path)?;
                    reader = next;
                    len = next_len.ok_or_else(|| IoError::internal("Missing Goose file size"))?;
                }
                result => return result,
            }
        }
    }

    /// Opens an existing database backed by an explicit [`ObjectStore`] and reads its committed
    /// table catalog.
    pub fn inspect_with_store(
        location: &str,
        store: Arc<dyn ObjectStore>,
    ) -> Result<Self, IoError> {
        Self::inspect_reader(
            location.to_owned(),
            LocationReader::Remote(store),
            None,
            StorageCredentials::default(),
        )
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
                create_empty_local_locked(path)?;
            }
        }
        Self::inspect_location(&path.to_string_lossy(), StorageCredentials::default())
    }

    /// Format version recorded in this database's committed superblock (`1`).
    pub fn format_version(&self) -> u16 {
        self.root.version
    }

    /// Uncompressed FlatBuffers catalog bytes across the active catalog segment chain.
    pub fn catalog_uncompressed_bytes(&self) -> u64 {
        self.chain.uncompressed_bytes
    }

    /// On-disk (compressed or inline) catalog bytes across the active catalog segment chain.
    pub fn catalog_compressed_bytes(&self) -> u64 {
        self.chain.compressed_bytes
    }

    /// Total on-disk bytes occupied by `PGI1` per-page zone-map indexes across all live tables.
    pub fn page_index_bytes(&self) -> u64 {
        let mut total = 0u64;
        for name in self.catalog.tables.keys() {
            if let Some(tv) = self.catalog.table(name) {
                for s_idx in 0..tv.num_stripes() {
                    if let Ok(sv) = tv.stripe(s_idx) {
                        for c_idx in 0..sv.num_columns() {
                            if let Ok(cv) = sv.column(c_idx) {
                                total = total.saturating_add(cv.page_index_bytes());
                            }
                        }
                    }
                }
            }
        }
        total
    }

    /// Estimates how much of this snapshot the next rewrite could reclaim.
    pub fn storage_stats(&self) -> GooseStorageStats {
        let mut live_data_bytes = 0_u64;
        let mut stripes = 0_usize;
        for table in self.catalog.tables.values() {
            stripes += table.total_stripes;
            live_data_bytes = live_data_bytes.saturating_add(table.total_storage_bytes);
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
        Ok(self
            .catalog
            .tables
            .values()
            .map(|entry| (entry.name.clone(), entry.ir_schema.as_ref().clone()))
            .collect())
    }

    /// Returns the declared sort keys for `table`, resolved to column names.
    pub fn table_sort_keys(&self, table: &str) -> Option<Vec<GooseSortKey>> {
        let entry = self.catalog.tables.get(table)?;
        Some(
            entry
                .sort_keys
                .iter()
                .filter_map(|sk| {
                    let field = entry.schema.fields.iter().find(|f| f.id == sk.field_id)?;
                    Some(GooseSortKey {
                        column: field.name.clone(),
                        descending: sk.descending,
                        nulls_first: sk.nulls_first,
                    })
                })
                .collect(),
        )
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
        let col_count = entry.ir_schema.len();
        Ok(GooseTableSource {
            name: name.into(),
            table_name: entry.name.clone(),
            location: self.location.clone(),
            data_end: self.root.catalog_offset,
            pre_pruned: 0,
            schema: entry.ir_schema.as_ref().clone(),
            catalog: self.catalog.clone(),
            write_options: entry.options.clone(),
            scan_options: ObjectStoreScanOptions::default(),
            reader: self.reader.clone(),
            credentials: self.credentials.clone(),
            scan_metrics: Arc::new(GooseScanCounters::default()),
            stats_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            ndv_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            sorted_bounds_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            scratch_pool: std::sync::Mutex::new(Vec::new()),
        })
    }

    /// Creates an empty table in a local database.
    pub fn create_table(
        path: impl AsRef<Path>,
        name: &str,
        schema: &Schema,
    ) -> Result<(), IoError> {
        Self::write_batches(path, name, schema, &[], SinkWriteMode::ErrorIfExists)
    }

    /// Drops a local table by publishing a new catalog.
    pub fn drop_table(path: impl AsRef<Path>, name: &str) -> Result<(), IoError> {
        let path = path.as_ref();
        let _lock = lock_sink_target(path)?;
        drop_table_local_locked(path, name)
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
            publish_remote_drop(&store, location, name)
        } else {
            Self::drop_table(local_path_from_location(location)?, name)
        }
    }

    /// Appends batches to a local table, creating it if absent.
    pub fn append_batches(
        path: impl AsRef<Path>,
        name: &str,
        schema: &Schema,
        batches: &[RowVector],
    ) -> Result<(), IoError> {
        Self::write_batches(path, name, schema, batches, SinkWriteMode::Append)
    }

    fn write_batches(
        path: impl AsRef<Path>,
        name: &str,
        schema: &Schema,
        batches: &[RowVector],
        mode: SinkWriteMode,
    ) -> Result<(), IoError> {
        let path = path.as_ref();
        let _lock = lock_sink_target(path)?;
        write_table_local_locked(path, name, schema, mode, None, |file, target| {
            let mut writer = StripeWriter::new(schema, target.prepare_options(schema)?);
            for batch in batches {
                target.push_batch(file, &mut writer, batch)?;
            }
            target.flush_writer(file, &mut writer)
        })
    }
}

enum WriteTarget<'a> {
    Owned(&'a mut OwnedTableEntry),
    Delta {
        options: GooseWriteOptions,
        collector: &'a mut StripeDeltaCollector,
    },
}

impl WriteTarget<'_> {
    fn prepare_options(&self, schema: &Schema) -> Result<StripeOptions, IoError> {
        match self {
            Self::Owned(t) => t.options.prepare(schema),
            Self::Delta { options, .. } => options.prepare(schema),
        }
    }

    fn push_batch(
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

    fn flush_writer(
        &mut self,
        file: &mut (impl Seek + Write),
        writer: &mut StripeWriter,
    ) -> Result<(), IoError> {
        match self {
            Self::Owned(t) => writer.flush_to_table(file, t),
            Self::Delta { collector, .. } => writer.flush_to_delta(file, collector),
        }
    }

    fn push_stripe_and_hlls(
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

fn create_empty_local_locked(path: &Path) -> Result<(), IoError> {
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

fn drop_table_local_locked(path: &Path, name: &str) -> Result<(), IoError> {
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

fn write_table_local_locked(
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

fn publish_local(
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct GooseStageScan {
    location: String,
    table_name: String,
    data_end: u64,
    pre_pruned: usize,
    catalog_fb: Vec<u8>,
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

#[derive(Clone, Copy, Debug)]
struct CachedNdv {
    including_null: goose_ir::stats::Estimate<u64>,
    non_null: goose_ir::stats::Estimate<u64>,
}

/// Cached per-column monotonic stripe bounds for O(log S) binary-search stripe pruning on
/// ordered integer, date, timestamp, and decimal columns.
struct SortedStripeBounds {
    mins: Vec<i128>,
    maxs: Vec<i128>,
    prefix_pages: Vec<u64>,
}

#[inline]
fn scalar_to_ordered_i128(v: &goose_ir::ScalarValue) -> Option<i128> {
    use goose_ir::ScalarValue;
    match v {
        ScalarValue::Int8(n) => Some(i128::from(*n)),
        ScalarValue::Int16(n) => Some(i128::from(*n)),
        ScalarValue::Int32(n) | ScalarValue::Date32(n) => Some(i128::from(*n)),
        ScalarValue::Int64(n) | ScalarValue::TimestampMicros(n) => Some(i128::from(*n)),
        ScalarValue::UInt8(n) => Some(i128::from(*n)),
        ScalarValue::UInt16(n) => Some(i128::from(*n)),
        ScalarValue::UInt32(n) => Some(i128::from(*n)),
        ScalarValue::UInt64(n) => Some(i128::from(*n)),
        ScalarValue::Decimal128(n, _, _) => Some(*n),
        _ => None,
    }
}

/// Extracts a sound conjunctive `[lo, hi]` `i128` range from `EarlyPredicate`s matching `col_type`.
/// Returns `Some((Some(lo), Some(hi)))` with `lo > hi` if the predicates are unsatisfiable, or
/// `None` if no supported range/equality/in-set predicate is present.
fn extract_ordered_i128_bounds(
    preds: &[EarlyPredicate],
    col_type: &goose_ir::DataType,
) -> Option<(Option<i128>, Option<i128>)> {
    use goose_ir::BinaryOp;
    let mut lo: Option<i128> = None;
    let mut hi: Option<i128> = None;
    let mut any = false;
    for p in preds {
        match p {
            EarlyPredicate::Cmp { op, lit } if lit.data_type() == *col_type => {
                let Some(v) = scalar_to_ordered_i128(lit) else {
                    continue;
                };
                match op {
                    BinaryOp::Eq => {
                        lo = Some(lo.map_or(v, |cur| cur.max(v)));
                        hi = Some(hi.map_or(v, |cur| cur.min(v)));
                        any = true;
                    }
                    BinaryOp::GtEq => {
                        lo = Some(lo.map_or(v, |cur| cur.max(v)));
                        any = true;
                    }
                    BinaryOp::Gt => {
                        if v == i128::MAX {
                            return Some((Some(1), Some(0)));
                        }
                        let b = v + 1;
                        lo = Some(lo.map_or(b, |cur| cur.max(b)));
                        any = true;
                    }
                    BinaryOp::LtEq => {
                        hi = Some(hi.map_or(v, |cur| cur.min(v)));
                        any = true;
                    }
                    BinaryOp::Lt => {
                        if v == i128::MIN {
                            return Some((Some(1), Some(0)));
                        }
                        let b = v - 1;
                        hi = Some(hi.map_or(b, |cur| cur.min(b)));
                        any = true;
                    }
                    _ => {}
                }
            }
            EarlyPredicate::Between { low, high }
                if low.data_type() == *col_type && high.data_type() == *col_type =>
            {
                if let (Some(l), Some(h)) =
                    (scalar_to_ordered_i128(low), scalar_to_ordered_i128(high))
                {
                    lo = Some(lo.map_or(l, |cur| cur.max(l)));
                    hi = Some(hi.map_or(h, |cur| cur.min(h)));
                    any = true;
                }
            }
            EarlyPredicate::InSet(vals) if !vals.is_empty() => {
                let mut set_min: Option<i128> = None;
                let mut set_max: Option<i128> = None;
                let mut all_ok = true;
                for v in vals {
                    if v.data_type() != *col_type {
                        all_ok = false;
                        break;
                    }
                    let Some(n) = scalar_to_ordered_i128(v) else {
                        all_ok = false;
                        break;
                    };
                    set_min = Some(set_min.map_or(n, |cur| cur.min(n)));
                    set_max = Some(set_max.map_or(n, |cur| cur.max(n)));
                }
                if all_ok {
                    if let (Some(l), Some(h)) = (set_min, set_max) {
                        lo = Some(lo.map_or(l, |cur| cur.max(l)));
                        hi = Some(hi.map_or(h, |cur| cur.min(h)));
                        any = true;
                    }
                }
            }
            _ => {}
        }
    }
    any.then_some((lo, hi))
}

/// Native table scan over a committed local or remote zero-copy FlatBuffers catalog snapshot.
pub struct GooseTableSource {
    name: String,
    table_name: String,
    location: String,
    data_end: u64,
    pre_pruned: usize,
    schema: Schema,
    catalog: Arc<CatalogView>,
    write_options: GooseWriteOptions,
    scan_options: ObjectStoreScanOptions,
    reader: LocationReader,
    credentials: StorageCredentials,
    scan_metrics: Arc<GooseScanCounters>,
    stats_cache: Vec<OnceLock<Option<goose_ir::ColumnStatistics>>>,
    ndv_cache: Vec<OnceLock<Option<CachedNdv>>>,
    sorted_bounds_cache: Vec<OnceLock<Option<SortedStripeBounds>>>,
    scratch_pool: std::sync::Mutex<Vec<(PageDecodeScratch, V2StripeDecomp)>>,
}

/// Immutable per-column stripe metadata (`PGI1` page index, dictionary, FSST table, and raw
/// Zstd dictionary bytes) shared across sub-stripe morsels of the same split stripe so each
/// split stripe reads and decodes its metadata exactly once.
struct SharedColMeta {
    index: PageIndex,
    dict: Option<Arc<goose_vector::Vector>>,
    fsst: Option<Arc<FsstTable>>,
    raw_zdict: Option<Bytes>,
    narrow_decimal_i64: bool,
    /// Optional whole-column data slice prefetched once on unfiltered sub-stripe scans so all
    /// morsels of a split stripe share a single coalesced I/O without per-morsel syscalls.
    prefetched_data: Option<Bytes>,
}

struct SharedStripeMeta {
    cols: std::sync::Mutex<Vec<Option<Arc<SharedColMeta>>>>,
    remaining_morsels: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Debug for SharedStripeMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedStripeMeta").finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct GooseMorsel {
    location: String,
    catalog: Arc<CatalogView>,
    stripe_run: StripeRun,
    stripe_local_idx: usize,
    stripe_id: u64,
    /// Full row count of the backing stripe (used for page-index validation).
    num_rows: usize,
    /// Estimated rows owned by this morsel (equal to `num_rows` unless split by `page_range`).
    estimated_rows: usize,
    /// Optional sub-stripe `[start_page, end_page)` range for page-level parallel morsel
    /// splitting.
    page_range: Option<(usize, usize)>,
    /// Shared per-stripe column metadata cache for sub-stripe morsels of a split stripe.
    shared_meta: Option<Arc<SharedStripeMeta>>,
    /// Ensures `shared_meta.remaining_morsels` is decremented at most once across eager release
    /// and `Drop` (preventing leaks on `LIMIT` or cancellation).
    shared_released: AtomicBool,
    /// Optional cross-stripe async prefetch ticket on remote object-store scans.
    prefetch: Option<Arc<PrefetchMorselTicket>>,
    estimated_bytes: u64,
    needed_cols: Vec<usize>,
    schema: Arc<Schema>,
    predicates: Vec<(usize, Vec<EarlyPredicate>)>,
    projection: Vec<usize>,
    output_schema: Arc<Schema>,
}

impl GooseMorsel {
    fn release_shared_meta(&self) {
        if self.shared_released.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(shared) = &self.shared_meta {
            let mut cur = shared.remaining_morsels.load(Ordering::Acquire);
            while cur > 0 {
                match shared.remaining_morsels.compare_exchange_weak(
                    cur,
                    cur - 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        if cur == 1 {
                            shared
                                .cols
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .fill(None);
                        }
                        break;
                    }
                    Err(next) => cur = next,
                }
            }
        }
    }

    fn release_resources(&self) {
        if let Some(ticket) = &self.prefetch {
            ticket.release();
        }
        self.release_shared_meta();
    }
}

impl Drop for GooseMorsel {
    fn drop(&mut self) {
        self.release_resources();
    }
}

impl CustomMorsel for GooseMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn estimated_rows(&self) -> usize {
        self.estimated_rows
    }
    fn estimated_storage_bytes(&self) -> Option<u64> {
        Some(self.estimated_bytes)
    }
    fn waiting_for_io(&self) -> bool {
        self.prefetch
            .as_deref()
            .is_some_and(PrefetchMorselTicket::waiting_for_io)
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

    /// Configures remote object-store async prefetch concurrency, lookahead window, and byte cap.
    pub fn with_scan_options(mut self, scan_options: ObjectStoreScanOptions) -> Self {
        self.scan_options = scan_options;
        self
    }

    /// Returns the active remote object-store scan options.
    pub fn scan_options(&self) -> &ObjectStoreScanOptions {
        &self.scan_options
    }

    fn coalesce_gap(&self, split_morsel: bool) -> u64 {
        match self.reader {
            LocationReader::Remote(_) => self.scan_options.coalesce.max_gap_bytes as u64,
            LocationReader::Local(_) => {
                if split_morsel {
                    0
                } else {
                    64 << 10
                }
            }
        }
    }

    /// Cumulative page-pruning and bytes-read counters observed during scans on this source.
    pub fn scan_metrics(&self) -> GooseScanMetrics {
        self.scan_metrics.snapshot()
    }

    fn table_view(&self) -> Result<catalog::TableView<'_>, IoError> {
        self.catalog.table(&self.table_name).ok_or_else(|| {
            IoError::table_not_found(format!("Goose table '{}' does not exist", self.table_name))
                .into()
        })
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
        let seg = VerifiedSegment::new(Bytes::from(scan.catalog_fb))?;
        let fb_tables = seg
            .root()
            .tables()
            .ok_or_else(|| IoError::data_corruption("Missing table in Goose stage catalog"))?;
        if fb_tables.len() != 1 {
            exn::bail!(IoError::data_corruption(
                "Expected exactly one table in Goose stage catalog"
            ));
        }
        let fb_table = fb_tables.get(0);
        let parsed_schema = schema::GooseSchema::from_fb(fb_table.schema())?;
        let ir_schema = Arc::new(parsed_schema.to_ir()?);
        if !ir_schema.same_layout(schema) {
            exn::bail!(IoError::data_corruption(
                "Goose stage catalog schema does not match planned schema"
            ));
        }
        let (stripe_count, stripe_rows) = match fb_table.stripes() {
            Some(batch) => catalog::validate_stripe_batch(batch, ir_schema.len())?,
            None => (0, 0),
        };
        if stripe_rows != fb_table.total_rows() {
            exn::bail!(IoError::data_corruption(
                "Goose stage catalog row count does not match its stripes"
            ));
        }
        let loc = catalog::TableLocation {
            name: scan.table_name.clone(),
            schema: parsed_schema,
            ir_schema,
            options: GooseWriteOptions::default(),
            metadata: BTreeMap::new(),
            sort_keys: Vec::new(),
            next_stripe_id: fb_table.next_stripe_id(),
            total_rows: fb_table.total_rows(),
            total_storage_bytes: fb_table.total_storage_bytes(),
            column_summaries: vec![MergedColumnSummary::default(); schema.len()],
            stripe_runs: if stripe_count > 0 {
                vec![StripeRun {
                    seg_idx: 0,
                    container_idx: 0,
                    is_delta_op: false,
                    count: stripe_count,
                    committed_end: scan.data_end,
                }]
            } else {
                Vec::new()
            },
            total_stripes: stripe_count,
        };
        let mut tables = BTreeMap::new();
        tables.insert(scan.table_name.clone(), loc);
        let catalog = Arc::new(CatalogView {
            segments: vec![seg],
            file_metadata: BTreeMap::new(),
            tables,
        });
        let tv = catalog.table(&scan.table_name).unwrap();
        for i in 0..tv.num_stripes() {
            tv.stripe(i)?.validate_for_schema(schema)?;
        }
        let col_count = schema.len();
        Ok(Self {
            name: name.to_owned(),
            table_name: scan.table_name,
            location: scan.location,
            data_end: scan.data_end,
            pre_pruned: scan.pre_pruned,
            schema: schema.clone(),
            catalog,
            write_options: GooseWriteOptions::default(),
            scan_options: ObjectStoreScanOptions::default(),
            reader,
            credentials,
            scan_metrics: Arc::new(GooseScanCounters::default()),
            stats_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            ndv_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            sorted_bounds_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            scratch_pool: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn prune(&self, stripe: catalog::StripeView<'_>, filters: &[Expr]) -> Result<bool, IoError> {
        if filters.is_empty() {
            return Ok(false);
        }
        let mut stats = Vec::with_capacity(self.schema.len());
        for i in 0..self.schema.len() {
            stats.push(Some(
                stripe.column(i)?.stats(&self.schema.field(i).data_type)?,
            ));
        }
        Ok(can_prune_with_filters(filters, &self.schema, &stats))
    }

    fn morsel_columns(&self, gm: &GooseMorsel) -> Result<Vec<ColumnChunkMeta>, IoError> {
        let sv = gm
            .catalog
            .stripe_by_loc(gm.stripe_run, gm.stripe_local_idx)?;
        let mut cols = Vec::with_capacity(gm.needed_cols.len());
        for (local_i, &stripe_col_i) in gm.needed_cols.iter().enumerate() {
            let cv = sv.column(stripe_col_i)?;
            cv.validate_for_field(gm.schema.field(local_i))?;
            cols.push(cv.to_owned_meta()?);
        }
        Ok(cols)
    }

    fn read_stripe(
        &self,
        morsel: &IoMorsel,
        max_window_bytes: usize,
    ) -> Result<RowVector, IoError> {
        let gm = morsel
            .downcast_custom::<GooseMorsel>()
            .ok_or_else(|| IoError::data_corruption("Expected a Goose morsel"))?;
        let columns = self.morsel_columns(gm)?;
        if columns
            .iter()
            .any(|c| matches!(c.layout, ColumnLayout::Paged(_)))
        {
            let mut batches = Vec::new();
            self.read_v2_stripe_streaming(
                gm,
                &columns,
                READ_BATCH_ROWS,
                max_window_bytes,
                &mut |b| {
                    batches.push(b);
                    Ok(true)
                },
            )?;
            return if batches.is_empty() {
                Ok(RowVector::empty(gm.output_schema.clone()))
            } else if batches.len() == 1 {
                Ok(batches.pop().unwrap())
            } else {
                RowVector::concat(gm.output_schema.clone(), &batches).map_err(IoError::from_vector)
            };
        }
        let morsel = gm;
        if morsel.location != self.location {
            exn::bail!(IoError::data_corruption(
                "Goose morsel belongs to another database"
            ));
        }
        let mut selection = None;
        let count = columns.len();
        let mut decoded = vec![None; count];
        let mut charged = 0;
        for (index, predicates) in &morsel.predicates {
            let mut part =
                self.decode_columns(morsel, &columns, &[*index], max_window_bytes, &mut charged)?;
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
        let vectors =
            self.decode_columns(morsel, &columns, &rest, max_window_bytes, &mut charged)?;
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
}

/// Validates that a paged column's data and its optional dict/FSST/Zstd dict spans exactly tile
/// one byte window that starts at `data_offset` and ends with the page index, and returns the
/// window's length. Overlapping, out-of-window, or gapped spans are read separately instead.
fn check_coalesce_whole_col(p: &PagedColumnMeta) -> Option<usize> {
    let span = |s: &BlockSpan| Some((s.offset, u64::from(s.compressed_len)));
    let mut spans = [
        Some((p.data_offset, p.data_len)),
        span(&p.page_index),
        p.dict.as_ref().and_then(span),
        p.fsst.as_ref().and_then(span),
        p.zstd_dict.as_ref().and_then(span),
    ];
    spans.sort_unstable();
    let mut end = p.data_offset;
    for (offset, len) in spans.into_iter().flatten() {
        if offset != end {
            return None;
        }
        end = offset.checked_add(len)?;
    }
    let index_end = p
        .page_index
        .offset
        .checked_add(u64::from(p.page_index.compressed_len))?;
    let contiguous_len = end.checked_sub(p.data_offset)?;
    if end == index_end && contiguous_len == p.storage_bytes() {
        usize::try_from(contiguous_len).ok()
    } else {
        None
    }
}

type CoalescedColSlices = (Bytes, Bytes, Option<Bytes>, Option<Bytes>, Option<Bytes>);

/// Splits a coalesced `[data .. page_index]` byte slice into verified `(data, idx, dict, fsst,
/// zdict)`.
fn slice_coalesced_paged_col(
    p: &PagedColumnMeta,
    bytes: &Bytes,
) -> Result<CoalescedColSlices, IoError> {
    let base = p.data_offset;
    let data_len = usize::try_from(p.data_len)
        .ok()
        .filter(|&dl| dl <= bytes.len())
        .ok_or_else(|| {
            IoError::data_corruption("Coalesced Goose column data span out of bounds")
        })?;
    let slice_span = |s: &BlockSpan| -> Result<Bytes, IoError> {
        let rel = s
            .offset
            .checked_sub(base)
            .and_then(|r| usize::try_from(r).ok())
            .ok_or_else(|| {
                IoError::data_corruption("Coalesced Goose metadata offset out of range")
            })?;
        let end = rel
            .checked_add(s.compressed_len as usize)
            .filter(|&e| e <= bytes.len())
            .ok_or_else(|| {
                IoError::data_corruption("Coalesced Goose metadata span out of bounds")
            })?;
        let sub = bytes.slice(rel..end);
        s.verify(&sub)?;
        Ok(sub)
    };
    let data = bytes.slice(0..data_len);
    let idx = slice_span(&p.page_index)?;
    let dict = p.dict.as_ref().map(slice_span).transpose()?;
    let fsst = p.fsst.as_ref().map(slice_span).transpose()?;
    let zdict = p.zstd_dict.as_ref().map(slice_span).transpose()?;
    Ok((data, idx, dict, fsst, zdict))
}

/// Estimates expected surviving rows in one stripe from resident catalog min/max/distinct stats
/// so remote object-store prefetch matches Parquet's adaptive column prefetch policy:
/// - `>= 1.0`: prefetch all predicate + projected columns together in ONE coalesced GET per stripe.
/// - `< 1.0` (ultra-selective point lookup on high-cardinality key): prefetch predicate column(s)
///   only and withhold payload columns until rows actually match.
fn estimate_stripe_surviving_rows(
    sv: catalog::StripeView<'_>,
    needed: &[usize],
    schema: &Schema,
    predicates: &[(usize, Vec<EarlyPredicate>)],
    stripe_rows: usize,
) -> f64 {
    if predicates.is_empty() || stripe_rows == 0 {
        return stripe_rows as f64;
    }
    let mut combined_sel = 1.0f64;
    for (local_col, preds) in predicates {
        let orig_col = needed[*local_col];
        let col_type = &schema.field(orig_col).data_type;
        let col_view = sv.column(orig_col).ok();
        let col_stats = col_view.as_ref().and_then(|c| c.stats(col_type).ok());
        let col_ndv = col_view
            .as_ref()
            .and_then(|c| c.distinct_count())
            .map_or(0, |d| match d {
                stripe::DistinctCount::Exact(n) | stripe::DistinctCount::Approximate(n) => n,
            }) as f64;
        let mut col_sel = 1.0f64;
        // Fast exact ordered range/equality selectivity from stripe min/max bounds.
        if let (Some((lo_b, hi_b)), Some(st)) = (
            extract_ordered_i128_bounds(preds, col_type),
            col_stats.as_ref(),
        ) {
            if let (Some(mn), Some(mx)) = (
                st.min.as_ref().and_then(scalar_to_ordered_i128),
                st.max.as_ref().and_then(scalar_to_ordered_i128),
            ) {
                if mn <= mx {
                    let eff_lo = lo_b.map_or(mn, |l| l.max(mn));
                    let eff_hi = hi_b.map_or(mx, |h| h.min(mx));
                    if eff_lo > eff_hi {
                        return 0.0;
                    }
                    let domain_span = mx.abs_diff(mn) as f64 + 1.0;
                    let match_span = eff_hi.abs_diff(eff_lo) as f64 + 1.0;
                    let denom = domain_span.max(col_ndv).max(1.0);
                    col_sel = col_sel.min((match_span / denom).clamp(1e-9, 1.0));
                }
            }
        } else {
            // Non-ordered predicates (e.g. Utf8 Eq/InList/Like): use NDV for Eq/InList,
            // conservative selectivity for Like/other so range/string filters still coalesce.
            for p in preds {
                match p {
                    EarlyPredicate::Cmp {
                        op: goose_ir::BinaryOp::Eq,
                        ..
                    } => {
                        if col_ndv > 0.0 {
                            col_sel = col_sel.min((1.0 / col_ndv).clamp(1e-9, 1.0));
                        } else {
                            col_sel = col_sel.min(0.05);
                        }
                    }
                    EarlyPredicate::InSet(set) => {
                        if col_ndv > 0.0 {
                            col_sel = col_sel.min((set.len() as f64 / col_ndv).clamp(1e-9, 1.0));
                        } else {
                            col_sel = col_sel.min(0.10);
                        }
                    }
                    _ => {
                        col_sel = col_sel.min(0.25);
                    }
                }
            }
        }
        combined_sel *= col_sel;
    }
    combined_sel * (stripe_rows as f64)
}

impl GooseTableSource {
    /// Loads any uncached `Paged` column metadata for `col_indices` into `shared` using a single
    /// coalesced range read, returning shared handles for all requested paged columns.
    fn load_shared_v2_col_metas(
        &self,
        shared: &SharedStripeMeta,
        col_indices: &[usize],
        columns: &[ColumnChunkMeta],
        schema: &Schema,
        prefetch_data: bool,
        prefetched: Option<&HashMap<usize, ColumnChunkSlice>>,
    ) -> Result<Vec<(usize, Arc<SharedColMeta>)>, IoError> {
        let mut guard = shared.cols.lock().unwrap_or_else(|e| e.into_inner());
        let mut missing = Vec::new();
        for &i in col_indices {
            if guard[i].is_none() && matches!(columns[i].layout, ColumnLayout::Paged(_)) {
                missing.push(i);
            }
        }
        if !missing.is_empty() {
            let mut ranges: Vec<(u64, usize)> = Vec::new();
            let mut slots: Vec<(usize, u8, Option<BlockSpan>)> = Vec::new();
            let mut raw_idx: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_dict: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_fsst: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_zdict: Vec<Option<Bytes>> = vec![None; columns.len()];
            let mut raw_data: Vec<Option<Bytes>> = vec![None; columns.len()];

            for &i in &missing {
                let ColumnLayout::Paged(p) = &columns[i].layout else {
                    continue;
                };
                if let Some(pre_slice) = prefetched.and_then(|m| m.get(&i)) {
                    let (_data, idx, dict, fsst, zdict) =
                        slice_coalesced_paged_col(p, pre_slice.data())?;
                    // Do not pin `PrefetchedBytes` inside `SharedColMeta`; each morsel slices
                    // data directly from its own `prefetched` handle while holding its ticket.
                    raw_idx[i] = Some(idx);
                    raw_dict[i] = dict;
                    raw_fsst[i] = fsst;
                    raw_zdict[i] = zdict.map(|b| Bytes::copy_from_slice(&b));
                    self.scan_metrics
                        .bytes_read
                        .fetch_add(pre_slice.data().len() as u64, Ordering::Relaxed);
                    continue;
                }
                if let Some(contiguous_len) =
                    check_coalesce_whole_col(p).filter(|_| prefetch_data && p.data_len <= (4 << 20))
                {
                    ranges.push((p.data_offset, contiguous_len));
                    slots.push((i, 4, None));
                } else {
                    if let Some(d) = p.dict {
                        ranges.push((d.offset, d.compressed_len as usize));
                        slots.push((i, 1, Some(d)));
                    }
                    if let Some(f) = p.fsst {
                        ranges.push((f.offset, f.compressed_len as usize));
                        slots.push((i, 2, Some(f)));
                    }
                    if let Some(z) = p.zstd_dict {
                        ranges.push((z.offset, z.compressed_len as usize));
                        slots.push((i, 3, Some(z)));
                    }
                    ranges.push((p.page_index.offset, p.page_index.compressed_len as usize));
                    slots.push((i, 0, Some(p.page_index)));
                }
            }
            if !ranges.is_empty() {
                let (raw_bytes, read_bytes) = self.reader.read_ranges_coalesced_with_gap(
                    &self.location,
                    &ranges,
                    self.coalesce_gap(false),
                )?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(read_bytes, Ordering::Relaxed);
                for ((col_i, kind, span), bytes) in slots.into_iter().zip(raw_bytes) {
                    if kind == 4 {
                        let ColumnLayout::Paged(p) = &columns[col_i].layout else {
                            continue;
                        };
                        let (data, idx, dict, fsst, zdict) = slice_coalesced_paged_col(p, &bytes)?;
                        raw_data[col_i] = Some(data);
                        raw_idx[col_i] = Some(idx);
                        raw_dict[col_i] = dict;
                        raw_fsst[col_i] = fsst;
                        raw_zdict[col_i] = zdict;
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
            }
            for &i in &missing {
                let ColumnLayout::Paged(p) = &columns[i].layout else {
                    continue;
                };
                let field = schema.field(i);
                let narrow_dec = p.is_narrow_decimal(&field.data_type);
                let index =
                    PageIndex::decode(raw_idx[i].as_ref().unwrap(), p.page_count, p.data_len)?;
                let dict = match &raw_dict[i] {
                    Some(b) => Some(decode_dict_vector(b, &field.data_type, narrow_dec)?),
                    None => None,
                };
                let fsst = match &raw_fsst[i] {
                    Some(b) => Some(Arc::new(FsstTable::deserialize(b)?)),
                    None => None,
                };
                guard[i] = Some(Arc::new(SharedColMeta {
                    index,
                    dict,
                    fsst,
                    raw_zdict: raw_zdict[i].take(),
                    narrow_decimal_i64: narrow_dec,
                    prefetched_data: raw_data[i].take(),
                }));
            }
        }
        let mut out = Vec::with_capacity(col_indices.len());
        for &i in col_indices {
            if let Some(meta) = &guard[i] {
                out.push((i, Arc::clone(meta)));
            }
        }
        Ok(out)
    }

    fn read_v2_stripe_streaming(
        &self,
        morsel: &GooseMorsel,
        columns: &[ColumnChunkMeta],
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
    ) -> Result<(), IoError> {
        if morsel.location != self.location {
            exn::bail!(IoError::data_corruption(
                "Goose morsel belongs to another database"
            ));
        }
        struct GooseMorselReleaseGuard<'a>(&'a GooseMorsel);
        impl Drop for GooseMorselReleaseGuard<'_> {
            fn drop(&mut self) {
                self.0.release_resources();
            }
        }
        let _release_guard = GooseMorselReleaseGuard(morsel);
        // Fetch any cross-stripe prefetched slices BEFORE acquiring `shared_meta` lock so
        // waiting on an in-flight S3 GET never stalls sibling sub-stripe morsels.
        let prefetched_chunks = match &morsel.prefetch {
            Some(ticket) => ticket.try_get_chunks()?,
            None => None,
        };
        let col_count = columns.len();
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

        fn paged_of(c: &ColumnChunkMeta) -> Option<&PagedColumnMeta> {
            match &c.layout {
                ColumnLayout::Paged(p) => Some(p),
                ColumnLayout::Blocks { .. } => None,
            }
        }

        let budget = ScanByteBudget::current();
        let mut charged = 0usize;
        let page_range_opt = morsel.page_range;
        let charge_col = |chunk: &ColumnChunkMeta, charged: &mut usize| -> Result<(), IoError> {
            let eff = chunk.effective_bytes();
            let (total_need_u64, window_need_u64) = match &chunk.layout {
                ColumnLayout::Paged(p) => {
                    let pages = u64::from(p.page_count.max(1));
                    let per_page = eff.div_ceil(pages);
                    let sub_need = match page_range_opt {
                        Some((s, e)) => per_page
                            .saturating_mul((e.saturating_sub(s)) as u64)
                            .min(eff),
                        None => eff,
                    };
                    (sub_need, per_page)
                }
                ColumnLayout::Blocks { .. } => (eff, eff),
            };
            let total_need = usize::try_from(total_need_u64)
                .ok()
                .ok_or_else(|| IoError::overflow("Goose column exceeds addressable size"))?;
            let window_need = usize::try_from(window_need_u64)
                .ok()
                .ok_or_else(|| IoError::overflow("Goose column exceeds addressable size"))?;
            if window_need > max_window_bytes.saturating_sub(*charged) {
                exn::bail!(IoError::new(
                    ErrorCode::MemoryLimitExceeded,
                    "Goose stripe exceeds scan memory window"
                ));
            }
            budget.charge(total_need)?;
            *charged += window_need;
            Ok(())
        };

        // If any column in this stripe uses block-stream layout, decode those upfront and slice.
        let mut legacy_cols: Vec<Option<Arc<goose_vector::Vector>>> = vec![None; col_count];
        let blocks_indices: Vec<usize> = (0..col_count)
            .filter(|&i| paged_of(&columns[i]).is_none())
            .collect();
        if !blocks_indices.is_empty() {
            let vecs = self.decode_columns(
                morsel,
                columns,
                &blocks_indices,
                max_window_bytes,
                &mut charged,
            )?;
            for (idx, v) in blocks_indices.into_iter().zip(vecs) {
                legacy_cols[idx] = Some(v);
            }
        }

        struct V2ColMeta {
            shared: Arc<SharedColMeta>,
            decomp: V2PageDecompressor,
            prefetched_data: Option<Bytes>,
        }
        let mut col_metas: Vec<Option<V2ColMeta>> = (0..col_count).map(|_| None).collect();
        let pred_col_set: Vec<bool> = {
            let mut s = vec![false; col_count];
            for &(ci, _) in &morsel.predicates {
                s[ci] = true;
            }
            s
        };
        let is_unfiltered = morsel.predicates.is_empty();
        // If every predicate column uses `Blocks` layout while payload columns use `Paged`,
        // include the first paged column's index so `page_row_starts` uses actual `PGI1` row
        // counts rather than assuming a fixed page size.
        let fallback_paged_col: Option<usize> = if !is_unfiltered
            && !columns
                .iter()
                .enumerate()
                .any(|(i, c)| pred_col_set[i] && paged_of(c).is_some())
        {
            columns.iter().position(|c| paged_of(c).is_some())
        } else {
            None
        };
        let mut raw_idx: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_dict: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_fsst: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_zdict: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_data: Vec<Option<Bytes>> = vec![None; col_count];
        let mut page_row_starts: Vec<(usize, usize)> = Vec::new();
        let register_page_layout =
            |page_row_starts: &mut Vec<(usize, usize)>, index: &PageIndex| -> Result<(), IoError> {
                if page_row_starts.is_empty() {
                    let mut row_cursor = 0usize;
                    page_row_starts.reserve(index.pages.len());
                    for entry in &index.pages {
                        page_row_starts.push((row_cursor, entry.num_rows as usize));
                        row_cursor += entry.num_rows as usize;
                    }
                    if row_cursor != morsel.num_rows {
                        exn::bail!(IoError::data_corruption(
                            "Goose page row counts do not sum to stripe num_rows"
                        ));
                    }
                } else if index.pages.len() != page_row_starts.len()
                    || index.pages.iter().zip(page_row_starts.iter()).any(
                        |(entry, &(_, expected_rows))| entry.num_rows as usize != expected_rows,
                    )
                {
                    exn::bail!(IoError::data_corruption(
                        "Mismatched Goose page layout across columns"
                    ));
                }
                Ok(())
            };

        let prefetched_data_for = |col_i: usize, p: &PagedColumnMeta| -> Option<Bytes> {
            let slice = prefetched_chunks.as_ref()?.get(&col_i)?;
            let dl = usize::try_from(p.data_len).ok()?;
            (dl <= slice.data().len()).then(|| slice.data().slice(0..dl))
        };

        if let Some(shared_stripe) = &morsel.shared_meta {
            let initial_cols: Vec<usize> = (0..col_count)
                .filter(|&i| {
                    paged_of(&columns[i]).is_some()
                        && (is_unfiltered || pred_col_set[i] || fallback_paged_col == Some(i))
                })
                .collect();
            for (i, shared) in self.load_shared_v2_col_metas(
                shared_stripe,
                &initial_cols,
                columns,
                &morsel.schema,
                is_unfiltered,
                prefetched_chunks.as_deref(),
            )? {
                register_page_layout(&mut page_row_starts, &shared.index)?;
                let decomp = V2PageDecompressor::new(shared.raw_zdict.as_deref())?;
                let prefetched_data = shared
                    .prefetched_data
                    .clone()
                    .or_else(|| paged_of(&columns[i]).and_then(|p| prefetched_data_for(i, p)));
                col_metas[i] = Some(V2ColMeta {
                    shared,
                    decomp,
                    prefetched_data,
                });
            }
        } else {
            let mut meta_ranges: Vec<(u64, usize)> = Vec::new();
            // kind: 0=page_index, 1=dict, 2=fsst, 3=zstd_dict, 4=whole_contiguous_column
            let mut meta_slots: Vec<(usize, u8, Option<BlockSpan>)> = Vec::new();
            for (i, chunk) in columns.iter().enumerate() {
                let Some(p) = paged_of(chunk) else {
                    continue;
                };
                if !is_unfiltered && !pred_col_set[i] && fallback_paged_col != Some(i) {
                    continue;
                }
                if let Some(pre_slice) = prefetched_chunks.as_ref().and_then(|m| m.get(&i)) {
                    let (data, idx, dict, fsst, zdict) =
                        slice_coalesced_paged_col(p, pre_slice.data())?;
                    raw_data[i] = Some(data);
                    raw_idx[i] = Some(idx);
                    raw_dict[i] = dict;
                    raw_fsst[i] = fsst;
                    raw_zdict[i] = zdict.map(|b| Bytes::copy_from_slice(&b));
                    self.scan_metrics
                        .bytes_read
                        .fetch_add(pre_slice.data().len() as u64, Ordering::Relaxed);
                    continue;
                }
                let allow_coalesce = morsel.page_range.is_none()
                    && (is_unfiltered || (p.page_count == 1 && p.data_len <= (4 << 20)));
                if let Some(contiguous_len) = check_coalesce_whole_col(p).filter(|_| allow_coalesce)
                {
                    meta_ranges.push((p.data_offset, contiguous_len));
                    meta_slots.push((i, 4, None));
                } else {
                    // Push metadata spans in on-disk order (dict -> fsst -> zstd_dict ->
                    // page_index) so read_ranges_coalesced merges them into a single local pread.
                    if let Some(d) = p.dict {
                        meta_ranges.push((d.offset, d.compressed_len as usize));
                        meta_slots.push((i, 1, Some(d)));
                    }
                    if let Some(f) = p.fsst {
                        meta_ranges.push((f.offset, f.compressed_len as usize));
                        meta_slots.push((i, 2, Some(f)));
                    }
                    if let Some(z) = p.zstd_dict {
                        meta_ranges.push((z.offset, z.compressed_len as usize));
                        meta_slots.push((i, 3, Some(z)));
                    }
                    meta_ranges.push((p.page_index.offset, p.page_index.compressed_len as usize));
                    meta_slots.push((i, 0, Some(p.page_index)));
                }
            }
            if !meta_ranges.is_empty() {
                let (meta_bytes, meta_read_bytes) = self.reader.read_ranges_coalesced_with_gap(
                    &self.location,
                    &meta_ranges,
                    self.coalesce_gap(false),
                )?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(meta_read_bytes, Ordering::Relaxed);

                for ((col_i, kind, span), bytes) in meta_slots.into_iter().zip(meta_bytes) {
                    if kind == 4 {
                        let p = paged_of(&columns[col_i]).unwrap();
                        let (data, idx, dict, fsst, zdict) = slice_coalesced_paged_col(p, &bytes)?;
                        raw_data[col_i] = Some(data);
                        raw_idx[col_i] = Some(idx);
                        raw_dict[col_i] = dict;
                        raw_fsst[col_i] = fsst;
                        raw_zdict[col_i] = zdict;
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
            }

            for (i, chunk) in columns.iter().enumerate() {
                if raw_idx[i].is_none() {
                    continue;
                }
                if let Some(p) = paged_of(chunk) {
                    let field = morsel.schema.field(i);
                    let narrow_dec = p.is_narrow_decimal(&field.data_type);
                    let idx_bytes = raw_idx[i].as_ref().unwrap();
                    let index = PageIndex::decode(idx_bytes, p.page_count, p.data_len)?;
                    register_page_layout(&mut page_row_starts, &index)?;
                    let dict = match &raw_dict[i] {
                        Some(b) => Some(decode_dict_vector(b, &field.data_type, narrow_dec)?),
                        None => None,
                    };
                    let fsst = match &raw_fsst[i] {
                        Some(b) => Some(Arc::new(FsstTable::deserialize(b)?)),
                        None => None,
                    };
                    let raw_z = raw_zdict[i].take();
                    let decomp = V2PageDecompressor::new(raw_z.as_deref())?;
                    col_metas[i] = Some(V2ColMeta {
                        shared: Arc::new(SharedColMeta {
                            index,
                            dict,
                            fsst,
                            raw_zdict: raw_z,
                            narrow_decimal_i64: narrow_dec,
                            prefetched_data: None,
                        }),
                        decomp,
                        prefetched_data: raw_data[i].take(),
                    });
                }
            }
        }
        let page_count = page_row_starts.len();
        if page_count == 0 {
            return Ok(());
        }
        let (p_start, p_end) = match morsel.page_range {
            Some((s, e)) => (s.min(page_count), e.min(page_count)),
            None => (0, page_count),
        };
        if p_start >= p_end {
            return Ok(());
        }
        let assigned_pages = p_end - p_start;
        self.scan_metrics
            .total_pages
            .fetch_add(assigned_pages as u64, Ordering::Relaxed);

        let mut surviving_pages: Vec<usize> = Vec::with_capacity(assigned_pages);
        for p_idx in p_start..p_end {
            let mut pruned = false;
            for (col_idx, preds) in &morsel.predicates {
                if let Some(meta) = &col_metas[*col_idx] {
                    if page_pruned_by_predicates(
                        &meta.shared.index.pages[p_idx],
                        &morsel.schema.field(*col_idx).data_type,
                        preds,
                    ) {
                        pruned = true;
                        break;
                    }
                }
            }
            if !pruned {
                surviving_pages.push(p_idx);
            }
        }
        let zm_pruned = (assigned_pages - surviving_pages.len()) as u64;
        if zm_pruned > 0 {
            self.scan_metrics
                .pruned_pages
                .fetch_add(zm_pruned, Ordering::Relaxed);
        }
        if surviving_pages.is_empty() {
            return Ok(());
        }

        struct PooledStripeState<'a> {
            pool: &'a std::sync::Mutex<Vec<(PageDecodeScratch, V2StripeDecomp)>>,
            state: Option<(PageDecodeScratch, V2StripeDecomp)>,
        }
        impl Drop for PooledStripeState<'_> {
            fn drop(&mut self) {
                if let Some(st) = self.state.take() {
                    self.pool.lock().unwrap_or_else(|e| e.into_inner()).push(st);
                }
            }
        }
        let mut pooled = PooledStripeState {
            pool: &self.scratch_pool,
            state: Some(
                self.scratch_pool
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .pop()
                    .unwrap_or_else(|| (PageDecodeScratch::new(), V2StripeDecomp::new())),
            ),
        };
        let (scratch, decomp_ctx) = pooled.state.as_mut().unwrap();
        let projected_set: Vec<bool> = {
            let mut s = vec![false; col_count];
            for &p in &morsel.projection {
                s[p] = true;
            }
            s
        };

        // Fast Path A: Unfiltered full scan — single coalesced read across adjacent columns
        // covering only this morsel's assigned page range `[p_start..p_end)`.
        if is_unfiltered {
            for chunk in columns {
                if paged_of(chunk).is_some() {
                    charge_col(chunk, &mut charged)?;
                }
            }
            let mut col_data: Vec<Option<Bytes>> = vec![None; col_count];
            let mut col_base_off: Vec<usize> = vec![0; col_count];
            let mut data_ranges: Vec<(u64, usize)> = Vec::new();
            let mut data_cols: Vec<usize> = Vec::new();
            for (i, chunk) in columns.iter().enumerate() {
                if let Some(meta) = &mut col_metas[i] {
                    if let Some(pre) = meta.prefetched_data.take() {
                        col_data[i] = Some(pre);
                    } else if let Some(p) = paged_of(chunk) {
                        if morsel.page_range.is_some() {
                            let mut min_off = usize::MAX;
                            let mut max_end = 0usize;
                            for entry in &meta.shared.index.pages[p_start..p_end] {
                                let s = entry.rel_offset as usize;
                                let e = s + entry.compressed_len as usize;
                                min_off = min_off.min(s);
                                max_end = max_end.max(e);
                            }
                            col_base_off[i] = min_off;
                            data_ranges.push((p.data_offset + min_off as u64, max_end - min_off));
                            data_cols.push(i);
                        } else {
                            data_ranges.push((p.data_offset, p.data_len as usize));
                            data_cols.push(i);
                        }
                    }
                }
            }
            if !data_ranges.is_empty() {
                let gap = self.coalesce_gap(morsel.page_range.is_some());
                let (chunks, read_bytes) = self.reader.read_ranges_coalesced_with_gap(
                    &self.location,
                    &data_ranges,
                    gap,
                )?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(read_bytes, Ordering::Relaxed);
                for (i, bytes) in data_cols.into_iter().zip(chunks) {
                    col_data[i] = Some(bytes);
                }
            }

            for (p_idx, &(row_start, p_rows)) in
                page_row_starts.iter().enumerate().take(p_end).skip(p_start)
            {
                let mut page_vecs: Vec<Option<Arc<goose_vector::Vector>>> = vec![None; col_count];
                for i in 0..col_count {
                    if let Some(meta) = &mut col_metas[i] {
                        let entry = &meta.shared.index.pages[p_idx];
                        let buf = col_data[i].as_ref().unwrap();
                        let s = entry.rel_offset as usize - col_base_off[i];
                        let e = s + entry.compressed_len as usize;
                        let slice = &buf[s..e];
                        if crc32fast::hash(slice) != entry.crc32 {
                            exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
                        }
                        let field = morsel.schema.field(i);
                        let vec = if entry.encoding == PageEncoding::SubBlocks {
                            decode_v2_sub_blocks(
                                slice,
                                entry,
                                field,
                                &mut meta.decomp,
                                decomp_ctx,
                                scratch,
                            )?
                        } else if entry.encoding == PageEncoding::Plain
                            && matches!(
                                field.data_type,
                                goose_ir::DataType::Utf8 | goose_ir::DataType::Binary
                            )
                            && entry.codec != PageCodec::None
                        {
                            let owned = meta.decomp.decompress_owned(
                                slice,
                                entry.uncompressed_len as usize,
                                entry.codec,
                                decomp_ctx,
                            )?;
                            decode_v2_plain_bytes_owned(owned, p_rows, &field.data_type, scratch)?
                        } else {
                            let raw = meta.decomp.decompress(
                                slice,
                                entry.uncompressed_len as usize,
                                entry.codec,
                                decomp_ctx,
                            )?;
                            decode_v2_page(
                                raw,
                                entry,
                                field,
                                meta.shared.narrow_decimal_i64,
                                meta.shared.dict.as_ref(),
                                meta.shared.fsst.as_deref(),
                                scratch,
                            )?
                        };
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
            if paged_of(&columns[*col_idx]).is_some() {
                charge_col(&columns[*col_idx], &mut charged)?;
            }
            if let Some(meta) = &mut col_metas[*col_idx] {
                let paged_meta = paged_of(&columns[*col_idx]).unwrap();
                let dict_mask = match &meta.shared.dict {
                    Some(dv) => precompute_dict_pred_mask(dv, preds)?,
                    None => None,
                };
                let page_bytes: Vec<Bytes> = if let Some(pre) = &meta.prefetched_data {
                    active_pages
                        .iter()
                        .map(|(p_idx, _, _)| {
                            let e = &meta.shared.index.pages[*p_idx];
                            let s = e.rel_offset as usize;
                            pre.slice(s..s + e.compressed_len as usize)
                        })
                        .collect()
                } else {
                    let ranges: Vec<(u64, usize)> = active_pages
                        .iter()
                        .map(|(p_idx, _, _)| {
                            let e = &meta.shared.index.pages[*p_idx];
                            (
                                paged_meta.data_offset + u64::from(e.rel_offset),
                                e.compressed_len as usize,
                            )
                        })
                        .collect();
                    let gap = self.coalesce_gap(morsel.page_range.is_some());
                    let (bytes, read_bytes) =
                        self.reader
                            .read_ranges_coalesced_with_gap(&self.location, &ranges, gap)?;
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
                    let entry = &meta.shared.index.pages[p_idx];
                    if crc32fast::hash(&bytes) != entry.crc32 {
                        exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
                    }
                    let (sel, opt_vec) = if entry.encoding == PageEncoding::SubBlocks {
                        let vec = decode_v2_sub_blocks(
                            &bytes,
                            entry,
                            field,
                            &mut meta.decomp,
                            decomp_ctx,
                            scratch,
                        )?;
                        let sel = crate::parquet_decoder::eval_early_predicates(
                            preds,
                            &vec,
                            cur_sel.as_ref(),
                        )?;
                        let keep = need_out && sel.active_count() > 0;
                        (sel, keep.then_some(vec))
                    } else {
                        let raw = meta.decomp.decompress(
                            &bytes,
                            entry.uncompressed_len as usize,
                            entry.codec,
                            decomp_ctx,
                        )?;
                        eval_v2_page_predicates(
                            raw,
                            entry,
                            field,
                            meta.shared.narrow_decimal_i64,
                            meta.shared.dict.as_ref(),
                            dict_mask.as_deref(),
                            meta.shared.fsst.as_deref(),
                            preds,
                            cur_sel.as_ref(),
                            need_out,
                            scratch,
                        )?
                    };
                    if sel.active_count() > 0 {
                        if let Some(v) = opt_vec {
                            if !field.nullable
                                && v.may_have_nulls()
                                && (0..entry.num_rows as usize).any(|r| v.is_null(r))
                            {
                                exn::bail!(IoError::data_corruption(
                                    "Invalid null in a nonnullable Goose column"
                                ));
                            }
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

        // Late materialization for remaining projected payload columns.
        // When >= 50% of pages survive, coalesce each contiguous `[data..page_index]` column
        // into one read so adjacent projected columns merge into a single large `pread`.
        let payload_cols: Vec<usize> = (0..col_count)
            .filter(|&i| projected_set[i] && !evaluated_col[i])
            .collect();
        if let Some(shared_stripe) = &morsel.shared_meta {
            let mut missing_payload = Vec::new();
            for &col_idx in &payload_cols {
                let chunk = &columns[col_idx];
                if paged_of(chunk).is_some() {
                    charge_col(chunk, &mut charged)?;
                    if col_metas[col_idx].is_none() {
                        missing_payload.push(col_idx);
                    }
                }
            }
            if !missing_payload.is_empty() {
                for (col_idx, shared) in self.load_shared_v2_col_metas(
                    shared_stripe,
                    &missing_payload,
                    columns,
                    &morsel.schema,
                    false,
                    prefetched_chunks.as_deref(),
                )? {
                    register_page_layout(&mut page_row_starts, &shared.index)?;
                    let decomp = V2PageDecompressor::new(shared.raw_zdict.as_deref())?;
                    let prefetched_data = shared.prefetched_data.clone().or_else(|| {
                        paged_of(&columns[col_idx]).and_then(|p| prefetched_data_for(col_idx, p))
                    });
                    col_metas[col_idx] = Some(V2ColMeta {
                        shared,
                        decomp,
                        prefetched_data,
                    });
                }
            }
        } else {
            let coalesce_whole_payload =
                morsel.page_range.is_none() && active_pages.len().saturating_mul(2) >= page_count;
            let mut p_meta_ranges: Vec<(u64, usize)> = Vec::new();
            let mut p_meta_slots: Vec<(usize, u8, Option<BlockSpan>)> = Vec::new();
            for &col_idx in &payload_cols {
                let chunk = &columns[col_idx];
                if let Some(p) = paged_of(chunk) {
                    charge_col(chunk, &mut charged)?;
                    if col_metas[col_idx].is_none() {
                        if let Some(pre_slice) =
                            prefetched_chunks.as_ref().and_then(|m| m.get(&col_idx))
                        {
                            let (data, idx, dict, fsst, zdict) =
                                slice_coalesced_paged_col(p, pre_slice.data())?;
                            raw_data[col_idx] = Some(data);
                            raw_idx[col_idx] = Some(idx);
                            raw_dict[col_idx] = dict;
                            raw_fsst[col_idx] = fsst;
                            raw_zdict[col_idx] = zdict;
                            self.scan_metrics
                                .bytes_read
                                .fetch_add(pre_slice.data().len() as u64, Ordering::Relaxed);
                            continue;
                        }
                        if let Some(contiguous_len) = check_coalesce_whole_col(p)
                            .filter(|_| coalesce_whole_payload && p.data_len <= (4 << 20))
                        {
                            p_meta_ranges.push((p.data_offset, contiguous_len));
                            p_meta_slots.push((col_idx, 4, None));
                        } else {
                            if let Some(d) = p.dict {
                                p_meta_ranges.push((d.offset, d.compressed_len as usize));
                                p_meta_slots.push((col_idx, 1, Some(d)));
                            }
                            if let Some(f) = p.fsst {
                                p_meta_ranges.push((f.offset, f.compressed_len as usize));
                                p_meta_slots.push((col_idx, 2, Some(f)));
                            }
                            if let Some(z) = p.zstd_dict {
                                p_meta_ranges.push((z.offset, z.compressed_len as usize));
                                p_meta_slots.push((col_idx, 3, Some(z)));
                            }
                            p_meta_ranges
                                .push((p.page_index.offset, p.page_index.compressed_len as usize));
                            p_meta_slots.push((col_idx, 0, Some(p.page_index)));
                        }
                    }
                }
            }
            if !p_meta_ranges.is_empty() {
                let (p_bytes, read_b) = self.reader.read_ranges_coalesced_with_gap(
                    &self.location,
                    &p_meta_ranges,
                    self.coalesce_gap(false),
                )?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(read_b, Ordering::Relaxed);
                for ((col_i, kind, span), bytes) in p_meta_slots.into_iter().zip(p_bytes) {
                    if kind == 4 {
                        let p = paged_of(&columns[col_i]).unwrap();
                        let (data, idx, dict, fsst, zdict) = slice_coalesced_paged_col(p, &bytes)?;
                        raw_data[col_i] = Some(data);
                        raw_idx[col_i] = Some(idx);
                        raw_dict[col_i] = dict;
                        raw_fsst[col_i] = fsst;
                        raw_zdict[col_i] = zdict;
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
            }
            for &col_idx in &payload_cols {
                if col_metas[col_idx].is_none() && raw_idx[col_idx].is_some() {
                    if let Some(p) = paged_of(&columns[col_idx]) {
                        let field = morsel.schema.field(col_idx);
                        let narrow_dec = p.is_narrow_decimal(&field.data_type);
                        let index = PageIndex::decode(
                            raw_idx[col_idx].as_ref().unwrap(),
                            p.page_count,
                            p.data_len,
                        )?;
                        register_page_layout(&mut page_row_starts, &index)?;
                        let dict = match &raw_dict[col_idx] {
                            Some(b) => Some(decode_dict_vector(b, &field.data_type, narrow_dec)?),
                            None => None,
                        };
                        let fsst = match &raw_fsst[col_idx] {
                            Some(b) => Some(Arc::new(FsstTable::deserialize(b)?)),
                            None => None,
                        };
                        let raw_z = raw_zdict[col_idx].take();
                        let decomp = V2PageDecompressor::new(raw_z.as_deref())?;
                        col_metas[col_idx] = Some(V2ColMeta {
                            shared: Arc::new(SharedColMeta {
                                index,
                                dict,
                                fsst,
                                raw_zdict: raw_z,
                                narrow_decimal_i64: narrow_dec,
                                prefetched_data: None,
                            }),
                            decomp,
                            prefetched_data: raw_data[col_idx].take(),
                        });
                    }
                }
            }
        }

        // Gather all non-prefetched payload page (or selective sub-block) reads into ONE
        // coalesced batch call. For `PageEncoding::SubBlocks` pages with selective predicates,
        // read ONLY the sub-block(s) intersecting surviving rows.
        enum PayloadSlotData {
            FullPage(Bytes),
            SubBlocks(Vec<(usize, Bytes)>),
        }
        let mut payload_raw: Vec<Option<Vec<PayloadSlotData>>> =
            (0..col_count).map(|_| None).collect();
        let mut all_p_ranges: Vec<(u64, usize)> = Vec::new();
        // Per-slot plan: `(col_idx, slot_idx, optional_sub_block_idx)`
        let mut range_targets: Vec<(usize, usize, Option<usize>)> = Vec::new();
        for &col_idx in &payload_cols {
            if let Some(meta) = &col_metas[col_idx] {
                if let Some(pre) = &meta.prefetched_data {
                    let slices: Vec<PayloadSlotData> = active_pages
                        .iter()
                        .map(|(p_idx, _, _)| {
                            let e = &meta.shared.index.pages[*p_idx];
                            let s = e.rel_offset as usize;
                            PayloadSlotData::FullPage(pre.slice(s..s + e.compressed_len as usize))
                        })
                        .collect();
                    payload_raw[col_idx] = Some(slices);
                } else {
                    let paged_meta = paged_of(&columns[col_idx]).unwrap();
                    let mut slots = Vec::with_capacity(active_pages.len());
                    for (slot, (p_idx, sel, _)) in active_pages.iter().enumerate() {
                        let e = &meta.shared.index.pages[*p_idx];
                        let use_selective_sb = e.encoding == PageEncoding::SubBlocks
                            && sel
                                .as_ref()
                                .is_some_and(|s| s.active_count() < e.num_rows as usize);
                        if use_selective_sb {
                            let s = sel.as_ref().unwrap();
                            let mut sb_row_start = 0usize;
                            for (sb_idx, sb) in e.sub_blocks.iter().enumerate() {
                                let sb_rows = sb.num_rows as usize;
                                let any_hit = (sb_row_start..sb_row_start + sb_rows)
                                    .any(|r| s.is_selected(r));
                                if any_hit {
                                    all_p_ranges.push((
                                        paged_meta.data_offset
                                            + u64::from(e.rel_offset)
                                            + u64::from(sb.rel_offset),
                                        sb.compressed_len as usize,
                                    ));
                                    range_targets.push((col_idx, slot, Some(sb_idx)));
                                }
                                sb_row_start += sb_rows;
                            }
                            slots.push(PayloadSlotData::SubBlocks(Vec::new()));
                        } else {
                            all_p_ranges.push((
                                paged_meta.data_offset + u64::from(e.rel_offset),
                                e.compressed_len as usize,
                            ));
                            range_targets.push((col_idx, slot, None));
                            slots.push(PayloadSlotData::FullPage(Bytes::new()));
                        }
                    }
                    payload_raw[col_idx] = Some(slots);
                }
            }
        }
        if !all_p_ranges.is_empty() {
            let gap = self.coalesce_gap(morsel.page_range.is_some());
            let (all_bytes, read_bytes) =
                self.reader
                    .read_ranges_coalesced_with_gap(&self.location, &all_p_ranges, gap)?;
            self.scan_metrics
                .bytes_read
                .fetch_add(read_bytes, Ordering::Relaxed);
            for ((col_idx, slot, sb_opt), bytes) in range_targets.into_iter().zip(all_bytes) {
                let slots = payload_raw[col_idx].as_mut().unwrap();
                match (&mut slots[slot], sb_opt) {
                    (PayloadSlotData::FullPage(dst), None) => *dst = bytes,
                    (PayloadSlotData::SubBlocks(vec), Some(sb_idx)) => vec.push((sb_idx, bytes)),
                    _ => unreachable!("mismatched payload slot kind"),
                }
            }
        }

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
            if sel.as_ref().is_some_and(|s| s.active_count() == 0) {
                continue;
            }
            let sparse_indices: Option<Vec<u32>> = sel.as_ref().and_then(|s| {
                let active = s.active_count();
                (active < p_rows && active.saturating_mul(4) < p_rows).then(|| s.to_indices())
            });
            for &col_idx in &payload_cols {
                if let Some(meta) = &mut col_metas[col_idx] {
                    let entry = &meta.shared.index.pages[p_idx];
                    let field = morsel.schema.field(col_idx);
                    let vec = match &payload_raw[col_idx].as_ref().unwrap()[slot] {
                        PayloadSlotData::FullPage(bytes) => {
                            if crc32fast::hash(bytes) != entry.crc32 {
                                exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
                            }
                            let vec = if entry.encoding == PageEncoding::SubBlocks {
                                let full = decode_v2_sub_blocks(
                                    bytes,
                                    entry,
                                    field,
                                    &mut meta.decomp,
                                    decomp_ctx,
                                    scratch,
                                )?;
                                match sparse_indices.as_deref() {
                                    Some(active_rows) => full.take(active_rows),
                                    None => full,
                                }
                            } else if let Some(active_rows) = sparse_indices.as_deref() {
                                let raw = meta.decomp.decompress(
                                    bytes,
                                    entry.uncompressed_len as usize,
                                    entry.codec,
                                    decomp_ctx,
                                )?;
                                decode_v2_page_selected(
                                    raw,
                                    entry,
                                    field,
                                    meta.shared.narrow_decimal_i64,
                                    meta.shared.dict.as_ref(),
                                    meta.shared.fsst.as_deref(),
                                    active_rows,
                                    scratch,
                                )?
                            } else if entry.encoding == PageEncoding::Plain
                                && matches!(
                                    field.data_type,
                                    goose_ir::DataType::Utf8 | goose_ir::DataType::Binary
                                )
                                && entry.codec != PageCodec::None
                            {
                                let owned = meta.decomp.decompress_owned(
                                    bytes,
                                    entry.uncompressed_len as usize,
                                    entry.codec,
                                    decomp_ctx,
                                )?;
                                decode_v2_plain_bytes_owned(
                                    owned,
                                    entry.num_rows as usize,
                                    &field.data_type,
                                    scratch,
                                )?
                            } else {
                                let raw = meta.decomp.decompress(
                                    bytes,
                                    entry.uncompressed_len as usize,
                                    entry.codec,
                                    decomp_ctx,
                                )?;
                                decode_v2_page(
                                    raw,
                                    entry,
                                    field,
                                    meta.shared.narrow_decimal_i64,
                                    meta.shared.dict.as_ref(),
                                    meta.shared.fsst.as_deref(),
                                    scratch,
                                )?
                            };
                            if !field.nullable
                                && vec.may_have_nulls()
                                && (0..vec.len()).any(|r| vec.is_null(r))
                            {
                                exn::bail!(IoError::data_corruption(
                                    "Invalid null in a nonnullable Goose column"
                                ));
                            }
                            vec
                        }
                        PayloadSlotData::SubBlocks(sb_bytes) => {
                            let mut sb_iter = sb_bytes.iter().peekable();
                            let mut parts = Vec::with_capacity(entry.sub_blocks.len());
                            for (sb_idx, sb) in entry.sub_blocks.iter().enumerate() {
                                if let Some((_, bytes)) =
                                    sb_iter.next_if(|&&(idx, _)| idx == sb_idx)
                                {
                                    let part = decode_sub_block_raw(
                                        bytes,
                                        sb,
                                        field,
                                        &mut meta.decomp,
                                        decomp_ctx,
                                        scratch,
                                    )?;
                                    if !field.nullable
                                        && part.may_have_nulls()
                                        && (0..sb.num_rows as usize).any(|r| part.is_null(r))
                                    {
                                        exn::bail!(IoError::data_corruption(
                                            "Invalid null in a nonnullable Goose column"
                                        ));
                                    }
                                    parts.push(part);
                                } else {
                                    parts.push(goose_vector::Vector::Constant(
                                        goose_vector::ConstantVector {
                                            value: goose_ir::ScalarValue::Null(
                                                field.data_type.clone(),
                                            ),
                                            len: sb.num_rows as usize,
                                        },
                                    ));
                                }
                            }
                            let combined = if parts.len() == 1 {
                                parts.pop().unwrap()
                            } else {
                                let refs: Vec<&goose_vector::Vector> = parts.iter().collect();
                                goose_vector::Vector::concat(&field.data_type, &refs)
                                    .map_err(IoError::from_vector)?
                            };
                            if let Some(active_rows) = sparse_indices.as_deref() {
                                combined.take(active_rows)
                            } else {
                                combined
                            }
                        }
                    };
                    decoded_cols[col_idx] = Some(Arc::new(vec));
                } else {
                    let full = legacy_cols[col_idx].as_ref().unwrap();
                    let sub = full.slice(row_start, p_rows);
                    let vec = if let Some(active_rows) = sparse_indices.as_deref() {
                        sub.take(active_rows)
                    } else {
                        sub
                    };
                    decoded_cols[col_idx] = Some(Arc::new(vec));
                }
            }
            let (batch, emit_direct) = if let Some(active_rows) = sparse_indices.as_deref() {
                // Sparse page (<25% selectivity): payload columns are already decoded densely
                // for `active_rows`; gather any already-decoded filter columns without building
                // a full-page batch or calling `batch.compact()`.
                let cols = morsel
                    .projection
                    .iter()
                    .map(|&i| {
                        let col = decoded_cols[i].as_ref().expect("decoded column");
                        if evaluated_col[i] {
                            Arc::new(col.take(active_rows))
                        } else {
                            col.clone()
                        }
                    })
                    .collect();
                let dense =
                    RowVector::new_with_rows(morsel.output_schema.clone(), cols, active_rows.len())
                        .map_err(IoError::from_vector)?;
                (dense, false)
            } else {
                let cols = morsel
                    .projection
                    .iter()
                    .map(|&i| decoded_cols[i].as_ref().expect("decoded column").clone())
                    .collect();
                let mut batch =
                    RowVector::new_with_rows(morsel.output_schema.clone(), cols, p_rows)
                        .map_err(IoError::from_vector)?;
                let mut emit_direct = false;
                if let Some(s) = sel {
                    let active = s.active_count();
                    if active < p_rows {
                        // High-selectivity page (>=25%): emit zero-copy with SelectionVector
                        // (matching Parquet), preserving DictionaryVector encodings and avoiding
                        // full-page compact() + RowVector::concat() copies.
                        batch = batch.with_selection(s);
                        emit_direct = true;
                    }
                }
                (batch, emit_direct)
            };
            if batch.active_rows() > 0 {
                if emit_direct || (pending.is_empty() && batch.num_rows >= target_batch_rows) {
                    if !flush_pending(&mut pending, &mut pending_rows, on_batch)? {
                        return Ok(());
                    }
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
        columns: &[ColumnChunkMeta],
        indices: &[usize],
        max_window_bytes: usize,
        charged: &mut usize,
    ) -> Result<Vec<Arc<goose_vector::Vector>>, IoError> {
        let total = indices
            .iter()
            .map(|&i| &columns[i])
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
                matches!(
                    chunk.layout,
                    ColumnLayout::Blocks {
                        codec: ColumnCodec::Uncompressed,
                        encoding: ColumnEncoding::Frame,
                        ..
                    }
                )
            })
        };
        let spans: Vec<_> = indices
            .iter()
            .map(|&i| &columns[i])
            .filter(|chunk| direct(chunk).is_none())
            .flat_map(|chunk| match &chunk.layout {
                ColumnLayout::Blocks { blocks, .. } => blocks.as_slice(),
                ColumnLayout::Paged(_) => &[],
            })
            .copied()
            .collect();
        let mut compressed = self.reader.blocks(&self.location, &spans)?.into_iter();
        let mut cols = Vec::with_capacity(indices.len());
        for &idx in indices {
            let field = morsel.schema.field(idx);
            let chunk = &columns[idx];
            let ColumnLayout::Blocks { encoding, .. } = chunk.layout else {
                exn::bail!(IoError::internal(
                    "decode_columns called on paged Goose column"
                ));
            };
            let slab = chunk.read_payload(direct(chunk), &mut compressed)?;
            let vector = if encoding == ColumnEncoding::Frame {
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
                Arc::new(encoding.decode_physical(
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

    fn compute_column_ndv(&self, index: usize) -> Option<CachedNdv> {
        use goose_ir::stats::Estimate;
        use goose_ir::stats::Provenance;
        use goose_ir::ScalarValue;

        let tv = self.table_view().ok()?;
        let total_rows = tv.loc.total_rows;
        let summary = tv.loc.column_summaries.get(index)?;
        let non_null_rows = total_rows.saturating_sub(summary.null_count);
        let has_null = summary.null_count > 0;
        let integer = |v: &ScalarValue| match v {
            ScalarValue::Date32(n) => Some(i128::from(*n)),
            _ => v.as_integer(),
        };

        let is_const = summary.min.as_ref().is_some_and(|lo| {
            !matches!(lo, ScalarValue::Float32(_) | ScalarValue::Float64(_))
                && summary.max.as_ref() == Some(lo)
        });
        if non_null_rows == 0 {
            return Some(CachedNdv {
                including_null: Estimate::Exact {
                    value: u64::from(has_null),
                    source: Provenance::NativeCatalog,
                },
                non_null: Estimate::Exact {
                    value: 0,
                    source: Provenance::NativeCatalog,
                },
            });
        }
        if is_const {
            return Some(CachedNdv {
                including_null: Estimate::Exact {
                    value: 1 + u64::from(has_null),
                    source: Provenance::NativeCatalog,
                },
                non_null: Estimate::Exact {
                    value: 1,
                    source: Provenance::NativeCatalog,
                },
            });
        }

        let span = summary
            .min
            .as_ref()
            .and_then(integer)
            .zip(summary.max.as_ref().and_then(integer))
            .and_then(|(lo, hi)| crate::stats::integer_domain_span(lo, hi));
        let non_null_limit = span.unwrap_or(non_null_rows).min(non_null_rows);
        let incl_limit = non_null_limit
            .saturating_add(u64::from(has_null))
            .min(total_rows);

        // 1. Single-stripe tables with an exact per-stripe distinct count know the exact table NDV
        //    directly without HLL estimation error (e.g. small dimension tables).
        let num_stripes = tv.num_stripes();
        if num_stripes == 1 {
            if let Ok(sv) = tv.stripe(0) {
                if let Ok(col) = sv.column(index) {
                    if let Some(DistinctCount::Exact(exact_nn)) = col.distinct_count() {
                        let nn = exact_nn.clamp(1, non_null_limit.max(1));
                        let inc = nn
                            .saturating_add(u64::from(has_null))
                            .min(incl_limit.max(1));
                        return Some(CachedNdv {
                            including_null: Estimate::Exact {
                                value: inc,
                                source: Provenance::NativeCatalog,
                            },
                            non_null: Estimate::Exact {
                                value: nn,
                                source: Provenance::NativeCatalog,
                            },
                        });
                    }
                }
            }
        }

        // 2. For multi-stripe tables, probe up to 4 stripes for exact per-stripe distinct counts:
        //    the table NDV is mathematically >= max(stripe exact NDV), and when that lower bound
        //    reaches `non_null_limit` (e.g. integer FK covering its full domain span), the table
        //    NDV is proven exact.
        let mut max_stripe_exact = 0u64;
        for s_idx in 0..num_stripes.min(4) {
            if let Ok(sv) = tv.stripe(s_idx) {
                if let Ok(col) = sv.column(index) {
                    if let Some(DistinctCount::Exact(n)) = col.distinct_count() {
                        max_stripe_exact = max_stripe_exact.max(n);
                        if max_stripe_exact >= non_null_limit {
                            break;
                        }
                    }
                }
            }
        }
        if max_stripe_exact > 0 && max_stripe_exact >= non_null_limit {
            let nn = non_null_limit.max(1);
            let inc = nn
                .saturating_add(u64::from(has_null))
                .min(incl_limit.max(1));
            return Some(CachedNdv {
                including_null: Estimate::Exact {
                    value: inc,
                    source: Provenance::NativeCatalog,
                },
                non_null: Estimate::Exact {
                    value: nn,
                    source: Provenance::NativeCatalog,
                },
            });
        }

        if let Some(hll) = &summary.hll {
            if let Some(est) = TableHll::estimate_slice(&hll.regs) {
                let nn_point = est.max(max_stripe_exact).clamp(1, non_null_limit.max(1));
                // Align with Parquet's dictionary-group NDV semantics: high-cardinality keys
                // (> MAX_DICT_CARD) and near-unique columns report `Estimate::Upper { limit }`
                // for integer/date spans and `None` for non-integer columns.
                if nn_point > 4_096
                    || nn_point.saturating_mul(10) >= non_null_rows.saturating_mul(8)
                {
                    if span.is_some() {
                        return Some(CachedNdv {
                            including_null: Estimate::Upper {
                                limit: incl_limit,
                                source: Provenance::NativeCatalog,
                            },
                            non_null: Estimate::Upper {
                                limit: non_null_limit,
                                source: Provenance::NativeCatalog,
                            },
                        });
                    }
                    return None;
                }
                let inc_point = nn_point
                    .saturating_add(u64::from(has_null))
                    .min(incl_limit.max(1));
                return Some(CachedNdv {
                    including_null: Estimate::Capped {
                        point: inc_point,
                        point_source: Provenance::Distribution,
                        limit: incl_limit,
                        limit_source: Provenance::NativeCatalog,
                    },
                    non_null: Estimate::Capped {
                        point: nn_point,
                        point_source: Provenance::Distribution,
                        limit: non_null_limit,
                        limit_source: Provenance::NativeCatalog,
                    },
                });
            }
        }
        if span.is_some() {
            return Some(CachedNdv {
                including_null: Estimate::Upper {
                    limit: incl_limit,
                    source: Provenance::NativeCatalog,
                },
                non_null: Estimate::Upper {
                    limit: non_null_limit,
                    source: Provenance::NativeCatalog,
                },
            });
        }
        None
    }

    fn compute_sorted_stripe_bounds(&self, index: usize) -> Option<SortedStripeBounds> {
        let tv = self.table_view().ok()?;
        let num_stripes = tv.num_stripes();
        if num_stripes < 8 {
            return None;
        }
        let mut mins = Vec::with_capacity(num_stripes);
        let mut maxs = Vec::with_capacity(num_stripes);
        let mut prefix_pages = Vec::with_capacity(num_stripes + 1);
        prefix_pages.push(0u64);
        let mut prev_lo = i128::MIN;
        let mut prev_hi = i128::MIN;
        for s_idx in 0..num_stripes {
            let sv = tv.stripe(s_idx).ok()?;
            let col = sv.column(index).ok()?;
            let st = col.stats(&self.schema.field(index).data_type).ok()?;
            let lo = scalar_to_ordered_i128(st.min.as_ref()?)?;
            let hi = scalar_to_ordered_i128(st.max.as_ref()?)?;
            if lo > hi || (s_idx > 0 && (lo < prev_lo || hi < prev_hi)) {
                return None;
            }
            prev_lo = lo;
            prev_hi = hi;
            mins.push(lo);
            maxs.push(hi);
            let mut p_cnt = 0u64;
            for c_idx in 0..sv.num_columns() {
                if let Ok(Some(p)) = sv.column(c_idx).and_then(|c| c.paged_meta()) {
                    p_cnt = u64::from(p.page_count);
                    break;
                }
            }
            prefix_pages.push(prefix_pages.last().copied().unwrap_or(0) + p_cnt);
        }
        if mins[0] >= mins[num_stripes - 1] || maxs[0] >= maxs[num_stripes - 1] {
            return None;
        }
        Some(SortedStripeBounds {
            mins,
            maxs,
            prefix_pages,
        })
    }

    fn sorted_stripe_bounds(&self, index: usize) -> Option<&SortedStripeBounds> {
        self.sorted_bounds_cache
            .get(index)?
            .get_or_init(|| self.compute_sorted_stripe_bounds(index))
            .as_ref()
    }

    fn cached_ndv(&self, index: usize) -> Option<CachedNdv> {
        *self
            .ndv_cache
            .get(index)?
            .get_or_init(|| self.compute_column_ndv(index))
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
        let tv = self.table_view().ok()?;
        let cols: Vec<usize> = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.len()).collect());
        if filters.is_empty() {
            let mut bytes = 0u64;
            for &idx in &cols {
                if let Some(sum) = tv.loc.column_summaries.get(idx) {
                    bytes = bytes.saturating_add(sum.storage_bytes);
                }
            }
            return Some(bytes);
        }
        let mut bytes = 0u64;
        for s_idx in 0..tv.num_stripes() {
            let sv = tv.stripe(s_idx).ok()?;
            if self.prune(sv, filters).unwrap_or(false) {
                continue;
            }
            for &idx in &cols {
                if let Ok(col) = sv.column(idx) {
                    bytes = bytes.saturating_add(col.storage_bytes());
                }
            }
        }
        Some(bytes)
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        Some(self.table_view().ok()?.loc.total_rows)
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
        if !gm.predicates.is_empty() || gm.page_range.is_some() {
            return None;
        }
        let local_idx = *gm.projection.get(output)?;
        let field = gm.schema.fields.get(local_idx)?;
        if !matches!(
            field.data_type,
            goose_ir::DataType::Int32 | goose_ir::DataType::Int64
        ) {
            return None;
        }
        let stripe_col = *gm.needed_cols.get(local_idx)?;
        let sv = gm
            .catalog
            .stripe_by_loc(gm.stripe_run, gm.stripe_local_idx)
            .ok()?;
        let st = sv.column(stripe_col).ok()?.stats(&field.data_type).ok()?;
        if st.null_count != Some(0) {
            return None;
        }
        let lo = i64::try_from(st.min?.as_integer()?).ok()?;
        let hi = i64::try_from(st.max?.as_integer()?).ok()?;
        (lo <= hi).then_some((lo, hi))
    }

    fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
        self.schema.fields.get(index)?;
        Some(
            self.table_view()
                .ok()?
                .loc
                .column_summaries
                .get(index)?
                .logical_bytes,
        )
    }

    fn column_stats(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
        let index = self.schema.index_of(name)?;
        self.stats_cache
            .get(index)?
            .get_or_init(|| {
                let tv = self.table_view().ok()?;
                let sum = tv.loc.column_summaries.get(index)?;
                let mut stats = crate::stats::planning_stats(std::iter::once(Some((
                    tv.loc.total_rows,
                    crate::stats::ColumnStats {
                        min: sum.min.clone(),
                        max: sum.max.clone(),
                        null_count: Some(sum.null_count),
                    },
                ))))?;
                stats.distinct_count = self.cached_ndv(index).map(|n| n.including_null);
                Some(stats)
            })
            .clone()
    }

    fn distinct_estimate(&self, name: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        let index = self.schema.index_of(name)?;
        Some(self.cached_ndv(index)?.including_null)
    }

    fn equi_join_distinct_estimate(&self, name: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        let index = self.schema.index_of(name)?;
        Some(self.cached_ndv(index)?.non_null)
    }

    fn estimated_equality_rows(&self, name: &str, value: &goose_ir::ScalarValue) -> Option<f64> {
        let index = self.schema.index_of(name)?;
        if value.is_null()
            || value.data_type().is_float()
            || self.schema.field(index).data_type != value.data_type()
        {
            return None;
        }
        let tv = self.table_view().ok()?;
        let mut selected = 0.0f64;
        for s_idx in 0..tv.num_stripes() {
            let sv = tv.stripe(s_idx).ok()?;
            let col = sv.column(index).ok()?;
            let st = col.stats(&self.schema.field(index).data_type).ok()?;
            let rows = sv.num_rows().checked_sub(st.null_count?)?;
            if rows == 0 {
                continue;
            }
            let (lo, hi) = (st.min.as_ref()?, st.max.as_ref()?);
            if !value.sql_partial_cmp(lo)?.is_lt() && !value.sql_partial_cmp(hi)?.is_gt() {
                let ndv = if lo == hi {
                    1
                } else {
                    match col.distinct_count()? {
                        DistinctCount::Exact(n) | DistinctCount::Approximate(n) => n,
                    }
                };
                selected += rows as f64 / ndv.max(1) as f64;
            }
        }
        Some(selected)
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.table_view().ok()?.loc.total_storage_bytes)
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        Some(goose_ir::stats::Estimate::Exact {
            value: self.table_view().ok()?.loc.total_rows,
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
        let tv = self.table_view()?;
        let mut kept_stripes = Vec::new();
        let mut pre_pruned = self.pre_pruned;
        let mut total_rows = 0u64;
        let mut total_storage_bytes = 0u64;
        for s_idx in 0..tv.num_stripes() {
            let sv = tv.stripe(s_idx)?;
            if self.prune(sv, filters)? {
                pre_pruned += 1;
            } else {
                let owned = sv.to_owned_meta(&self.schema)?;
                total_rows = total_rows.saturating_add(owned.num_rows);
                for c in &owned.columns {
                    total_storage_bytes = total_storage_bytes.saturating_add(c.storage_bytes());
                }
                kept_stripes.push(owned);
            }
        }
        let mut mini = OwnedCatalog::default();
        let entry = OwnedTableEntry {
            name: self.table_name.clone(),
            schema: tv.loc.schema.clone(),
            next_stripe_id: tv.loc.next_stripe_id,
            total_rows,
            total_storage_bytes,
            stripes: kept_stripes,
            column_summaries: vec![MergedColumnSummary::default(); self.schema.len()],
            options: GooseWriteOptions::default(),
            metadata: BTreeMap::new(),
            sort_keys: Vec::new(),
        };
        mini.tables.insert(self.table_name.clone(), entry);
        let catalog_fb = encode_snapshot_fb(&mini)?;
        let scan = GooseStageScan {
            location: self.location.clone(),
            table_name: self.table_name.clone(),
            data_end: self.data_end,
            pre_pruned,
            catalog_fb,
        };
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
        morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_for_drivers(projection, filters, &[], morsel_size, 1)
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
        morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_for_drivers(projection, filters, runtime_filters, morsel_size, 1)
    }

    fn plan_morsels_for_drivers(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        _morsel_size: usize,
        drivers: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let tv = self.table_view()?;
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
        let num_stripes = tv.num_stripes();
        let mut stats = ScanPlanStats {
            total_files: num_stripes.saturating_add(self.pre_pruned),
            pruned_files: self.pre_pruned,
            ..Default::default()
        };
        struct SurvivingStripe {
            run: StripeRun,
            local_idx: usize,
            stripe_id: u64,
            num_rows: usize,
            est_bytes: u64,
            /// Common page count across all needed columns when every needed column uses `Paged`
            /// layout with `>= 2` pages (eligible for sub-stripe page-range morsel splitting).
            split_pages: Option<usize>,
        }
        // Narrow the stripe scan window in O(log S) when any conjunctive predicate targets a
        // column with monotonic non-decreasing stripe bounds.
        let mut stripe_lo = 0usize;
        let mut stripe_hi = num_stripes;
        let mut bounds_for_pages: Option<&SortedStripeBounds> = None;
        if num_stripes >= 8 && !predicates.is_empty() {
            for (local_col, preds) in &predicates {
                let orig_col = needed[*local_col];
                let col_type = &self.schema.field(orig_col).data_type;
                let Some((lo_b, hi_b)) = extract_ordered_i128_bounds(preds, col_type) else {
                    continue;
                };
                if let Some(sb) = self.sorted_stripe_bounds(orig_col) {
                    bounds_for_pages = Some(sb);
                    if let (Some(l), Some(h)) = (lo_b, hi_b) {
                        if l > h {
                            stripe_lo = num_stripes;
                            stripe_hi = num_stripes;
                            break;
                        }
                    }
                    if let Some(l) = lo_b {
                        let c_lo = sb.maxs.partition_point(|&mx| mx < l);
                        stripe_lo = stripe_lo.max(c_lo);
                    }
                    if let Some(h) = hi_b {
                        let c_hi = sb.mins.partition_point(|&mn| mn <= h);
                        stripe_hi = stripe_hi.min(c_hi);
                    }
                    if stripe_lo >= stripe_hi {
                        stripe_lo = num_stripes;
                        stripe_hi = num_stripes;
                        break;
                    }
                }
            }
        }
        if let Some(sb) = bounds_for_pages {
            let skipped_stripes = stripe_lo + (num_stripes - stripe_hi);
            if skipped_stripes > 0 {
                stats.pruned_files += skipped_stripes;
                let skipped_pages = sb.prefix_pages[stripe_lo]
                    + (sb.prefix_pages[num_stripes] - sb.prefix_pages[stripe_hi]);
                if skipped_pages > 0 {
                    self.scan_metrics
                        .total_pages
                        .fetch_add(skipped_pages, Ordering::Relaxed);
                    self.scan_metrics
                        .pruned_pages
                        .fetch_add(skipped_pages, Ordering::Relaxed);
                }
            }
        }

        let mut surviving = Vec::with_capacity(stripe_hi.saturating_sub(stripe_lo));
        for s_idx in stripe_lo..stripe_hi {
            let (run, local_idx) = tv.locate_stripe(s_idx)?;
            let sv = self.catalog.stripe_by_loc(run, local_idx)?;
            if self.prune(sv, &combined)? {
                stats.pruned_files += 1;
                for c_idx in 0..sv.num_columns() {
                    if let Ok(Some(p)) = sv.column(c_idx).and_then(|c| c.paged_meta()) {
                        let p_cnt = u64::from(p.page_count);
                        self.scan_metrics
                            .total_pages
                            .fetch_add(p_cnt, Ordering::Relaxed);
                        self.scan_metrics
                            .pruned_pages
                            .fetch_add(p_cnt, Ordering::Relaxed);
                        break;
                    }
                }
                continue;
            }
            let mut est_bytes = 0u64;
            let mut split_pages: Option<usize> = None;
            let mut all_paged_splittable = !needed.is_empty();
            for &col_i in &needed {
                let col_v = sv.column(col_i)?;
                est_bytes = est_bytes.saturating_add(col_v.storage_bytes());
                if all_paged_splittable {
                    if let Ok(Some(p)) = col_v.paged_meta() {
                        let pc = p.page_count as usize;
                        if pc == 0 {
                            all_paged_splittable = false;
                        } else if let Some(prev) = split_pages {
                            if prev != pc {
                                all_paged_splittable = false;
                            }
                        } else {
                            split_pages = Some(pc);
                        }
                    } else {
                        all_paged_splittable = false;
                    }
                }
            }
            stats.bytes_scanned = stats.bytes_scanned.saturating_add(est_bytes);
            surviving.push(SurvivingStripe {
                run,
                local_idx,
                stripe_id: sv.stripe_id(),
                num_rows: sv.num_rows() as usize,
                est_bytes,
                split_pages: all_paged_splittable.then_some(split_pages).flatten(),
            });
        }

        // Mirror Parquet's `parallel_row_group_threshold(drivers) = 2 * drivers`: when fewer
        // stripes survive than needed to saturate drivers, split paged stripes along aligned
        // page boundaries into disjoint `[p_start..p_end)` morsels.
        let target_morsels = if drivers <= 1 || drivers == usize::MAX {
            0
        } else {
            drivers.saturating_mul(2)
        };
        let is_single_stripe_eq_lookup = surviving.len() == 1
            && predicates.iter().any(|(_, ps)| {
                ps.iter().any(|p| {
                    matches!(
                        p,
                        EarlyPredicate::Cmp {
                            op: goose_ir::BinaryOp::Eq,
                            ..
                        }
                    )
                })
            });
        let split_stride: Option<usize> = if target_morsels > surviving.len()
            && !surviving.is_empty()
            && !is_single_stripe_eq_lookup
            && surviving
                .iter()
                .any(|s| s.split_pages.is_some_and(|p| p >= 2))
        {
            let total_pages: usize = surviving.iter().map(|s| s.split_pages.unwrap_or(1)).sum();
            let min_grain = if matches!(self.reader, LocationReader::Local(_)) {
                1
            } else {
                4
            };
            Some(total_pages.div_ceil(target_morsels).max(min_grain))
        } else {
            None
        };

        let mut morsels = Vec::with_capacity(surviving.len().max(target_morsels));
        let remote_store = match &self.reader {
            LocationReader::Remote(store)
                if self.scan_options.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced
                    && !needed.is_empty()
                    && !(surviving.len() == 1 && is_single_stripe_eq_lookup) =>
            {
                Some(Arc::clone(store))
            }
            _ => None,
        };
        let mut prefetch_plans: Vec<RgPrefetchPlan> = if remote_store.is_some() {
            Vec::with_capacity(surviving.len())
        } else {
            Vec::new()
        };
        let mut morsel_slot_ids: Vec<Option<usize>> = if remote_store.is_some() {
            Vec::with_capacity(surviving.len().max(target_morsels))
        } else {
            Vec::new()
        };
        let mut pred_local_cols: Vec<usize> = predicates.iter().map(|(ci, _)| *ci).collect();
        pred_local_cols.sort_unstable();
        pred_local_cols.dedup();
        let max_col_prefetch_bytes = self.scan_options.max_prefetch_bytes.max(16 << 20);

        for s in surviving {
            let morsel_count = match (split_stride, s.split_pages) {
                (Some(stride), Some(p_cnt)) if p_cnt > stride => p_cnt.div_ceil(stride),
                _ => 1,
            };
            let slot_id = if remote_store.is_some() {
                let sv = self.catalog.stripe_by_loc(s.run, s.local_idx)?;
                let prefetch_all = predicates.is_empty()
                    || estimate_stripe_surviving_rows(
                        sv,
                        &needed,
                        &self.schema,
                        &predicates,
                        s.num_rows,
                    ) >= 1.0;
                let mut plan_cols: Vec<(usize, u64, usize)> = Vec::new();
                if prefetch_all {
                    for (local_i, &orig_col) in needed.iter().enumerate() {
                        if let Ok(Some(p)) = sv.column(orig_col).and_then(|c| c.paged_meta()) {
                            if let Some(contiguous_len) = check_coalesce_whole_col(&p)
                                .filter(|&len| len <= max_col_prefetch_bytes)
                            {
                                plan_cols.push((local_i, p.data_offset, contiguous_len));
                            }
                        }
                    }
                } else {
                    for &local_i in &pred_local_cols {
                        let orig_col = needed[local_i];
                        if let Ok(Some(p)) = sv.column(orig_col).and_then(|c| c.paged_meta()) {
                            if let Some(contiguous_len) = check_coalesce_whole_col(&p)
                                .filter(|&len| len <= max_col_prefetch_bytes)
                            {
                                plan_cols.push((local_i, p.data_offset, contiguous_len));
                            }
                        }
                    }
                }
                if plan_cols.is_empty() {
                    None
                } else {
                    let id = prefetch_plans.len();
                    prefetch_plans.push(RgPrefetchPlan {
                        file_key: self.location.clone(),
                        file_len: self.data_end,
                        cols: plan_cols,
                        morsel_count,
                    });
                    Some(id)
                }
            } else {
                None
            };

            if let (Some(stride), Some(p_cnt)) = (split_stride, s.split_pages) {
                if p_cnt > stride {
                    let shared_meta = Arc::new(SharedStripeMeta {
                        cols: std::sync::Mutex::new(vec![None; needed.len()]),
                        remaining_morsels: std::sync::atomic::AtomicUsize::new(morsel_count),
                    });
                    let mut p_start = 0usize;
                    while p_start < p_cnt {
                        let p_end = (p_start + stride).min(p_cnt);
                        let frac_pages = p_end - p_start;
                        let sub_rows = ((s.num_rows as u128 * frac_pages as u128) / p_cnt as u128)
                            .max(1) as usize;
                        let sub_bytes =
                            ((u128::from(s.est_bytes) * frac_pages as u128) / p_cnt as u128) as u64;
                        if remote_store.is_some() {
                            morsel_slot_ids.push(slot_id);
                        }
                        morsels.push(GooseMorsel {
                            location: self.location.clone(),
                            catalog: self.catalog.clone(),
                            stripe_run: s.run,
                            stripe_local_idx: s.local_idx,
                            stripe_id: s.stripe_id,
                            num_rows: s.num_rows,
                            estimated_rows: sub_rows,
                            page_range: Some((p_start, p_end)),
                            shared_meta: Some(Arc::clone(&shared_meta)),
                            shared_released: AtomicBool::new(false),
                            prefetch: None,
                            estimated_bytes: sub_bytes,
                            needed_cols: needed.clone(),
                            schema: schema.clone(),
                            predicates: predicates.clone(),
                            projection: projection.clone(),
                            output_schema: output_schema.clone(),
                        });
                        p_start = p_end;
                    }
                    continue;
                }
            }
            if remote_store.is_some() {
                morsel_slot_ids.push(slot_id);
            }
            morsels.push(GooseMorsel {
                location: self.location.clone(),
                catalog: self.catalog.clone(),
                stripe_run: s.run,
                stripe_local_idx: s.local_idx,
                stripe_id: s.stripe_id,
                num_rows: s.num_rows,
                estimated_rows: s.num_rows,
                page_range: None,
                shared_meta: None,
                shared_released: AtomicBool::new(false),
                prefetch: None,
                estimated_bytes: s.est_bytes,
                needed_cols: needed.clone(),
                schema: schema.clone(),
                predicates: predicates.clone(),
                projection: projection.clone(),
                output_schema: output_schema.clone(),
            });
        }

        if let Some(store) = remote_store {
            if !prefetch_plans.is_empty() {
                let hub = MorselPrefetchHub::new_deferred(
                    store,
                    self.scan_options.clone(),
                    prefetch_plans,
                );
                for (gm, slot_opt) in morsels.iter_mut().zip(morsel_slot_ids) {
                    if let Some(slot_id) = slot_opt {
                        gm.prefetch = Some(hub.new_ticket(slot_id));
                    }
                }
            }
        }
        let morsels: Vec<IoMorsel> = morsels.into_iter().map(IoMorsel::custom).collect();
        stats.total_row_groups = stats.total_files;
        stats.pruned_row_groups = stats.pruned_files;
        Ok((morsels, stats))
    }

    fn arm_morsels(&self, morsels: &[IoMorsel]) {
        for morsel in morsels {
            if let Some(gm) = morsel.downcast_custom::<GooseMorsel>() {
                if let Some(ticket) = &gm.prefetch {
                    ticket.arm();
                }
            }
        }
    }

    fn release_morsel(&self, morsel: &IoMorsel) {
        if let Some(gm) = morsel.downcast_custom::<GooseMorsel>() {
            gm.release_resources();
        }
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
        let columns = self.morsel_columns(gm)?;
        if columns
            .iter()
            .any(|c| matches!(c.layout, ColumnLayout::Paged(_)))
        {
            return self.read_v2_stripe_streaming(
                gm,
                &columns,
                batch_size,
                max_window_bytes,
                on_batch,
            );
        }
        let batch = self.read_stripe(morsel, max_window_bytes)?;
        if batch.num_rows > 0 {
            crate::table_source::emit_window(batch, batch_size.max(1), on_batch)?;
        }
        Ok(())
    }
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

    pub(crate) fn finish(mut self) -> Result<(W, u64, u64), IoError> {
        self.stripes
            .flush_to_table(&mut self.out, &mut self.table)?;
        let mut catalog = OwnedCatalog::default();
        catalog.tables.insert(FRAGMENT_TABLE.into(), self.table);
        let payload = encode_snapshot_fb(&catalog)?;
        let root = write_footer(&mut self.out, 1, &payload)?;
        write_slot(&mut self.out, root)?;
        self.out.flush().map_err(io_error)?;
        Ok((self.out, self.rows, root.committed_len))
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
            match &mut col.layout {
                ColumnLayout::Paged(paged) => {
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
                }
                ColumnLayout::Blocks { blocks, .. } => {
                    let chunks = reader.blocks(key, blocks)?;
                    for (block, bytes) in blocks.iter_mut().zip(chunks) {
                        block.verify(&bytes)?;
                        block.offset = out.stream_position().map_err(io_error)?;
                        out.write_all(&bytes).map_err(io_error)?;
                    }
                }
            }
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

fn publish_remote_drop(store: &OpenDalObjectStore, key: &str, name: &str) -> Result<(), IoError> {
    let etag = block_on_io(store.write_etag(key))?;
    let old = etag
        .as_ref()
        .map(|tag| block_on_io(store.read_if_match(key, tag)))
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
    let etag = block_on_io(store.write_etag(key))?;
    let old = etag
        .as_ref()
        .map(|tag| block_on_io(store.read_if_match(key, tag)))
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
    .and_then(|data| match etag {
        Some(tag) => block_on_io(store.write_if_match(key, &tag, data)),
        None => block_on_io(store.write_if_not_exists(key, data)),
    });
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
