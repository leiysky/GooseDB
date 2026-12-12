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
use std::collections::HashSet;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::Path;
use std::sync::Arc;

use roaring::RoaringTreemap;
use serde::Deserialize;
use serde::Serialize;

use crate::CacheHint;
use crate::error::IoError;
use crate::local_io::AdmittedFile;
use crate::object_store::ObjectStore;

pub(super) const PUFFIN_MAGIC: &[u8; 4] = b"PFA1";
const DV_MAGIC: [u8; 4] = [0xD1, 0xD3, 0x39, 0x64];
const ROARING_COOKIE_NO_RUNS: u32 = 12346;
const ROARING_COOKIE_WITH_RUNS: u32 = 12347;
const ARRAY_MAX_CARDINALITY: usize = 4096;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct PuffinBlobMetadata {
    #[serde(rename = "type")]
    blob_type: String,
    fields: Vec<i32>,
    snapshot_id: i64,
    sequence_number: i64,
    offset: i64,
    length: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    compression_codec: Option<String>,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
struct PuffinFooter {
    blobs: Vec<PuffinBlobMetadata>,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

/// Describes a single Deletion Vector blob written inside an Apache Iceberg v3 Puffin file.
#[derive(Debug, Clone)]
pub struct WrittenDeletionVector {
    pub referenced_data_file: String,
    pub content_offset: i64,
    pub content_size_in_bytes: i64,
    pub cardinality: u64,
}

/// Writes one or more Iceberg v3 `deletion-vector-v1` blobs into a spec-compliant Puffin file.
///
/// Each item in `deletes_by_file` is `(referenced_data_file_path, deleted_row_positions)`.
pub fn write_puffin_deletion_vectors(
    path: &Path,
    _snapshot_id: i64,
    _sequence_number: i64,
    deletes_by_file: &[(String, Vec<u64>)],
) -> exn::Result<Vec<WrittenDeletionVector>, IoError> {
    let mut references = HashSet::new();
    for (reference, positions) in deletes_by_file {
        if !positions.is_empty() && !references.insert(reference) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "More than one deletion vector references the same data file",
            )));
        }
        if positions.iter().any(|&pos| pos > i64::MAX as u64) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Deletion vector row positions must fit in a non-negative i64",
            )));
        }
    }
    // A bare file name has an empty parent; it lives in the working directory.
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| {
            IoError::data_corruption(format!("Failed to create {}: {e}", parent.display()))
        })?;
    }

    // Assemble the file in memory and publish it atomically, so a failed or interrupted
    // write never leaves a truncated Puffin file at a path a manifest may reference.
    let mut file = PUFFIN_MAGIC.to_vec();

    let mut offset: i64 = PUFFIN_MAGIC.len() as i64;
    let mut blobs_meta = Vec::with_capacity(deletes_by_file.len());
    let mut written = Vec::with_capacity(deletes_by_file.len());

    for (ref_file, positions) in deletes_by_file {
        let mut unique = positions.clone();
        unique.sort_unstable();
        unique.dedup();
        if unique.is_empty() {
            continue;
        }
        let blob = encode_deletion_vector_v1(&unique)?;
        let blob_len = blob.len() as i64;
        file.extend_from_slice(&blob);

        let mut props = BTreeMap::new();
        props.insert("referenced-data-file".to_string(), ref_file.clone());
        props.insert("cardinality".to_string(), unique.len().to_string());

        blobs_meta.push(PuffinBlobMetadata {
            blob_type: "deletion-vector-v1".to_string(),
            fields: Vec::new(),
            // Puffin v1 records these as unknown for deletion-vector blobs.
            snapshot_id: -1,
            sequence_number: -1,
            offset,
            length: blob_len,
            compression_codec: None,
            properties: props,
        });

        written.push(WrittenDeletionVector {
            referenced_data_file: ref_file.clone(),
            content_offset: offset,
            content_size_in_bytes: blob_len,
            cardinality: unique.len() as u64,
        });
        offset += blob_len;
    }

    let footer = PuffinFooter {
        blobs: blobs_meta,
        properties: BTreeMap::new(),
    };
    let footer_json = serde_json::to_vec(&footer)
        .map_err(|e| IoError::data_corruption(format!("Failed to serialize Puffin footer: {e}")))?;
    let footer_len = u32::try_from(footer_json.len())
        .map_err(|_| IoError::data_corruption("Puffin footer exceeds u32 size"))?;
    file.extend_from_slice(PUFFIN_MAGIC);
    file.extend_from_slice(&footer_json);
    file.extend_from_slice(&footer_len.to_le_bytes());
    file.extend_from_slice(&0u32.to_le_bytes()); // flags = 0 (uncompressed footer)
    file.extend_from_slice(PUFFIN_MAGIC);
    AdmittedFile::replace_file(path, &file).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to write Puffin DV file {}: {e}",
            path.display()
        ))
    })?;

    Ok(written)
}

/// Reads an Iceberg v3 `deletion-vector-v1` blob from a local Puffin file at the given byte range
/// into a compact 64-bit Roaring bitmap ([`RoaringTreemap`]).
pub fn read_puffin_deletion_vector(
    path: &Path,
    content_offset: i64,
    content_size_in_bytes: i64,
) -> exn::Result<RoaringTreemap, IoError> {
    let (start, size, end) = validate_puffin_dv_bounds(content_offset, content_size_in_bytes)?;
    let mut file = AdmittedFile::open(path).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to open Puffin DV file {}: {e}",
            path.display()
        ))
    })?;
    let file_len = file
        .metadata()
        .map_err(|e| IoError::data_corruption(format!("Puffin stat failed: {e}")))?
        .len();
    if file_len < 20 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin file",
        )));
    }
    let mut magic = [0u8; 4];
    file.read_exact(&mut magic)
        .map_err(|e| IoError::data_corruption(format!("Failed to read Puffin magic: {e}")))?;
    if &magic != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin file magic",
        )));
    }
    let mut tail = [0u8; 12];
    file.seek(SeekFrom::End(-12))
        .map_err(|e| IoError::data_corruption(format!("Puffin footer seek failed: {e}")))?;
    file.read_exact(&mut tail)
        .map_err(|e| IoError::data_corruption(format!("Puffin footer read failed: {e}")))?;
    let footer_start = validate_puffin_tail(&tail, file_len, end)?;
    file.seek(SeekFrom::Start(footer_start))
        .map_err(|e| IoError::data_corruption(format!("Puffin footer seek failed: {e}")))?;
    file.read_exact(&mut magic)
        .map_err(|e| IoError::data_corruption(format!("Puffin footer read failed: {e}")))?;
    if &magic != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin footer prefix",
        )));
    }
    file.seek(SeekFrom::Start(start))
        .map_err(|e| IoError::data_corruption(format!("Puffin DV seek failed: {e}")))?;
    let mut blob = Vec::new();
    blob.try_reserve_exact(size).map_err(|e| {
        IoError::data_corruption(format!("Could not allocate Puffin DV buffer: {e}"))
    })?;
    file.take(size as u64)
        .read_to_end(&mut blob)
        .map_err(|e| IoError::data_corruption(format!("Puffin DV read failed: {e}")))?;
    if blob.len() != size {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin DV blob",
        )));
    }
    decode_deletion_vector_v1(&blob)
}

/// Fetches raw Iceberg v3 `deletion-vector-v1` blob bytes asynchronously from an [`ObjectStore`]
/// without performing Roaring decoding on the async I/O runtime.
pub(crate) async fn fetch_puffin_dv_blob_async(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    content_offset: i64,
    content_size_in_bytes: i64,
) -> exn::Result<bytes::Bytes, IoError> {
    let (start, size, end) = validate_puffin_dv_bounds(content_offset, content_size_in_bytes)?;
    let file_len = store.file_len(key).await?;
    if file_len < 20 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin file",
        )));
    }
    if file_len <= 512 * 1024 {
        let all = crate::object_store::admitted_hot_bytes_async(store.as_ref(), key).await?;
        if all.len() as u64 != file_len {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Truncated Puffin file read",
            )));
        }
        if &all[..4] != PUFFIN_MAGIC {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid Puffin file magic",
            )));
        }
        let footer_start = validate_puffin_tail(&all[all.len() - 12..], file_len, end)? as usize;
        if &all[footer_start..footer_start + 4] != PUFFIN_MAGIC {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid Puffin footer prefix",
            )));
        }
        let start_u = start as usize;
        return Ok(all.slice(start_u..start_u + size));
    }

    let head = store
        .get_with_hint(key, 0, 4, CacheHint::HotMetadata)
        .await?;
    if head.as_ref() != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin file magic",
        )));
    }
    let tail = store
        .get_with_hint(key, file_len - 12, 12, CacheHint::HotMetadata)
        .await?;
    let footer_start = validate_puffin_tail(tail.as_ref(), file_len, end)?;
    let footer_magic = store
        .get_with_hint(key, footer_start, 4, CacheHint::HotMetadata)
        .await?;
    if footer_magic.as_ref() != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin footer prefix",
        )));
    }
    let blob = store
        .get_with_hint(key, start, size, CacheHint::HotMetadata)
        .await?;
    if blob.len() != size {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin DV blob",
        )));
    }
    Ok(blob)
}

pub(crate) fn decode_puffin_dv_blob(blob: &[u8]) -> exn::Result<RoaringTreemap, IoError> {
    decode_deletion_vector_v1(blob)
}

/// Reads an Iceberg v3 `deletion-vector-v1` blob from an [`ObjectStore`] (routing through
/// `CacheHint::HotMetadata` for `cache2` L1 caching) into a compact [`RoaringTreemap`].
pub fn read_puffin_deletion_vector_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    content_offset: i64,
    content_size_in_bytes: i64,
) -> exn::Result<RoaringTreemap, IoError> {
    let (start, size, end) = validate_puffin_dv_bounds(content_offset, content_size_in_bytes)?;
    let st = Arc::clone(store);
    let k = key.to_owned();
    let file_len = crate::run_io(async move { st.file_len(&k).await })?;
    if file_len < 20 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin file",
        )));
    }
    // Most Puffin DV files are small; fetch once into HotMetadata cache when <= 512 KiB.
    if file_len <= 512 * 1024 {
        let all = crate::caching::hot_bytes_from_store(store, key)?;
        if all.len() as u64 != file_len {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Truncated Puffin file read",
            )));
        }
        if &all[..4] != PUFFIN_MAGIC {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid Puffin file magic",
            )));
        }
        let footer_start = validate_puffin_tail(&all[all.len() - 12..], file_len, end)? as usize;
        if &all[footer_start..footer_start + 4] != PUFFIN_MAGIC {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid Puffin footer prefix",
            )));
        }
        let start_u = start as usize;
        return decode_deletion_vector_v1(&all[start_u..start_u + size]);
    }

    let get_hot = |offset: u64, len: usize| {
        let st = Arc::clone(store);
        let k = key.to_owned();
        crate::run_io(async move {
            st.get_with_hint(&k, offset, len, CacheHint::HotMetadata)
                .await
        })
    };
    let head = get_hot(0, 4)?;
    if head.as_ref() != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin file magic",
        )));
    }
    let tail = get_hot(file_len - 12, 12)?;
    let footer_start = validate_puffin_tail(tail.as_ref(), file_len, end)?;
    let footer_magic = get_hot(footer_start, 4)?;
    if footer_magic.as_ref() != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin footer prefix",
        )));
    }
    let blob = get_hot(start, size)?;
    if blob.len() != size {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Puffin DV blob",
        )));
    }
    decode_deletion_vector_v1(&blob)
}

fn validate_puffin_dv_bounds(
    content_offset: i64,
    content_size_in_bytes: i64,
) -> exn::Result<(u64, usize, u64), IoError> {
    let start = u64::try_from(content_offset)
        .ok()
        .filter(|&start| start >= 4)
        .ok_or_else(|| IoError::data_corruption("Invalid Puffin DV offset"))?;
    let size = usize::try_from(content_size_in_bytes)
        .ok()
        .filter(|&size| (1..=256 * 1024 * 1024).contains(&size))
        .ok_or_else(|| IoError::data_corruption("Invalid Puffin DV size"))?;
    let end = start
        .checked_add(size as u64)
        .ok_or_else(|| IoError::data_corruption("Puffin DV range overflow"))?;
    Ok((start, size, end))
}

pub(super) fn validate_puffin_tail(
    tail: &[u8],
    file_len: u64,
    end: u64,
) -> exn::Result<u64, IoError> {
    if tail.len() != 12 || &tail[8..] != PUFFIN_MAGIC {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Puffin footer magic",
        )));
    }
    let footer_len = u32::from_le_bytes(tail[..4].try_into().unwrap()) as u64;
    let footer_start = file_len
        .checked_sub(16 + footer_len)
        .filter(|&off| off >= 4)
        .ok_or_else(|| IoError::data_corruption("Invalid Puffin footer length"))?;
    if end > footer_start {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Puffin DV extends past the blob section",
        )));
    }
    Ok(footer_start)
}

/// Encodes sorted, deduplicated 64-bit row positions into the Apache Iceberg v3
/// `deletion-vector-v1` binary payload: `[be32 len][magic 0xD1D33964][Roaring64 portable][be32
/// crc32]`.
pub fn encode_deletion_vector_v1(sorted_positions: &[u64]) -> exn::Result<Vec<u8>, IoError> {
    if sorted_positions.iter().any(|&pos| pos > i64::MAX as u64) {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Deletion vector row positions must fit in a non-negative i64",
        )));
    }
    let mut payload = Vec::new();
    payload.extend_from_slice(&DV_MAGIC);
    encode_roaring64_portable(sorted_positions, &mut payload);

    let crc = crc32_ieee(&payload);
    let size = u32::try_from(payload.len())
        .map_err(|_| IoError::data_corruption("Deletion vector payload exceeds u32 size"))?;
    let mut out = Vec::with_capacity(4 + payload.len() + 4);
    out.extend_from_slice(&size.to_be_bytes());
    out.extend_from_slice(&payload);
    out.extend_from_slice(&crc.to_be_bytes());
    Ok(out)
}

/// Decodes an Apache Iceberg v3 `deletion-vector-v1` binary blob into a compact [`RoaringTreemap`].
pub fn decode_deletion_vector_v1(blob: &[u8]) -> exn::Result<RoaringTreemap, IoError> {
    if blob.len() < 12 {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Truncated Iceberg v3 deletion vector blob ({} bytes)",
            blob.len()
        ))));
    }
    let declared_len = u32::from_be_bytes([blob[0], blob[1], blob[2], blob[3]]) as usize;
    if declared_len != blob.len() - 8 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Deletion vector length does not match its payload and checksum",
        )));
    }
    let crc_off = blob.len() - 4;
    let payload = &blob[4..crc_off];
    if !payload.starts_with(&DV_MAGIC) {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Invalid Iceberg v3 deletion-vector-v1 magic bytes",
        )));
    }
    let expected = u32::from_be_bytes(blob[crc_off..].try_into().unwrap());
    if expected != crc32_ieee(payload) {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Iceberg v3 deletion vector CRC-32 mismatch",
        )));
    }
    decode_roaring64_portable(&payload[4..])
}

fn encode_roaring64_portable(sorted_positions: &[u64], dst: &mut Vec<u8>) {
    let mut by_high: BTreeMap<u32, Vec<u32>> = BTreeMap::new();
    for &pos in sorted_positions {
        let hi = (pos >> 32) as u32;
        let lo = pos as u32;
        by_high.entry(hi).or_default().push(lo);
    }

    dst.extend_from_slice(&(by_high.len() as u64).to_le_bytes());
    for (hi, lows) in by_high {
        dst.extend_from_slice(&hi.to_le_bytes());
        encode_roaring32_portable(&lows, dst);
    }
}

fn encode_roaring32_portable(sorted_lows: &[u32], dst: &mut Vec<u8>) {
    let mut containers: BTreeMap<u16, Vec<u16>> = BTreeMap::new();
    for &v in sorted_lows {
        let key = (v >> 16) as u16;
        let val = v as u16;
        containers.entry(key).or_default().push(val);
    }

    let size = containers.len() as u32;
    // Standard Roaring32 portable format (no run containers -> cookie 12346)
    dst.extend_from_slice(&ROARING_COOKIE_NO_RUNS.to_le_bytes());
    dst.extend_from_slice(&size.to_le_bytes());

    let header_len = 8 + (size as usize) * 4 + (size as usize) * 4;
    let mut cur_offset = header_len as u32;
    let mut offsets = Vec::with_capacity(containers.len());
    let mut container_data: Vec<Vec<u8>> = Vec::with_capacity(containers.len());

    for (key, mut vals) in containers {
        vals.sort_unstable();
        vals.dedup();
        let card = vals.len();
        debug_assert!((1..=65_536).contains(&card));
        dst.extend_from_slice(&key.to_le_bytes());
        dst.extend_from_slice(&((card - 1) as u16).to_le_bytes());

        offsets.push(cur_offset);
        let bytes = if card <= ARRAY_MAX_CARDINALITY {
            let mut buf = Vec::with_capacity(card * 2);
            for v in vals {
                buf.extend_from_slice(&v.to_le_bytes());
            }
            buf
        } else {
            let mut bits = [0u64; 1024];
            for v in vals {
                bits[(v as usize) >> 6] |= 1u64 << (v & 63);
            }
            let mut buf = Vec::with_capacity(8192);
            for word in bits {
                buf.extend_from_slice(&word.to_le_bytes());
            }
            buf
        };
        cur_offset += bytes.len() as u32;
        container_data.push(bytes);
    }

    for off in offsets {
        dst.extend_from_slice(&off.to_le_bytes());
    }
    for data in container_data {
        dst.extend_from_slice(&data);
    }
}

fn decode_roaring64_portable(mut buf: &[u8]) -> exn::Result<RoaringTreemap, IoError> {
    if buf.len() < 8 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Roaring64 header",
        )));
    }
    let num_keys = usize::try_from(u64::from_le_bytes(buf[..8].try_into().unwrap()))
        .map_err(|_| IoError::data_corruption("Roaring64 key count exceeds addressable size"))?;
    buf = &buf[8..];
    if num_keys > buf.len() / 8 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Roaring64 bitmaps",
        )));
    }

    let mut previous = None;
    let mut out = RoaringTreemap::new();
    for _ in 0..num_keys {
        if buf.len() < 4 {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Truncated Roaring64 high key",
            )));
        }
        let hi = u32::from_le_bytes(buf[..4].try_into().unwrap()) as u64;
        if hi > i32::MAX as u64 || previous.is_some_and(|key| key >= hi) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Invalid or unordered Roaring64 high key",
            )));
        }
        previous = Some(hi);
        buf = &buf[4..];
        let consumed = decode_roaring32_portable(buf, hi << 32, &mut out)?;
        buf = &buf[consumed..];
    }
    if !buf.is_empty() {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Trailing bytes after Roaring64 bitmaps",
        )));
    }
    Ok(out)
}

fn decode_roaring32_portable(
    buf: &[u8],
    hi_base: u64,
    out: &mut RoaringTreemap,
) -> exn::Result<usize, IoError> {
    if buf.len() < 4 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Roaring32 cookie",
        )));
    }
    let cookie_word = u32::from_le_bytes(buf[..4].try_into().unwrap());
    let cookie = cookie_word & 0xFFFF;
    let mut pos = 4usize;

    let (num_containers, run_bitmap_bytes) = if cookie == ROARING_COOKIE_WITH_RUNS {
        let size = ((cookie_word >> 16) as usize) + 1;
        let r_bytes = size.div_ceil(8);
        if buf.len() < pos + r_bytes {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Truncated Roaring32 run bitmap",
            )));
        }
        let rb = &buf[pos..pos + r_bytes];
        pos += r_bytes;
        (size, Some(rb))
    } else if cookie_word == ROARING_COOKIE_NO_RUNS {
        if buf.len() < 8 {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Truncated Roaring32 size",
            )));
        }
        let size = u32::from_le_bytes(buf[4..8].try_into().unwrap()) as usize;
        pos = 8;
        (size, None)
    } else {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported Roaring32 cookie {cookie}"
        ))));
    };

    if num_containers > 65_536 || num_containers > (buf.len() - pos) / 4 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Truncated Roaring32 descriptive header",
        )));
    }
    let mut keys_cards = Vec::with_capacity(num_containers);
    for _ in 0..num_containers {
        let key = u16::from_le_bytes([buf[pos], buf[pos + 1]]);
        let card = u16::from_le_bytes([buf[pos + 2], buf[pos + 3]]) as usize + 1;
        if keys_cards
            .last()
            .is_some_and(|&(previous, _)| previous >= key)
        {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Roaring32 container keys must be increasing",
            )));
        }
        keys_cards.push((key, card));
        pos += 4;
    }

    // Offset header is omitted only for cookie WITH_RUNS when num_containers < 4
    let has_offsets = run_bitmap_bytes.is_none() || num_containers >= 4;
    let offsets = if has_offsets {
        let end = pos + num_containers * 4;
        let offsets = buf
            .get(pos..end)
            .ok_or_else(|| IoError::data_corruption("Truncated Roaring32 offset header"))?;
        pos = end;
        Some(offsets)
    } else {
        None
    };

    for (idx, (key, card)) in keys_cards.into_iter().enumerate() {
        if offsets.is_some_and(|offsets| {
            u32::from_le_bytes(offsets[idx * 4..idx * 4 + 4].try_into().unwrap()) as usize != pos
        }) {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Roaring32 container offset disagrees with its position",
            )));
        }
        let count_before = out.len();
        let key_base = hi_base | ((key as u64) << 16);
        let is_run = run_bitmap_bytes.is_some_and(|rb| (rb[idx >> 3] & (1u8 << (idx & 7))) != 0);
        if is_run {
            if buf.len() < pos + 2 {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Truncated Roaring32 run container count",
                )));
            }
            let n_runs = u16::from_le_bytes([buf[pos], buf[pos + 1]]) as usize;
            pos += 2;
            if buf.len() < pos + n_runs * 4 {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Truncated Roaring32 run container entries",
                )));
            }
            let mut previous_end = None;
            for _ in 0..n_runs {
                let start = u16::from_le_bytes([buf[pos], buf[pos + 1]]) as u32;
                let len = u16::from_le_bytes([buf[pos + 2], buf[pos + 3]]) as u32;
                pos += 4;
                let end = start + len;
                if end > u16::MAX as u32 || previous_end.is_some_and(|prev| prev >= start) {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Roaring32 run entries are invalid or overlapping",
                    )));
                }
                previous_end = Some(end);
                out.insert_range((key_base | u64::from(start))..=(key_base | u64::from(end)));
            }
        } else if card <= ARRAY_MAX_CARDINALITY {
            let need = card * 2;
            if buf.len() < pos + need {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Truncated Roaring32 array container",
                )));
            }
            let mut previous = None;
            for i in 0..card {
                let v = u16::from_le_bytes([buf[pos + i * 2], buf[pos + i * 2 + 1]]) as u64;
                if previous.is_some_and(|prev| prev >= v) {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Roaring32 array entries must be increasing",
                    )));
                }
                previous = Some(v);
                out.insert(key_base | v);
            }
            pos += need;
        } else {
            let need = 8192;
            if buf.len() < pos + need {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Truncated Roaring32 bitmap container",
                )));
            }
            for w_idx in 0..1024usize {
                let off = pos + w_idx * 8;
                let mut word = u64::from_le_bytes(buf[off..off + 8].try_into().unwrap());
                while word != 0 {
                    let tz = word.trailing_zeros() as u64;
                    out.insert(key_base | ((w_idx as u64) * 64 + tz));
                    word &= word - 1;
                }
            }
            pos += need;
        }
        if out.len() - count_before != card as u64 {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Roaring32 container cardinality mismatch",
            )));
        }
    }

    Ok(pos)
}

fn crc32_ieee(bytes: &[u8]) -> u32 {
    crc32fast::hash(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roaring_array_bitmap_and_high_keys_round_trip_with_required_crc() {
        let positions: Vec<_> = (0..4200u64)
            .chain([65_536, 65_537, 1u64 << 32, i64::MAX as u64])
            .collect();
        let bytes = encode_deletion_vector_v1(&positions).unwrap();
        assert!(encode_deletion_vector_v1(&[u64::MAX]).is_err());
        let decoded = decode_deletion_vector_v1(&bytes).unwrap();
        let expected: RoaringTreemap = positions.into_iter().collect();
        assert_eq!(decoded, expected);
        assert!(decode_deletion_vector_v1(&bytes[..bytes.len() - 4]).is_err());
        let mut corrupted = bytes.clone();
        *corrupted.last_mut().unwrap() ^= 1;
        assert!(
            decode_deletion_vector_v1(&corrupted)
                .unwrap_err()
                .message
                .contains("CRC-32")
        );
        let mut extended = bytes;
        extended.push(0);
        assert!(decode_deletion_vector_v1(&extended).is_err());
    }

    #[test]
    fn puffin_rewrite_replaces_the_previous_file_atomically() {
        let dir = std::env::temp_dir().join(crate::new_run_id());
        let path = dir.join("data").join("deletes.puffin");
        let first =
            write_puffin_deletion_vectors(&path, 1, 1, &[("a".into(), vec![3, 1])]).unwrap();
        let dv = &first[0];
        let read = |dv: &WrittenDeletionVector| {
            read_puffin_deletion_vector(&path, dv.content_offset, dv.content_size_in_bytes).unwrap()
        };
        assert_eq!(read(dv), [1u64, 3].into_iter().collect());
        // A rejected rewrite leaves the published file intact.
        assert!(
            write_puffin_deletion_vectors(&path, 2, 2, &[("b".into(), vec![u64::MAX])]).is_err()
        );
        assert_eq!(read(dv), [1u64, 3].into_iter().collect());
        let second =
            write_puffin_deletion_vectors(&path, 2, 2, &[("b".into(), vec![7, 8, 9])]).unwrap();
        assert_eq!(read(&second[0]), [7u64, 8, 9].into_iter().collect());
        let names: Vec<_> = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, [std::ffi::OsString::from("deletes.puffin")]);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn puffin_writer_accepts_a_bare_relative_file_name() {
        // A bare name has an empty parent; it must resolve to the working directory
        // instead of failing to create a directory named "".
        struct RemoveOnDrop<'a>(&'a Path);
        impl Drop for RemoveOnDrop<'_> {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(self.0);
            }
        }

        let name = format!(".{}-deletes.puffin", crate::new_run_id());
        let path = Path::new(&name);
        // Removes the file from the working directory even if a step below panics.
        let _cleanup = RemoveOnDrop(path);
        let written = write_puffin_deletion_vectors(path, 1, 1, &[("a".into(), vec![4, 2])]);
        let read = written.as_ref().map(|dvs| {
            read_puffin_deletion_vector(path, dvs[0].content_offset, dvs[0].content_size_in_bytes)
        });
        let expected: RoaringTreemap = [2u64, 4].into_iter().collect();
        assert_eq!(read.unwrap().unwrap(), expected);
    }

    #[test]
    fn roaring_reads_a_portable_run_container() {
        let mut bitmap = ROARING_COOKIE_WITH_RUNS.to_le_bytes().to_vec();
        bitmap.push(1); // one run container, no offsets
        bitmap.extend_from_slice(&0u16.to_le_bytes()); // key
        bitmap.extend_from_slice(&2u16.to_le_bytes()); // cardinality minus one
        bitmap.extend_from_slice(&1u16.to_le_bytes()); // one run
        bitmap.extend_from_slice(&50u16.to_le_bytes()); // starts at row 50
        bitmap.extend_from_slice(&2u16.to_le_bytes()); // covers three positions
        let mut decoded = RoaringTreemap::new();
        assert_eq!(
            decode_roaring32_portable(&bitmap, 0, &mut decoded).unwrap(),
            bitmap.len()
        );
        let expected: RoaringTreemap = [50u64, 51, 52].into_iter().collect();
        assert_eq!(decoded, expected);
        assert!(
            decode_roaring32_portable(&bitmap[..bitmap.len() - 1], 0, &mut RoaringTreemap::new())
                .is_err()
        );
    }
}
