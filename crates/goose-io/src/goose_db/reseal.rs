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

//! Checksum re-sealing for structure-aware fuzzing of `.goose` files.
//!
//! Every superblock slot, catalog segment, page index, dictionary block, page, and sub-block
//! carries a CRC32, so a mutated file almost always stops at the first checksum.
//! [`reseal_checksums`] recomputes them over the mutated bytes and re-commits the catalog, which
//! lets a fuzzer reach the catalog, page index, statistics, and page decoders behind those checks.

use std::io::Cursor;

use bytes::Bytes;

use super::catalog::encode_snapshot_fb;
use super::catalog::read_catalog;
use super::paged::PageIndex;
use super::paged::PagedColumnMeta;
use super::root::write_footer;
use super::root::write_slot;
use super::root::RootDecode;
use super::root::RootLayout;
use super::root::FOOTER;
use super::root::HEADER;
use super::stripe::BlockSpan;
use super::*;

/// Returns `image` with every checksum recomputed over its current bytes, or `None` when no root
/// slot, catalog, or table metadata decodes even after its own checksum is corrected.
///
/// The latest root is located without checking its CRC, the catalog is decoded after its CRC is
/// replaced, and page, sub-block, page index, and dictionary block CRCs are recomputed from the
/// bytes they cover. A page index whose re-encoding would change its length keeps its bytes. The
/// catalog is then re-encoded as one snapshot and committed with a fresh footer and header slot.
/// Only checksums change: every other mutated byte reaches the decoders unchanged.
#[doc(hidden)]
pub fn reseal_checksums(image: &[u8]) -> Option<Vec<u8>> {
    let len = image.len() as u64;
    let mut root = unchecked_root(image, len)?;
    root.catalog_crc32 = crc32fast::hash(span(image, root.catalog_offset, root.compressed_len)?);
    let read = read_catalog(root, len, |segment| {
        span(image, segment.offset, segment.compressed_len)
            .map(Bytes::copy_from_slice)
            .ok_or_else(|| IoError::data_corruption("Goose catalog segment out of bounds").into())
    })
    .ok()?;
    let mut owned = read.catalog.materialize_owned().ok()?;
    let mut out = image
        .get(..usize::try_from(root.catalog_offset).ok()?)?
        .to_vec();
    for table in owned.tables.values_mut() {
        for stripe in &mut table.stripes {
            for column in &mut stripe.columns {
                reseal_paged(&mut out, &mut column.paged);
            }
        }
    }
    let catalog = encode_snapshot_fb(&owned).ok()?;
    let mut cursor = Cursor::new(out);
    cursor.set_position(root.catalog_offset);
    let sealed = write_footer(&mut cursor, root.generation, &catalog).ok()?;
    write_slot(&mut cursor, sealed).ok()?;
    Some(cursor.into_inner())
}

/// The footer root, or else the newest header slot, after replacing its own CRC.
fn unchecked_root(image: &[u8], len: u64) -> Option<Root> {
    let decode = |start: usize, layout: RootLayout| {
        let mut bytes: [u8; ROOT_BYTES] = image.get(start..start + ROOT_BYTES)?.try_into().ok()?;
        let crc = crc32fast::hash(&bytes[..layout.crc]);
        bytes[layout.crc..layout.crc + size_of::<u32>()].copy_from_slice(&crc.to_le_bytes());
        match Root::decode_checked(&bytes, layout, len) {
            RootDecode::Valid(root) => Some(root),
            _ => None,
        }
    };
    let footer = image
        .len()
        .checked_sub(ROOT_BYTES)
        .and_then(|start| decode(start, FOOTER));
    footer.or_else(|| {
        (0..ROOT_SLOTS)
            .filter_map(|slot| decode(slot * ROOT_BYTES, HEADER))
            .max_by_key(|root| root.generation)
    })
}

fn span(image: &[u8], offset: u64, len: u64) -> Option<&[u8]> {
    let start = usize::try_from(offset).ok()?;
    image.get(start..start.checked_add(usize::try_from(len).ok()?)?)
}

fn reseal_span(image: &[u8], block: &mut BlockSpan) {
    if let Some(bytes) = span(image, block.offset, u64::from(block.compressed_len)) {
        block.crc32 = crc32fast::hash(bytes);
    }
}

fn reseal_paged(image: &mut [u8], paged: &mut PagedColumnMeta) {
    let index_span = paged.page_index;
    if let Some(raw) = span(
        image,
        index_span.offset,
        u64::from(index_span.compressed_len),
    ) {
        if let Ok(mut index) = PageIndex::decode(raw, paged.page_count, paged.data_len) {
            for page in &mut index.pages {
                let Some(bytes) = paged
                    .data_offset
                    .checked_add(u64::from(page.rel_offset))
                    .and_then(|start| span(image, start, u64::from(page.compressed_len)))
                else {
                    continue;
                };
                page.crc32 = crc32fast::hash(bytes);
                for block in &mut page.sub_blocks {
                    let sub = span(
                        bytes,
                        u64::from(block.rel_offset),
                        u64::from(block.compressed_len),
                    );
                    if let Some(sub) = sub {
                        block.crc32 = crc32fast::hash(sub);
                    }
                }
            }
            if let Ok(encoded) = index.encode() {
                if encoded.len() == raw.len() {
                    let start = index_span.offset as usize;
                    image[start..start + encoded.len()].copy_from_slice(&encoded);
                }
            }
        }
    }
    for block in [
        Some(&mut paged.page_index),
        paged.dict.as_mut(),
        paged.fsst.as_mut(),
        paged.zstd_dict.as_mut(),
    ]
    .into_iter()
    .flatten()
    {
        reseal_span(image, block);
    }
}
