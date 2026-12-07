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

use super::*;

pub(super) const MAX_CATALOG_DELTA_CHAIN: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct CatalogSegmentRef {
    pub(super) offset: u64,
    pub(super) compressed_len: u64,
    pub(super) uncompressed_len: u64,
    pub(super) crc32: u32,
}

impl From<Root> for CatalogSegmentRef {
    fn from(root: Root) -> Self {
        Self {
            offset: root.catalog_offset,
            compressed_len: root.compressed_len,
            uncompressed_len: root.uncompressed_len,
            crc32: root.catalog_crc32,
        }
    }
}

impl CatalogSegmentRef {
    fn validate(self, before: u64) -> Result<(), IoError> {
        if self.offset < DATA_START
            || self.uncompressed_len == 0
            || self.uncompressed_len > MAX_CATALOG_BYTES as u64
            || self.compressed_len == 0
            || self.compressed_len
                > lz4_flex::block::get_maximum_output_size(self.uncompressed_len as usize) as u64
            || self
                .offset
                .checked_add(self.compressed_len)
                .is_none_or(|end| end > before)
        {
            exn::bail!(IoError::data_corruption(
                "Invalid Goose catalog segment bounds"
            ));
        }
        Ok(())
    }

    fn decode(self, compressed: &[u8]) -> Result<CatalogSegment, IoError> {
        if compressed.len() as u64 != self.compressed_len
            || crc32fast::hash(compressed) != self.crc32
        {
            exn::bail!(IoError::data_corruption("Invalid Goose catalog checksum"));
        }
        let json = decompress(compressed, self.uncompressed_len as usize)?;
        let segment: CatalogSegment = serde_json::from_slice(&json)
            .map_err(|e| IoError::data_corruption(format!("Invalid Goose catalog: {e}")))?;
        if segment.magic.as_bytes() != MAGIC {
            exn::bail!(IoError::data_corruption("Invalid Goose catalog magic"));
        }
        if segment.version < MIN_VERSION || segment.version > VERSION {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Goose catalog version {} (supported: {MIN_VERSION}..={VERSION})",
                segment.version
            )));
        }
        Ok(segment)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct CatalogChain {
    pub(super) depth: usize,
    pub(super) compressed_bytes: u64,
    pub(super) uncompressed_bytes: u64,
}

impl CatalogChain {
    fn permits_delta(self, uncompressed: u64) -> bool {
        self.depth < MAX_CATALOG_DELTA_CHAIN
            && self.uncompressed_bytes.saturating_add(uncompressed) <= MAX_CATALOG_BYTES as u64
            && self
                .compressed_bytes
                .saturating_add(
                    lz4_flex::block::get_maximum_output_size(uncompressed as usize) as u64,
                )
                <= lz4_flex::block::get_maximum_output_size(MAX_CATALOG_BYTES) as u64
    }

    fn charge(&mut self, segment: CatalogSegmentRef) -> Result<(), IoError> {
        self.compressed_bytes += segment.compressed_len;
        self.uncompressed_bytes += segment.uncompressed_len;
        let compressed_cap = lz4_flex::block::get_maximum_output_size(MAX_CATALOG_BYTES) as u64;
        if self.compressed_bytes > compressed_cap
            || self.uncompressed_bytes > MAX_CATALOG_BYTES as u64
        {
            exn::bail!(IoError::data_corruption(
                "Goose catalog chain exceeds its byte budget"
            ));
        }
        Ok(())
    }
}

/// Full snapshots keep the original JSON representation. Delta segments omit the tables
/// member so readers that only know full snapshots do not mistake a delta for an empty database.
#[derive(Serialize, Deserialize)]
struct CatalogSegment {
    magic: String,
    version: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tables: Option<BTreeMap<String, GooseTableEntry>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base: Option<CatalogSegmentRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    ops: Vec<CatalogDeltaOp>,
}

// Decode table metadata directly from JSON so decimal zone maps retain i128 values.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CatalogDeltaOp {
    PutTable {
        table: Box<GooseTableEntry>,
    },
    DropTable {
        name: String,
    },
    AppendStripes {
        name: String,
        stripes: Vec<StripeMeta>,
    },
}

impl CatalogDeltaOp {
    fn apply(self, catalog: &mut CatalogSnapshot, end: u64) -> Result<(), IoError> {
        match self {
            Self::PutTable { table } => {
                table.validate(&table.name, end)?;
                catalog.tables.insert(table.name.clone(), *table);
            }
            Self::DropTable { name } => {
                if catalog.tables.remove(&name).is_none() {
                    exn::bail!(IoError::data_corruption(
                        "Goose delta drops an unknown table"
                    ));
                }
            }
            Self::AppendStripes { name, stripes } => {
                let table = catalog.tables.get_mut(&name).ok_or_else(|| {
                    IoError::data_corruption("Goose delta appends stripes to an unknown table")
                })?;
                let schema = table.schema.clone().into_ir()?;
                for stripe in stripes {
                    if stripe.stripe_id != table.next_stripe_id {
                        exn::bail!(IoError::data_corruption("Unexpected Goose delta stripe ID"));
                    }
                    stripe.validate(&schema, end)?;
                    table.push_stripe(stripe)?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(super) enum CatalogEdit<'a> {
    Create,
    Write { table: &'a str, mode: SinkWriteMode },
    Drop { table: &'a str },
}

impl CatalogEdit<'_> {
    pub(super) fn base_stripes(self, catalog: &CatalogSnapshot) -> Option<usize> {
        match self {
            Self::Write {
                table,
                mode: SinkWriteMode::Append,
            } => catalog.tables.get(table).map(|entry| entry.stripes.len()),
            _ => None,
        }
    }

    fn delta(
        self,
        base_stripes: Option<usize>,
        catalog: &CatalogSnapshot,
    ) -> Option<CatalogDeltaOp> {
        match self {
            Self::Create => None,
            Self::Drop { table } => Some(CatalogDeltaOp::DropTable {
                name: table.to_owned(),
            }),
            Self::Write { table, .. } => {
                let entry = catalog.tables.get(table)?;
                match base_stripes {
                    Some(before) => Some(CatalogDeltaOp::AppendStripes {
                        name: table.to_owned(),
                        stripes: entry.stripes[before..].to_vec(),
                    }),
                    None => Some(CatalogDeltaOp::PutTable {
                        table: Box::new(entry.clone()),
                    }),
                }
            }
        }
    }
}

pub(super) struct CatalogRead {
    pub(super) root: Root,
    pub(super) catalog: CatalogSnapshot,
    pub(super) chain: CatalogChain,
    pub(super) file_len: u64,
}

pub(super) fn read_catalog(
    root: Root,
    file_len: u64,
    mut read: impl FnMut(CatalogSegmentRef) -> Result<Bytes, IoError>,
) -> Result<CatalogRead, IoError> {
    let mut current = CatalogSegmentRef::from(root);
    let mut before = root.committed_len - ROOT_BYTES as u64;
    let mut chain = CatalogChain::default();
    let mut deltas = Vec::new();
    let mut catalog = loop {
        current.validate(before)?;
        chain.charge(current)?;
        let segment = current.decode(&read(current)?)?;
        match (segment.tables, segment.base) {
            (Some(tables), None) if segment.ops.is_empty() => {
                let snapshot = CatalogSnapshot {
                    magic: segment.magic,
                    version: segment.version,
                    tables,
                };
                snapshot.validate(current.offset)?;
                break snapshot;
            }
            (None, Some(base))
                if chain.depth < MAX_CATALOG_DELTA_CHAIN
                    && (chain.depth as u64) < root.generation - 1 =>
            {
                chain.depth += 1;
                deltas.push((segment.ops, current.offset));
                // The previous committed generation's footer sits between its catalog
                // and the payload appended by the current generation.
                before = current
                    .offset
                    .checked_sub(ROOT_BYTES as u64)
                    .ok_or_else(|| IoError::data_corruption("Invalid Goose catalog base offset"))?;
                current = base;
            }
            _ => exn::bail!(IoError::data_corruption(
                "Invalid Goose catalog delta chain"
            )),
        }
    };
    for (ops, end) in deltas.into_iter().rev() {
        for op in ops {
            op.apply(&mut catalog, end).map_err(|error| {
                IoError::data_corruption(format!("Invalid Goose catalog delta: {error}"))
            })?;
        }
    }
    Ok(CatalogRead {
        root,
        catalog,
        chain,
        file_len,
    })
}

pub(super) fn encode_catalog(
    catalog: &CatalogSnapshot,
    base: Option<(Root, CatalogChain)>,
    change: CatalogEdit<'_>,
    base_stripes: Option<usize>,
) -> Result<Vec<u8>, IoError> {
    if let Some((root, chain)) = base.filter(|(_, chain)| chain.depth < MAX_CATALOG_DELTA_CHAIN) {
        if let Some(op) = change.delta(base_stripes, catalog) {
            let segment = CatalogSegment {
                magic: catalog.magic.clone(),
                version: VERSION,
                tables: None,
                base: Some(root.into()),
                ops: vec![op],
            };
            let delta = serde_json::to_vec(&segment).map_err(|e| {
                IoError::internal(format!("Cannot encode Goose catalog delta: {e}"))
            })?;
            if chain.permits_delta(delta.len() as u64) {
                return Ok(delta);
            }
        }
    }
    serde_json::to_vec(catalog).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Cannot encode Goose catalog: {e}"
        )))
    })
}
