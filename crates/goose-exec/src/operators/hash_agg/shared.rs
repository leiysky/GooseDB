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

//! Lock-free two-phase radix-partitioned hash aggregation.
//!
//! Each driver begins in an unpartitioned L1/L2-resident `Local` hash table. Once a driver
//! exceeds its byte-budget-derived local group threshold (and the radix-vs-partitioned
//! memory-traffic cost model favors staging over D-way merge), it preserves its small `Local`
//! table and switches to lock-free thread-local radix scatter across a dynamic power-of-two
//! number of columnar partition buffers.
//!
//! During `finalize_parallel`, the partitions are transposed by pointer ownership and
//! processed completely independently: each partition is aggregated in a single pass on one
//! core (zero mutexes, zero cross-core cache-line migration, zero D-way hash table merge),
//! emitted immediately, and dropped to keep peak memory low.

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Weak;

use goose_ir::hash::TableMap;
use goose_ir::hash::TableSet;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::BinaryView;
use goose_vector::ColumnBuilder;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use super::adaptive::run_partition_merge_tasks;
use super::adaptive::scatter_partition_rows;
use super::adaptive::AdaptiveState;
use super::adaptive::DriverAggState;
use super::packed;
use super::slot::AggSpec;
use super::slot::ColumnarAccs;
use super::slot::HashAggMode;
use super::table::build_nulls_from_u8;
use super::table::push_null_flag;
use super::table::AggHashTable;
use super::table::GenericAggTable;
use super::table::GroupKeyStore;
use super::table::I64AggTable;
use super::table::I64KeyStore;
use super::table::KeyColReader;
use super::table::ResolvedKeyVec;
use super::table::RowKeyStore;
use super::table::StoredKeyCol;
use super::table::StringArena;
use super::table::Utf8AggTable;
use super::table::Utf8KeyStore;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;

/// Computes the power-of-two radix partition count dynamically from `num_drivers`,
/// estimated staged row width, and any configured query `memory_limit_bytes`.
pub(super) fn compute_radix_partitions(
    num_drivers: usize,
    bytes_per_row: usize,
    memory_limit_bytes: Option<usize>,
) -> usize {
    let d = num_drivers.max(1);
    let mut parts = d.saturating_mul(16).next_power_of_two().clamp(32, 512);
    if let Some(limit) = memory_limit_bytes.filter(|&l| l < usize::MAX) {
        let per_part_overhead = bytes_per_row.max(16).saturating_mul(16).saturating_add(256);
        let budget = limit / 8;
        while parts > 4 && d.saturating_mul(parts).saturating_mul(per_part_overhead) > budget {
            parts >>= 1;
        }
    }
    parts
}

/// Saved pre-aggregated tables retained when a driver switches into lock-free radix scatter.
pub(super) enum SavedLocal {
    I64(Vec<I64AggTable>),
    Utf8(Vec<Utf8AggTable>),
    Row(Vec<GenericAggTable>),
}

/// Bounded L2-resident per-driver pre-aggregation table that periodically flushes partial
/// states directly into a 256-way `DriverRadixStage` (`final_stage = true`).
pub(super) enum PreAggBuffer {
    I64(AdaptiveState<I64KeyStore>),
    Utf8(AdaptiveState<Utf8KeyStore>),
    Row(AdaptiveState<RowKeyStore>),
}

macro_rules! on_preagg {
    ($buf:expr, $s:ident => $body:expr) => {
        match $buf {
            PreAggBuffer::I64($s) => $body,
            PreAggBuffer::Utf8($s) => $body,
            PreAggBuffer::Row($s) => $body,
        }
    };
}

impl PreAggBuffer {
    pub(super) fn num_groups(&self) -> usize {
        on_preagg!(self, s => match s {
            AdaptiveState::Local { table, .. } => table.num_groups,
            AdaptiveState::Partitioned { .. } => unreachable!("PreAggBuffer stays Local"),
        })
    }

    pub(super) fn has_groups(&self) -> bool {
        on_preagg!(self, s => s.has_groups())
    }

    pub(super) fn approx_memory_bytes(&self) -> usize {
        on_preagg!(self, s => s.approx_memory_bytes())
    }

    fn approx_memory_bytes_dedup(&self, slabs: &mut SharedSlabs) -> usize {
        on_preagg!(self, s => s.approx_memory_bytes_dedup(slabs))
    }

    fn flush_into_stage(
        &mut self,
        stage: &mut DriverRadixStage,
        init_cap: usize,
    ) -> exn::Result<usize, ExecError> {
        on_preagg!(self, s => match s {
            AdaptiveState::Local { table, .. } => {
                if table.num_groups == 0 {
                    return Ok(0);
                }
                let specs = Arc::clone(&table.accs.specs);
                let fresh = AggHashTable::with_config(&table.keys.config(), specs, init_cap);
                let full = std::mem::replace(table, fresh);
                flush_table_into_stage(full, stage)
            }
            AdaptiveState::Partitioned { .. } => unreachable!("PreAggBuffer stays Local"),
        })
    }

    fn spill_partials(
        self,
        schema: &Arc<Schema>,
        batch_size: usize,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        on_preagg!(self, s => match s {
            AdaptiveState::Local { table, .. } => {
                if table.num_groups > 0 {
                    table.emit_batches_with(schema, &HashAggMode::Partial, batch_size, &mut emit)?;
                }
                Ok(())
            }
            AdaptiveState::Partitioned { .. } => unreachable!("PreAggBuffer stays Local"),
        })
    }
}

fn flush_table_into_stage<K: GroupKeyStore>(
    mut table: AggHashTable<K>,
    stage: &mut DriverRadixStage,
) -> exn::Result<usize, ExecError> {
    let total = table.num_groups;
    if total == 0 {
        return Ok(0);
    }
    let backing = table.keys.prepare_emit();
    let key_vecs = table.keys.emit_keys(0, total, &backing);
    let partial_cols = table.accs.emit_columns(0, total, HashAggMode::Partial)?;
    let arg_vecs: Vec<Option<Arc<Vector>>> = partial_cols.into_iter().map(Some).collect();
    stage.hash_buf.clear();
    stage.hash_buf.reserve(total);
    for gid in 0..total {
        stage.hash_buf.push(table.keys.hash_at(&table.hashes, gid));
    }
    stage.scatter_batch(&key_vecs, &arg_vecs, &[], total)?;
    Ok(total)
}

macro_rules! on_saved {
    ($saved:expr, $t:ident => $body:expr) => {
        match $saved {
            SavedLocal::I64($t) => $body,
            SavedLocal::Utf8($t) => $body,
            SavedLocal::Row($t) => $body,
        }
    };
}

impl SavedLocal {
    pub(super) fn approx_memory_bytes(&self) -> usize {
        on_saved!(self, ts => ts
            .iter()
            .fold(0usize, |n, t| n.saturating_add(t.approx_memory_bytes())))
    }

    fn approx_memory_bytes_dedup(&self, slabs: &mut SharedSlabs) -> usize {
        on_saved!(self, ts => ts
            .iter()
            .fold(0usize, |n, t| n.saturating_add(t.approx_memory_bytes_dedup(slabs))))
    }

    fn has_groups(&self) -> bool {
        on_saved!(self, ts => ts.iter().any(|t| t.num_groups > 0))
    }
}

/// Per-driver, per-Utf8-column O(1) deduplicated `StringBuffer` table.
///
/// Uses a single-entry weak cache (`Weak`) to avoid retaining extra outer `Arc`s or scanning
/// unbounded adoption history, and seals long `Constant` strings directly into `buffers` so
/// interleaving `Constant` and `Flat` batches preserves exact backing buffer indices and memory
/// accounting.
#[derive(Default)]
struct DriverUtf8Slabs {
    buffers: Vec<StringBuffer>,
    id_to_idx: TableMap<(usize, usize), u32>,
    last_arc: Option<(Weak<Vec<StringBuffer>>, Vec<u32>, bool)>,
}

impl DriverUtf8Slabs {
    /// Resolves `src_bufs` into `(remap, is_identity)` once per batch in O(src_bufs.len()).
    fn resolve(&mut self, src_bufs: &Arc<Vec<StringBuffer>>) -> (&[u32], bool) {
        if src_bufs.is_empty() {
            return (&[], true);
        }
        let hit = self
            .last_arc
            .as_ref()
            .is_some_and(|(w, _, _)| w.upgrade().is_some_and(|p| Arc::ptr_eq(&p, src_bufs)));
        if !hit {
            let mut remap = Vec::with_capacity(src_bufs.len());
            let mut is_identity = true;
            for (i, b) in src_bufs.iter().enumerate() {
                let idx = *self.id_to_idx.entry(b.identity_key()).or_insert_with(|| {
                    let next = u32::try_from(self.buffers.len()).expect("too many string buffers");
                    self.buffers.push(b.clone());
                    next
                });
                if idx as usize != i {
                    is_identity = false;
                }
                remap.push(idx);
            }
            self.last_arc = Some((Arc::downgrade(src_bufs), remap, is_identity));
        }
        let (_, remap, is_identity) = self.last_arc.as_ref().unwrap();
        (remap.as_slice(), *is_identity)
    }

    fn push_constant(&mut self, bytes: &[u8]) -> StringView {
        if bytes.len() <= StringView::INLINE_MAX {
            return StringView::new_inline(bytes);
        }
        let buf = StringBuffer::Owned(Arc::new(bytes.to_vec()));
        let idx = *self.id_to_idx.entry(buf.identity_key()).or_insert_with(|| {
            let next = u32::try_from(self.buffers.len()).expect("too many string buffers");
            self.buffers.push(buf);
            next
        });
        StringView::new_out_of_line(bytes, idx, 0)
    }

    fn finish(self) -> Arc<Vec<StringBuffer>> {
        Arc::new(self.buffers)
    }
}

#[inline]
fn remap_view(mut v: StringView, remap: &[u32]) -> StringView {
    if !v.is_inline() {
        let (buf_idx, _) = v.out_of_line_loc();
        v.set_buf_idx(remap[buf_idx as usize]);
    }
    v
}

/// Columnar staging buffer for one radix partition of one driver.
enum StageCol {
    Values(ColumnBuilder),
    // The driver adopts each source slab once across all radix partitions.
    Views {
        binary: bool,
        views: MutableBuffer<StringView>,
        nulls: Vec<u8>,
        has_null: bool,
    },
}

impl StageCol {
    fn with_capacity(dt: &DataType, cap: usize) -> Self {
        if matches!(dt, DataType::Utf8 | DataType::Binary) {
            Self::Views {
                binary: *dt == DataType::Binary,
                views: MutableBuffer::with_capacity(cap),
                nulls: Vec::new(),
                has_null: false,
            }
        } else {
            Self::Values(ColumnBuilder::with_capacity(dt, cap))
        }
    }

    fn allocated_bytes(&self) -> usize {
        match self {
            Self::Values(builder) => builder.allocated_bytes(),
            Self::Views { views, nulls, .. } => {
                views.capacity() * size_of::<StringView>() + nulls.capacity()
            }
        }
    }

    fn append_from_flat(
        &mut self,
        flat: &FlatVector,
        rows: &[usize],
        remap: Option<(&[u32], bool)>,
    ) -> exn::Result<(), ExecError> {
        let Self::Views {
            views,
            nulls,
            has_null,
            ..
        } = self
        else {
            if let Self::Values(builder) = self {
                builder
                    .append_rows(flat, rows.iter().copied())
                    .map_err(ExecError::from_vector)?;
            }
            return Ok(());
        };
        let source = match flat {
            FlatVector::Utf8 { views, .. } => views.as_slice(),
            FlatVector::Binary { views, .. } => BinaryView::byte_views(views),
            _ => unreachable!("Expected byte views"),
        };
        let (map, identity) = remap.expect("byte view slab remap");
        views.reserve(rows.len());
        for &row in rows {
            let absent = flat.is_null(row);
            push_null_flag(nulls, has_null, views.len(), absent);
            views.push(if absent {
                StringView::default()
            } else if identity {
                source[row]
            } else {
                remap_view(source[row], map)
            });
        }
        Ok(())
    }

    fn append_constant(
        &mut self,
        scalar: &ScalarValue,
        count: usize,
        view: Option<StringView>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Values(builder) => {
                for _ in 0..count {
                    builder
                        .append_scalar(scalar)
                        .map_err(ExecError::from_vector)?;
                }
            }
            Self::Views {
                views,
                nulls,
                has_null,
                ..
            } => {
                let absent = scalar.is_null();
                let len = views.len();
                if absent && !*has_null {
                    nulls.resize(len, 0);
                    *has_null = true;
                }
                if *has_null {
                    nulls.resize(len + count, u8::from(absent));
                }
                views.resize(len + count, view.unwrap_or_default());
            }
        }
        Ok(())
    }

    fn into_vector(self, slabs: Option<&Arc<Vec<StringBuffer>>>) -> Vector {
        match self {
            Self::Values(builder) => builder.finish(),
            Self::Views {
                binary,
                views,
                nulls,
                has_null,
            } => {
                let buffers = Arc::clone(slabs.expect("driver byte-view buffers present"));
                let nulls = build_nulls_from_u8(&nulls, has_null);
                Vector::Flat(if binary {
                    let mut result = MutableBuffer::with_capacity(views.len());
                    for &v in views.iter() {
                        result.push(BinaryView(v));
                    }
                    FlatVector::Binary {
                        views: result.freeze(),
                        buffers,
                        nulls,
                    }
                } else {
                    FlatVector::Utf8 {
                        views: views.freeze(),
                        buffers,
                        nulls,
                    }
                })
            }
        }
    }
}

/// Returns `true` when Radix staging should retain `StagePart.hashes` (8 B/row) instead of
/// recomputing hashes per partition during finalize.
///
/// Only narrow fixed-width keys (`<= 3` columns, no `Utf8`/`Binary`/`Variant`) skip staged
/// hashes: SF100 measurements show wall and RSS wins for 2-3 column fixed-width keys (e.g.
/// DS97, DS51, DS23), whereas wide multi-column keys (DS75 7 cols, dictionary-encoded DS67 8
/// cols) regress on recomputed-hash CPU, and 4+ column keys are unmeasured.
pub(super) fn radix_stage_needs_hashes(key_types: &[DataType]) -> bool {
    key_types.len() > 3
        || key_types
            .iter()
            .any(|dt| matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant))
}

fn fill_row_hashes(
    part: &mut StagePart,
    packed: Option<&packed::Packed>,
    has_static_layout: bool,
    key_vecs: &[Vector],
) -> Vec<u64> {
    let mut hashes = std::mem::take(&mut part.hashes);
    if hashes.is_empty() && part.num_rows > 0 {
        if has_static_layout {
            if let Some(p) = packed {
                p.fill_hashes(&mut hashes);
                return hashes;
            }
        }
        hashes.resize(part.num_rows, 0);
        for (ki, kv) in key_vecs.iter().enumerate() {
            goose_vector::hash_key_column(kv, &mut hashes, ki, key_vecs.len());
        }
    }
    hashes
}

struct StagePart {
    charge: Option<MemoryReservation>,
    num_rows: usize,
    hashes: Vec<u64>,
    key_cols: Vec<StageCol>,
    arg_cols: Vec<Option<StageCol>>,
}

impl StagePart {
    fn allocated_bytes(&self) -> usize {
        self.hashes.capacity() * size_of::<u64>()
            + self.key_cols.capacity() * size_of::<StageCol>()
            + self.arg_cols.capacity() * size_of::<Option<StageCol>>()
            + self
                .key_cols
                .iter()
                .chain(self.arg_cols.iter().flatten())
                .map(StageCol::allocated_bytes)
                .sum::<usize>()
    }

    fn new(key_types: &[DataType], arg_types: &[Option<DataType>]) -> Self {
        Self::with_capacity(key_types, arg_types, false, 0)
    }

    fn with_capacity(
        key_types: &[DataType],
        arg_types: &[Option<DataType>],
        store_hashes: bool,
        cap: usize,
    ) -> Self {
        Self {
            charge: None,
            num_rows: 0,
            hashes: if store_hashes {
                Vec::with_capacity(cap)
            } else {
                Vec::new()
            },
            key_cols: key_types
                .iter()
                .map(|dt| StageCol::with_capacity(dt, cap))
                .collect(),
            arg_cols: arg_types
                .iter()
                .map(|opt| opt.as_ref().map(|dt| StageCol::with_capacity(dt, cap)))
                .collect(),
        }
    }
}

struct PartitionPiece {
    part: StagePart,
    final_stage: bool,
    key_utf8_bufs: Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    arg_utf8_bufs: Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
}

impl PartitionPiece {
    // Staged inputs have already evaluated the SQL expressions. On a budget miss,
    // turn each raw row into its one-row partial state. Final-mode inputs already
    // carry partials and can be written directly, including multi-column AVG.
    fn for_each_partial(
        self,
        specs: &Arc<Vec<AggSpec>>,
        schema: &Arc<Schema>,
        final_stage: bool,
        batch_size: usize,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let keys: Vec<_> = self
            .part
            .key_cols
            .into_iter()
            .zip(self.key_utf8_bufs.iter())
            .map(|(col, slabs)| col.into_vector(slabs.as_ref()))
            .collect();
        let args: Vec<_> = self
            .part
            .arg_cols
            .into_iter()
            .zip(self.arg_utf8_bufs.iter())
            .map(|(col, slabs)| col.map(|c| c.into_vector(slabs.as_ref())))
            .collect();
        for start in (0..self.part.num_rows).step_by(batch_size.max(1)) {
            let len = (self.part.num_rows - start).min(batch_size.max(1));
            let mut cols: Vec<_> = keys.iter().map(|v| Arc::new(v.slice(start, len))).collect();
            if final_stage {
                cols.extend(args.iter().flatten().map(|v| Arc::new(v.slice(start, len))));
            } else {
                let mut accs = ColumnarAccs::new(specs.clone());
                for _ in 0..len {
                    accs.push_group();
                }
                let gids: Vec<_> = (0..len as u32).collect();
                for ((acc, spec), arg) in accs.cols.iter_mut().zip(specs.iter()).zip(&args) {
                    let arg = arg.as_ref().map(|v| v.slice(start, len));
                    acc.update_grouped(spec, &gids, &[], arg.as_ref());
                }
                cols.extend(accs.emit_columns(0, len, HashAggMode::Partial)?);
            }
            emit(
                RowVector::new_with_rows(schema.clone(), cols, len)
                    .map_err(ExecError::from_vector)?,
            )?;
        }
        Ok(())
    }
}

/// Initial per-driver staging byte threshold before checking whether a `PreAggRadix`
/// driver's staged partial rows contain substantial cross-flush duplicates (e.g. a
/// medium-cardinality stream with wide aggregate states that overflows the 4,096-group
/// L2 pre-agg buffer repeatedly). High-cardinality streams skip after probing one sample
/// partition (`1/num_partitions`) and double the threshold exponentially; repeating
/// bounded-cardinality streams bail back once to `AdaptiveState::Partitioned` so staging
/// memory stays bounded at `O(G_driver)` instead of growing linearly with input rows.
pub(super) const DEFAULT_PREAGG_COMPACT_INIT_BYTES: usize = 8 * 1024 * 1024;
/// Bail back to `AdaptiveState::Partitioned` once measured `staged_bytes` exceeds
/// `1.25×` the estimated `Partitioned` memory for the sampled distinct groups.
const PREAGG_BAIL_MAX_MEM_RATIO_PCT: usize = 125;
/// Maximum per-driver staging growth between consecutive duplication probes once past the
/// initial threshold, preventing large exponential jumps (e.g., 18 -> 27 MiB/driver = +144 MiB
/// across 16 drivers) on medium-cardinality streams while keeping probe CPU negligible (~15 µs).
const PREAGG_COMPACT_MAX_STEP_BYTES: usize = 4 * 1024 * 1024;
const PREAGG_COMPACT_MIN_SAMPLE_ROWS: usize = 64;
const PREAGG_COMPACT_SEAL_ROWS: usize = 4096;
const PREAGG_SAMPLE_PARTITIONS: usize = 2;

pub(crate) struct DriverRadixStage {
    saved_local: Option<SavedLocal>,
    saved_local_bytes: usize,
    pub(super) pre_agg: Option<PreAggBuffer>,
    local_rows_seen: usize,
    num_partitions: usize,
    store_hashes: bool,
    single_null_route: bool,
    final_stage: bool,
    staged_rows: usize,
    next_sample: usize,
    next_compact_bytes: usize,
    compact_min_bytes: usize,
    key_slabs: Vec<Option<DriverUtf8Slabs>>,
    arg_slabs: Vec<Option<DriverUtf8Slabs>>,
    parts: Vec<StagePart>,
    sealed: Vec<(usize, StagePart)>,
    sealed_bytes: usize,
    key_types: Vec<DataType>,
    arg_types: Vec<Option<DataType>>,
    pub(super) hash_buf: Vec<u64>,
    pub(super) packed_scratch: Option<packed::Packed>,
    part_rows: Vec<Vec<usize>>,
}

impl DriverRadixStage {
    #[cfg(test)]
    pub(super) fn saved_local_table_count(&self) -> usize {
        self.saved_local
            .as_ref()
            .map_or(0, |saved| on_saved!(saved, ts => ts.len()))
    }

    pub(super) fn saved_integer_table(&mut self, hash: u64) -> Option<&mut I64AggTable> {
        match &mut self.saved_local {
            Some(SavedLocal::I64(tables))
                if !tables.is_empty() && tables.len().is_power_of_two() =>
            {
                let p = (hash >> 48) as usize & (tables.len() - 1);
                Some(&mut tables[p])
            }
            _ => None,
        }
    }

    pub(super) fn new(
        saved_local: SavedLocal,
        local_rows_seen: usize,
        key_types: &[DataType],
        arg_types: &[Option<DataType>],
        final_stage: bool,
        num_partitions: usize,
    ) -> Self {
        let num_partitions = num_partitions.max(2).next_power_of_two();
        let store_hashes = radix_stage_needs_hashes(key_types);
        let single_null_route = !matches!(saved_local, SavedLocal::Row(_));
        let saved_local_bytes = saved_local.approx_memory_bytes();
        let key_slabs = key_types
            .iter()
            .map(|dt| {
                matches!(dt, DataType::Utf8 | DataType::Binary).then(DriverUtf8Slabs::default)
            })
            .collect();
        let arg_slabs = arg_types
            .iter()
            .map(|opt| {
                opt.as_ref()
                    .is_some_and(|dt| matches!(dt, DataType::Utf8 | DataType::Binary))
                    .then(DriverUtf8Slabs::default)
            })
            .collect();
        let parts = (0..num_partitions)
            .map(|_| StagePart::new(key_types, arg_types))
            .collect();
        Self {
            saved_local: Some(saved_local),
            saved_local_bytes,
            pre_agg: None,
            local_rows_seen,
            num_partitions,
            store_hashes,
            single_null_route,
            final_stage,
            staged_rows: 0,
            next_sample: 4096,
            next_compact_bytes: usize::MAX,
            compact_min_bytes: usize::MAX,
            key_slabs,
            arg_slabs,
            parts,
            sealed: Vec::new(),
            sealed_bytes: 0,
            key_types: key_types.to_vec(),
            arg_types: arg_types.to_vec(),
            hash_buf: Vec::new(),
            packed_scratch: None,
            part_rows: vec![Vec::new(); num_partitions],
        }
    }

    /// Creates a radix stage fronted by an L2-bounded pre-aggregation table that flushes
    /// partial states (`final_stage = true`) into 256-way lock-free radix partitions.
    pub(super) fn new_pre_agg(
        pre_agg: PreAggBuffer,
        key_types: &[DataType],
        partial_arg_types: &[Option<DataType>],
        num_partitions: usize,
        compact_init_bytes: usize,
    ) -> Self {
        let num_partitions = num_partitions.max(2).next_power_of_two();
        let store_hashes = radix_stage_needs_hashes(key_types);
        let single_null_route = !matches!(pre_agg, PreAggBuffer::Row(_));
        let key_slabs = key_types
            .iter()
            .map(|dt| {
                matches!(dt, DataType::Utf8 | DataType::Binary).then(DriverUtf8Slabs::default)
            })
            .collect();
        let arg_slabs = partial_arg_types
            .iter()
            .map(|opt| {
                opt.as_ref()
                    .is_some_and(|dt| matches!(dt, DataType::Utf8 | DataType::Binary))
                    .then(DriverUtf8Slabs::default)
            })
            .collect();
        let parts = (0..num_partitions)
            .map(|_| StagePart::new(key_types, partial_arg_types))
            .collect();
        Self {
            saved_local: None,
            saved_local_bytes: 0,
            pre_agg: Some(pre_agg),
            local_rows_seen: 0,
            num_partitions,
            store_hashes,
            single_null_route,
            final_stage: true,
            staged_rows: 0,
            next_sample: usize::MAX,
            next_compact_bytes: if compact_init_bytes == 0 {
                usize::MAX
            } else {
                compact_init_bytes
            },
            compact_min_bytes: compact_init_bytes,
            key_slabs,
            arg_slabs,
            parts,
            sealed: Vec::new(),
            sealed_bytes: 0,
            key_types: key_types.to_vec(),
            arg_types: partial_arg_types.to_vec(),
            hash_buf: Vec::new(),
            packed_scratch: None,
            part_rows: vec![Vec::new(); num_partitions],
        }
    }

    pub(super) fn flush_pre_agg(&mut self, init_cap: usize) -> exn::Result<usize, ExecError> {
        let Some(mut pre_agg) = self.pre_agg.take() else {
            return Ok(0);
        };
        let res = pre_agg.flush_into_stage(self, init_cap);
        self.pre_agg = Some(pre_agg);
        res
    }

    pub(super) fn flush_partitioned_tables<K: GroupKeyStore>(
        &mut self,
        tables: Vec<AggHashTable<K>>,
    ) -> exn::Result<usize, ExecError> {
        let mut flushed = 0usize;
        for table in tables {
            flushed = flushed.saturating_add(flush_table_into_stage(table, self)?);
        }
        Ok(flushed)
    }

    /// Probes up to two largest sample partitions once staged bytes cross `next_compact_bytes`.
    /// Estimates the driver's distinct group count from the compacted sample and compares
    /// measured `staged_bytes` against estimated `Partitioned` memory
    /// (`est_unique_groups * part_alloc_entry_bytes`):
    /// - If `staged_bytes <= est_part_bytes * 1.25` (and not saving memory under a tight bounded
    ///   pool), keeps the compacted sample partitions, backs off the threshold by `1.5×`, and
    ///   returns `Ok(None)` (~20 µs overhead).
    /// - Otherwise, returns the prepared bailout bundle so the caller folds this driver once back
    ///   into `AdaptiveState::Partitioned`, capping memory at `O(G_driver)`.
    pub(super) fn check_pre_agg_duplication(
        &mut self,
        specs: &Arc<Vec<AggSpec>>,
        part_alloc_entry_bytes: usize,
        pool: Option<&MemoryPool>,
    ) -> exn::Result<Option<PreAggBailSample>, ExecError> {
        if self.pre_agg.is_none() || self.next_compact_bytes == usize::MAX {
            return Ok(None);
        }
        let staged_bytes = self.staged_part_bytes();
        if staged_bytes < self.next_compact_bytes {
            return Ok(None);
        }

        let mut part_counts = vec![0usize; self.num_partitions];
        for (p, part) in self.parts.iter().enumerate() {
            part_counts[p] = part.num_rows;
        }
        for (p, part) in &self.sealed {
            part_counts[*p] = part_counts[*p].saturating_add(part.num_rows);
        }
        let mut ranked: Vec<(usize, usize)> = part_counts
            .into_iter()
            .enumerate()
            .filter(|&(_, count)| count > 0)
            .collect();
        ranked.sort_unstable_by_key(|a| std::cmp::Reverse(a.1));
        ranked.truncate(PREAGG_SAMPLE_PARTITIONS);
        let sample_in_rows: usize = ranked.iter().map(|&(_, c)| c).sum();
        if sample_in_rows < PREAGG_COMPACT_MIN_SAMPLE_ROWS {
            let step = (staged_bytes / 2).min(PREAGG_COMPACT_MAX_STEP_BYTES);
            self.next_compact_bytes = staged_bytes
                .saturating_add(step)
                .max(self.compact_min_bytes);
            return Ok(None);
        }
        let sample_parts: Vec<usize> = ranked.iter().map(|&(p, _)| p).collect();

        let old_key_bufs: Arc<Vec<Option<Arc<Vec<StringBuffer>>>>> = Arc::new(
            self.key_slabs
                .iter()
                .map(|s| s.as_ref().map(|sl| Arc::new(sl.buffers.clone())))
                .collect(),
        );
        let old_arg_bufs: Arc<Vec<Option<Arc<Vec<StringBuffer>>>>> = Arc::new(
            self.arg_slabs
                .iter()
                .map(|s| s.as_ref().map(|sl| Arc::new(sl.buffers.clone())))
                .collect(),
        );
        let headroom = StringArena::headroom(pool);
        let kind = match self.pre_agg.as_ref().expect("pre_agg present") {
            PreAggBuffer::I64(_) => CompactKeyKind::I64(self.key_types[0].clone()),
            PreAggBuffer::Utf8(_) => CompactKeyKind::Utf8,
            PreAggBuffer::Row(_) => CompactKeyKind::Row(
                self.key_types.clone(),
                packed::Layout::static_fixed(&self.key_types),
            ),
        };

        let mut sample_pieces: Vec<Vec<StagePart>> =
            (0..sample_parts.len()).map(|_| Vec::new()).collect();
        let mut remaining_sealed = Vec::with_capacity(self.sealed.len());
        let mut remaining_sealed_bytes = 0usize;
        for (p, part) in std::mem::take(&mut self.sealed) {
            if let Some(idx) = sample_parts.iter().position(|&sp| sp == p) {
                if part.num_rows > 0 {
                    sample_pieces[idx].push(part);
                }
            } else {
                remaining_sealed_bytes += part.allocated_bytes();
                remaining_sealed.push((p, part));
            }
        }
        for (idx, &sp) in sample_parts.iter().enumerate() {
            let active = std::mem::replace(
                &mut self.parts[sp],
                StagePart::new(&self.key_types, &self.arg_types),
            );
            if active.num_rows > 0 {
                sample_pieces[idx].push(active);
            }
        }
        self.sealed = remaining_sealed;
        self.sealed_bytes = remaining_sealed_bytes;

        let mut gids = Vec::new();
        let mut sampled = Vec::with_capacity(sample_parts.len());
        let mut sample_out_rows = 0usize;
        for (sp, pieces) in sample_parts.into_iter().zip(sample_pieces) {
            let tbl = compact_pieces_into_table(
                &kind,
                specs,
                pieces,
                &old_key_bufs,
                &old_arg_bufs,
                headroom,
                &mut gids,
            )?;
            sample_out_rows = sample_out_rows.saturating_add(tbl.num_groups());
            sampled.push((sp, tbl));
        }
        let est_unique_groups = ((self.staged_rows as u128).saturating_mul(sample_out_rows as u128)
            / (sample_in_rows.max(1) as u128)) as usize;
        let est_part_bytes = est_unique_groups.saturating_mul(part_alloc_entry_bytes);
        // Only bail out into an in-memory partitioned fold when the pool can accommodate
        // destination table growth while staged pieces remain retained; tighter bounded pools
        // stay in `Radix` so the normal charge/spill path can flush cleanly without losing state.
        let fold_headroom_needed = est_part_bytes.saturating_add(staged_bytes / 4);
        let can_fold_in_pool =
            pool.is_none_or(|p| !p.is_bounded() || p.available_bytes() >= fold_headroom_needed);
        let tight_pool_saves_memory = pool.is_some_and(|p| {
            p.is_bounded()
                && p.available_bytes() < staged_bytes.saturating_mul(2)
                && staged_bytes > est_part_bytes
        });
        let should_bail = can_fold_in_pool
            && (staged_bytes.saturating_mul(100)
                > est_part_bytes.saturating_mul(PREAGG_BAIL_MAX_MEM_RATIO_PCT)
                || tight_pool_saves_memory);

        if !should_bail {
            for (sp, tbl) in sampled {
                let (active, extra_sealed) = emit_compacted_table_into_parts(
                    tbl,
                    &self.key_types,
                    &self.arg_types,
                    self.store_hashes,
                    &mut self.key_slabs,
                    &mut self.arg_slabs,
                )?;
                self.parts[sp] = active;
                for part in extra_sealed {
                    self.sealed_bytes += part.allocated_bytes();
                    self.sealed.push((sp, part));
                }
            }
            self.staged_rows = self
                .staged_rows
                .saturating_sub(sample_in_rows.saturating_sub(sample_out_rows));
            let step = (staged_bytes / 2).min(PREAGG_COMPACT_MAX_STEP_BYTES);
            self.next_compact_bytes = staged_bytes
                .saturating_add(step)
                .max(self.compact_min_bytes);
            return Ok(None);
        }

        Ok(Some(PreAggBailSample {
            est_unique_groups,
            sampled,
            old_key_bufs,
            old_arg_bufs,
            headroom,
        }))
    }

    /// Consumes a `PreAggRadix` stage and folds its `pre_agg`, sampled tables, and all
    /// staged partitions once into an `AdaptiveState::Partitioned` state with
    /// `preagg_next_check_rows = usize::MAX` (never re-entering `PreAggRadix`).
    ///
    /// When `self.num_partitions >= target_partitions` (`direct_map`), folds destination
    /// partition by destination partition (`d in 0..target_partitions`), dropping each
    /// consumed `StagePart` immediately so live memory transitions monotonically without
    /// double-buffering staged and partitioned tables simultaneously.
    ///
    /// Slot growth in the destination tables is admitted against `merge`, which the
    /// caller attaches to the query pool and reconciles with the driver charge.
    pub(super) fn into_partitioned_state(
        mut self,
        target_partitions: usize,
        sample: PreAggBailSample,
        specs: &Arc<Vec<AggSpec>>,
        merge: &mut MemoryReservation,
    ) -> exn::Result<DriverAggState, ExecError> {
        let target_partitions = target_partitions.max(1).next_power_of_two();
        let direct_map = self.num_partitions >= target_partitions;
        let dst_mask = target_partitions - 1;
        // Release radix scratch buffers before allocating destination partition tables.
        self.hash_buf = Vec::new();
        self.part_rows = Vec::new();
        self.packed_scratch = None;
        self.key_slabs = Vec::new();
        self.arg_slabs = Vec::new();

        let mut sealed_by_part: Vec<Vec<StagePart>> =
            (0..self.num_partitions).map(|_| Vec::new()).collect();
        for (p, part) in std::mem::take(&mut self.sealed) {
            if part.num_rows > 0 {
                sealed_by_part[p].push(part);
            }
        }
        let mut parts: Vec<Option<StagePart>> = std::mem::take(&mut self.parts)
            .into_iter()
            .map(Some)
            .collect();
        let pre_agg = self.pre_agg.take().expect("pre_agg present");
        let PreAggBailSample {
            est_unique_groups: _,
            sampled,
            old_key_bufs,
            old_arg_bufs,
            headroom,
        } = sample;
        let mut sampled_by_part: Vec<Option<CompactedTable>> =
            (0..self.num_partitions).map(|_| None).collect();
        for (sp, s_tbl) in sampled {
            sampled_by_part[sp] = Some(s_tbl);
        }
        let mut gids = Vec::new();

        match pre_agg {
            PreAggBuffer::I64(AdaptiveState::Local { table, .. }) => {
                let mut partitions = table.split_into_partitions(target_partitions);
                if direct_map {
                    for (d, dst) in partitions.iter_mut().enumerate() {
                        for p in (d..self.num_partitions).step_by(target_partitions) {
                            if let Some(CompactedTable::I64(mut s_tbl)) = sampled_by_part[p].take()
                            {
                                dst.merge_from(&mut s_tbl, merge)?;
                                continue;
                            }
                            let mut pieces = std::mem::take(&mut sealed_by_part[p]);
                            if let Some(active) = parts[p].take().filter(|a| a.num_rows > 0) {
                                pieces.push(active);
                            }
                            if !pieces.is_empty() {
                                let before = dst.approx_memory_bytes();
                                probe_i64_pieces_into(dst, pieces, &old_arg_bufs, &mut gids)?;
                                let delta = dst.approx_memory_bytes().saturating_sub(before);
                                if delta > 0 {
                                    merge.try_grow(delta)?;
                                }
                            }
                        }
                    }
                } else {
                    let dt = self.key_types[0].clone();
                    for p in 0..self.num_partitions {
                        if let Some(CompactedTable::I64(s_tbl)) = sampled_by_part[p].take() {
                            merge_table_into_partitions(
                                &mut partitions,
                                s_tbl,
                                p,
                                false,
                                dst_mask,
                                merge,
                            )?;
                            continue;
                        }
                        let mut pieces = std::mem::take(&mut sealed_by_part[p]);
                        if let Some(active) = parts[p].take().filter(|a| a.num_rows > 0) {
                            pieces.push(active);
                        }
                        if pieces.is_empty() {
                            continue;
                        }
                        let mut tmp = AggHashTable::with_config(&dt, Arc::clone(specs), 16);
                        probe_i64_pieces_into(&mut tmp, pieces, &old_arg_bufs, &mut gids)?;
                        let tmp_bytes = tmp.approx_memory_bytes();
                        if tmp_bytes > 0 {
                            merge.try_grow(tmp_bytes)?;
                        }
                        merge_table_into_partitions(
                            &mut partitions,
                            tmp,
                            p,
                            false,
                            dst_mask,
                            merge,
                        )?;
                        merge.shrink(tmp_bytes);
                    }
                }
                Ok(DriverAggState::I64(AdaptiveState::Partitioned {
                    partitions,
                    hash_buf: Vec::new(),
                    part_rows: vec![Vec::new(); target_partitions],
                    part_gids: vec![Vec::new(); target_partitions],
                    rows_seen: 0,
                    radix_decided: true,
                    preagg_prev_rows: 0,
                    preagg_prev_groups: 0,
                    preagg_next_check_rows: usize::MAX,
                }))
            }
            PreAggBuffer::Utf8(AdaptiveState::Local { table, .. }) => {
                let mut partitions = table.split_into_partitions(target_partitions);
                if direct_map {
                    for (d, dst) in partitions.iter_mut().enumerate() {
                        for p in (d..self.num_partitions).step_by(target_partitions) {
                            if let Some(CompactedTable::Utf8(mut s_tbl)) = sampled_by_part[p].take()
                            {
                                dst.merge_from(&mut s_tbl, merge)?;
                                continue;
                            }
                            let mut pieces = std::mem::take(&mut sealed_by_part[p]);
                            if let Some(active) = parts[p].take().filter(|a| a.num_rows > 0) {
                                pieces.push(active);
                            }
                            if !pieces.is_empty() {
                                let before = dst.approx_memory_bytes();
                                probe_utf8_pieces_into(
                                    dst,
                                    pieces,
                                    &old_key_bufs,
                                    &old_arg_bufs,
                                    headroom,
                                    &mut gids,
                                )?;
                                let delta = dst.approx_memory_bytes().saturating_sub(before);
                                if delta > 0 {
                                    merge.try_grow(delta)?;
                                }
                            }
                        }
                    }
                } else {
                    for p in 0..self.num_partitions {
                        if let Some(CompactedTable::Utf8(s_tbl)) = sampled_by_part[p].take() {
                            merge_table_into_partitions(
                                &mut partitions,
                                s_tbl,
                                p,
                                false,
                                dst_mask,
                                merge,
                            )?;
                            continue;
                        }
                        let mut pieces = std::mem::take(&mut sealed_by_part[p]);
                        if let Some(active) = parts[p].take().filter(|a| a.num_rows > 0) {
                            pieces.push(active);
                        }
                        if pieces.is_empty() {
                            continue;
                        }
                        let mut tmp = AggHashTable::with_config(&(), Arc::clone(specs), 16);
                        probe_utf8_pieces_into(
                            &mut tmp,
                            pieces,
                            &old_key_bufs,
                            &old_arg_bufs,
                            headroom,
                            &mut gids,
                        )?;
                        let tmp_bytes = tmp.approx_memory_bytes();
                        if tmp_bytes > 0 {
                            merge.try_grow(tmp_bytes)?;
                        }
                        merge_table_into_partitions(
                            &mut partitions,
                            tmp,
                            p,
                            false,
                            dst_mask,
                            merge,
                        )?;
                        merge.shrink(tmp_bytes);
                    }
                }
                Ok(DriverAggState::Utf8(AdaptiveState::Partitioned {
                    partitions,
                    hash_buf: Vec::new(),
                    part_rows: vec![Vec::new(); target_partitions],
                    part_gids: vec![Vec::new(); target_partitions],
                    rows_seen: 0,
                    radix_decided: true,
                    preagg_prev_rows: 0,
                    preagg_prev_groups: 0,
                    preagg_next_check_rows: usize::MAX,
                }))
            }
            PreAggBuffer::Row(AdaptiveState::Local { table, .. }) => {
                let mut partitions = table.split_into_partitions(target_partitions);
                let static_layout = packed::Layout::static_fixed(&self.key_types);
                if direct_map {
                    for (d, dst) in partitions.iter_mut().enumerate() {
                        for p in (d..self.num_partitions).step_by(target_partitions) {
                            if let Some(CompactedTable::Row(mut s_tbl)) = sampled_by_part[p].take()
                            {
                                dst.merge_from(&mut s_tbl, merge)?;
                                continue;
                            }
                            let mut pieces = std::mem::take(&mut sealed_by_part[p]);
                            if let Some(active) = parts[p].take().filter(|a| a.num_rows > 0) {
                                pieces.push(active);
                            }
                            if pieces.is_empty() {
                                continue;
                            }
                            if dst.num_groups == 0 && dst.keys.packed.is_none() {
                                if let Some(layout) = static_layout.as_ref() {
                                    dst.keys.packed =
                                        Some(packed::Packed::empty_static(layout.clone()));
                                }
                            }
                            let before = dst.approx_memory_bytes();
                            probe_row_pieces_into(
                                dst,
                                pieces,
                                static_layout.as_ref(),
                                &old_key_bufs,
                                &old_arg_bufs,
                                headroom,
                                &mut gids,
                            )?;
                            dst.keys.batch_scratch = None;
                            let delta = dst.approx_memory_bytes().saturating_sub(before);
                            if delta > 0 {
                                merge.try_grow(delta)?;
                            }
                        }
                    }
                } else {
                    for p in 0..self.num_partitions {
                        if let Some(CompactedTable::Row(s_tbl)) = sampled_by_part[p].take() {
                            merge_table_into_partitions(
                                &mut partitions,
                                s_tbl,
                                p,
                                false,
                                dst_mask,
                                merge,
                            )?;
                            continue;
                        }
                        let mut pieces = std::mem::take(&mut sealed_by_part[p]);
                        if let Some(active) = parts[p].take().filter(|a| a.num_rows > 0) {
                            pieces.push(active);
                        }
                        if pieces.is_empty() {
                            continue;
                        }
                        let mut tmp: GenericAggTable =
                            AggHashTable::with_config(&self.key_types, Arc::clone(specs), 16);
                        if let Some(layout) = static_layout.as_ref() {
                            tmp.keys.packed = Some(packed::Packed::empty_static(layout.clone()));
                        }
                        probe_row_pieces_into(
                            &mut tmp,
                            pieces,
                            static_layout.as_ref(),
                            &old_key_bufs,
                            &old_arg_bufs,
                            headroom,
                            &mut gids,
                        )?;
                        let tmp_bytes = tmp.approx_memory_bytes();
                        if tmp_bytes > 0 {
                            merge.try_grow(tmp_bytes)?;
                        }
                        merge_table_into_partitions(
                            &mut partitions,
                            tmp,
                            p,
                            false,
                            dst_mask,
                            merge,
                        )?;
                        merge.shrink(tmp_bytes);
                    }
                }
                Ok(DriverAggState::Row(AdaptiveState::Partitioned {
                    partitions,
                    hash_buf: Vec::new(),
                    part_rows: vec![Vec::new(); target_partitions],
                    part_gids: vec![Vec::new(); target_partitions],
                    rows_seen: 0,
                    radix_decided: true,
                    preagg_prev_rows: 0,
                    preagg_prev_groups: 0,
                    preagg_next_check_rows: usize::MAX,
                }))
            }
            _ => unreachable!("PreAggBuffer always stays Local"),
        }
    }

    fn staged_part_bytes(&self) -> usize {
        self.sealed_bytes
            + self
                .parts
                .iter()
                .map(StagePart::allocated_bytes)
                .fold(0usize, usize::saturating_add)
    }

    fn into_pieces(self) -> impl Iterator<Item = (usize, PartitionPiece)> {
        let freeze = |cols: Vec<Option<DriverUtf8Slabs>>| {
            Arc::new(
                cols.into_iter()
                    .map(|s| s.map(DriverUtf8Slabs::finish))
                    .collect::<Vec<_>>(),
            )
        };
        let final_stage = self.final_stage;
        let key_utf8_bufs = freeze(self.key_slabs);
        let arg_utf8_bufs = freeze(self.arg_slabs);
        self.sealed
            .into_iter()
            .chain(self.parts.into_iter().enumerate())
            .filter(|(_, p)| p.num_rows > 0)
            .map(move |(p, part)| {
                (
                    p,
                    PartitionPiece {
                        part,
                        final_stage,
                        key_utf8_bufs: key_utf8_bufs.clone(),
                        arg_utf8_bufs: arg_utf8_bufs.clone(),
                    },
                )
            })
    }

    pub(super) fn spill_partials(
        mut self,
        specs: &Arc<Vec<AggSpec>>,
        schema: &Arc<Schema>,
        batch_size: usize,
        mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        if let Some(pre_agg) = self.pre_agg.take() {
            pre_agg.spill_partials(schema, batch_size, &mut emit)?;
        }
        if let Some(saved) = self.saved_local.take() {
            on_saved!(saved, ts => {
                for t in ts {
                    if t.num_groups > 0 {
                        t.emit_batches_with(schema, &HashAggMode::Partial, batch_size, &mut emit)?;
                    }
                }
            });
        }
        for (_, piece) in self.into_pieces() {
            let final_stage = piece.final_stage;
            piece.for_each_partial(specs, schema, final_stage, batch_size, &mut emit)?;
        }
        Ok(())
    }

    pub(super) fn num_partitions(&self) -> usize {
        self.num_partitions
    }

    pub(super) fn memory_with_slabs(&self, slabs: &mut SharedSlabs) -> usize {
        let saved = self
            .saved_local
            .as_ref()
            .map_or(0, |s| s.approx_memory_bytes_dedup(slabs));
        let pre_agg_raw = self
            .pre_agg
            .as_ref()
            .map_or(0, PreAggBuffer::approx_memory_bytes);
        let pre_agg = self
            .pre_agg
            .as_ref()
            .map_or(0, |p| p.approx_memory_bytes_dedup(slabs));
        let mut bytes = self
            .approx_memory_bytes()
            .saturating_sub(self.saved_local_bytes)
            .saturating_sub(pre_agg_raw)
            .saturating_add(saved)
            .saturating_add(pre_agg);
        for col in self.key_slabs.iter().chain(&self.arg_slabs).flatten() {
            for buf in &col.buffers {
                buf.visit_allocation(&mut |id, size| {
                    if slabs.insert((id, size), size).is_none() {
                        bytes = bytes.saturating_add(size);
                    }
                });
            }
        }
        bytes
    }

    pub(super) fn approx_memory_bytes(&self) -> usize {
        let mut bytes = self.saved_local_bytes
            + self
                .pre_agg
                .as_ref()
                .map_or(0, PreAggBuffer::approx_memory_bytes)
            + self.hash_buf.capacity() * size_of::<u64>()
            + self
                .packed_scratch
                .as_ref()
                .map_or(0, packed::Packed::allocated_bytes)
            + self.part_rows.capacity() * size_of::<Vec<usize>>()
            + self.parts.capacity() * size_of::<StagePart>();
        bytes += self.sealed_bytes + self.sealed.capacity() * size_of::<(usize, StagePart)>();
        for (part, rows) in self.parts.iter().zip(&self.part_rows) {
            bytes += rows.capacity() * size_of::<usize>() + part.allocated_bytes();
        }
        for col in self.key_slabs.iter().chain(&self.arg_slabs).flatten() {
            bytes += col.buffers.capacity() * size_of::<StringBuffer>()
                + col.id_to_idx.capacity() * size_of::<((usize, usize), u32)>()
                + col
                    .last_arc
                    .as_ref()
                    .map_or(0, |(_, remap, _)| remap.capacity() * size_of::<u32>());
        }
        bytes
    }

    pub(super) fn has_groups(&self) -> bool {
        self.staged_rows > 0
            || self
                .saved_local
                .as_ref()
                .is_some_and(SavedLocal::has_groups)
            || self.pre_agg.as_ref().is_some_and(PreAggBuffer::has_groups)
    }

    /// Input no longer needs scatter scratch. Carry each staged buffer's private
    /// reservation into its partition so consumption releases that piece immediately.
    pub(super) fn finish_ingest(
        &mut self,
        driver: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        if self.pre_agg.is_some() {
            self.flush_pre_agg(64)?;
            self.pre_agg = None;
        }
        self.hash_buf = Vec::new();
        self.packed_scratch = None;
        for rows in &mut self.part_rows {
            *rows = Vec::new();
        }
        if driver.pool().is_some() {
            let mut slabs = SharedSlabs::default();
            let total = self.memory_with_slabs(&mut slabs);
            driver.shrink_to(total.saturating_sub(slabs.values().sum()), slabs);
            for part in self
                .parts
                .iter_mut()
                .chain(self.sealed.iter_mut().map(|(_, part)| part))
            {
                if part.num_rows > 0 {
                    let bytes = part.allocated_bytes().min(driver.bytes());
                    let mut charge =
                        MemoryReservation::new(driver.pool().cloned(), "HashAggRadixInput");
                    charge.take_charge(driver, bytes)?;
                    part.charge = Some(charge);
                }
            }
        }
        Ok(())
    }

    pub(super) fn duplicate_tail(&mut self, active: &[usize]) -> bool {
        if self.staged_rows < self.next_sample {
            return false;
        }
        self.next_sample = self.staged_rows.saturating_add(4096);
        let n = if active.is_empty() {
            self.hash_buf.len()
        } else {
            active.len()
        };
        let sample = n.min(256);
        if sample < 2 {
            return false;
        }
        let mut seen = TableSet::default();
        for i in 0..sample {
            let at = i * n / sample;
            seen.insert(self.hash_buf[if active.is_empty() { at } else { active[at] }]);
        }
        seen.len() * 2 < sample
    }

    /// Lock-free column-wise scatter of one batch into this driver's local radix buffers.
    pub(super) fn scatter_batch(
        &mut self,
        key_vecs: &[Arc<Vector>],
        arg_vecs: &[Option<Arc<Vector>>],
        active_indices: &[usize],
        num_rows: usize,
    ) -> exn::Result<(), ExecError> {
        let dictionary_validity;
        let single_nulls = if self.single_null_route {
            match key_vecs[0].as_ref() {
                Vector::Flat(f) => f.nulls(),
                Vector::Dictionary(d) if !d.values.may_have_nulls() => d.nulls.as_ref(),
                key @ Vector::Dictionary(_) => {
                    dictionary_validity = key.null_bitmap();
                    dictionary_validity.as_ref()
                }
                _ => None,
            }
        } else {
            None
        };
        let single_const_null = self.single_null_route
            && matches!(key_vecs[0].as_ref(), Vector::Constant(c) if c.value.is_null());

        let active_count = if active_indices.is_empty() {
            num_rows
        } else {
            active_indices.len()
        };
        self.staged_rows += active_count;
        scatter_partition_rows(
            &mut self.part_rows,
            &self.hash_buf,
            active_indices,
            num_rows,
            single_nulls,
            single_const_null,
            self.num_partitions,
        );

        // A skewed bucket must still be convertible to vectors and spill partials
        // one input batch at a time, including Binary and Variant materialization.
        for (p, rows) in self.part_rows.iter().enumerate() {
            let part = &mut self.parts[p];
            if !rows.is_empty()
                && part.num_rows > 0
                && part.num_rows + rows.len() > num_rows.max(4096)
            {
                self.sealed_bytes += part.allocated_bytes();
                let empty = StagePart::new(&self.key_types, &self.arg_types);
                self.sealed.push((p, std::mem::replace(part, empty)));
            }
        }
        if self.store_hashes {
            for (p, rows) in self.part_rows.iter().enumerate() {
                if rows.is_empty() {
                    continue;
                }
                let dst = &mut self.parts[p];
                dst.num_rows += rows.len();
                dst.hashes.reserve(rows.len());
                for &r in rows {
                    dst.hashes.push(self.hash_buf[r]);
                }
            }
        } else {
            for (p, rows) in self.part_rows.iter().enumerate() {
                self.parts[p].num_rows += rows.len();
            }
        }

        for (ki, kv) in key_vecs.iter().enumerate() {
            scatter_column(
                kv.as_ref(),
                &self.part_rows,
                &mut self.parts,
                self.key_slabs[ki].as_mut(),
                |part| &mut part.key_cols[ki],
            )?;
        }
        for (ai, av) in arg_vecs.iter().enumerate() {
            if let Some(vec) = av {
                scatter_column(
                    vec.as_ref(),
                    &self.part_rows,
                    &mut self.parts,
                    self.arg_slabs[ai].as_mut(),
                    |part| part.arg_cols[ai].as_mut().expect("StageCol present"),
                )?;
            }
        }
        Ok(())
    }
}

fn scatter_column(
    vec: &Vector,
    part_rows: &[Vec<usize>],
    parts: &mut [StagePart],
    mut slabs: Option<&mut DriverUtf8Slabs>,
    mut get_col: impl FnMut(&mut StagePart) -> &mut StageCol,
) -> exn::Result<(), ExecError> {
    let flat;
    let flat = match vec {
        Vector::Constant(c) => {
            let view = match (&c.value, slabs.as_deref_mut()) {
                (ScalarValue::Utf8(s), Some(sl)) => Some(sl.push_constant(s.as_bytes())),
                (ScalarValue::Binary(b), Some(sl)) => Some(sl.push_constant(b)),
                _ => None,
            };
            for (part, rows) in parts.iter_mut().zip(part_rows) {
                if !rows.is_empty() {
                    get_col(part).append_constant(&c.value, rows.len(), view)?;
                }
            }
            return Ok(());
        }
        Vector::Flat(f) => f,
        Vector::Dictionary(_) => {
            flat = vec.to_flat();
            &flat
        }
    };
    let remap = match (flat, slabs) {
        (FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. }, Some(s)) => {
            Some(s.resolve(buffers))
        }
        _ => None,
    };
    for (part, rows) in parts.iter_mut().zip(part_rows) {
        if !rows.is_empty() {
            get_col(part).append_from_flat(flat, rows, remap)?;
        }
    }
    Ok(())
}

/// Pre-adopts any `StringBuffer` slab shared across multiple drivers in a partition so
/// even driver 0's out-of-line strings never copy bytes into `StringArena::tail`.
fn pre_adopt_partition_utf8_slabs(
    arena: &mut StringArena,
    pieces: &[PartitionPiece],
    col_idx: usize,
    headroom: usize,
) {
    if pieces.len() < 2 {
        return;
    }
    let Some(first) = pieces[0].key_utf8_bufs[col_idx].as_ref() else {
        return;
    };
    let Some(second) = pieces[1].key_utf8_bufs[col_idx].as_ref() else {
        return;
    };
    if !first.is_empty()
        && first.len() == second.len()
        && first
            .iter()
            .zip(second.iter())
            .all(|(a, b)| a.identity_key() == b.identity_key())
    {
        // Present the identical slab twice so `prepare_batch_input` adopts it zero-copy
        // before driver 0's rows are inserted (respecting `MAX_ADOPTED_INPUT_SLAB_BYTES`).
        arena.prepare_shared_input(first, headroom);
        arena.prepare_shared_input(first, headroom);
    }
}

pub(super) struct PreAggBailSample {
    pub(super) est_unique_groups: usize,
    sampled: Vec<(usize, CompactedTable)>,
    old_key_bufs: Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    old_arg_bufs: Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    headroom: usize,
}

fn merge_table_into_partitions<K: GroupKeyStore>(
    partitions: &mut [AggHashTable<K>],
    mut donor: AggHashTable<K>,
    src_part: usize,
    direct_map: bool,
    dst_mask: usize,
    merge: &mut MemoryReservation,
) -> exn::Result<(), ExecError> {
    if donor.num_groups == 0 {
        return Ok(());
    }
    if direct_map {
        partitions[src_part & dst_mask].merge_from(&mut donor, merge)?;
    } else {
        for (q, mut sub) in donor
            .split_into_partitions(partitions.len())
            .into_iter()
            .enumerate()
        {
            if sub.num_groups > 0 {
                partitions[q].merge_from(&mut sub, merge)?;
            }
        }
    }
    Ok(())
}

fn probe_i64_pieces_into(
    tbl: &mut I64AggTable,
    pieces: Vec<StagePart>,
    arg_bufs: &Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    gids: &mut Vec<u32>,
) -> exn::Result<(), ExecError> {
    for mut part in pieces {
        let key_vec = part.key_cols.remove(0).into_vector(None);
        let Vector::Flat(flat) = &key_vec else {
            unreachable!("I64 StageCol emits FlatVector");
        };
        tbl.check_group_capacity(flat.len())?;
        gids.clear();
        tbl.probe_integer_batch(flat, None, &[], gids);
        update_accs_from_stage(&mut tbl.accs, gids, part.arg_cols, arg_bufs, true)?;
    }
    Ok(())
}

fn probe_utf8_pieces_into(
    tbl: &mut Utf8AggTable,
    pieces: Vec<StagePart>,
    key_bufs: &Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    arg_bufs: &Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    headroom: usize,
    gids: &mut Vec<u32>,
) -> exn::Result<(), ExecError> {
    for mut part in pieces {
        let key_vec = part.key_cols.remove(0).into_vector(key_bufs[0].as_ref());
        let hashes = std::mem::take(&mut part.hashes);
        let Vector::Flat(flat) = &key_vec else {
            unreachable!("Utf8 StageCol emits FlatVector");
        };
        tbl.check_group_capacity(hashes.len())?;
        gids.clear();
        gids.reserve(hashes.len());
        tbl.probe_utf8_batch(flat, &hashes, None, true, headroom, gids);
        update_accs_from_stage(&mut tbl.accs, gids, part.arg_cols, arg_bufs, true)?;
    }
    Ok(())
}

fn probe_row_pieces_into(
    tbl: &mut GenericAggTable,
    pieces: Vec<StagePart>,
    static_layout: Option<&packed::Layout>,
    key_bufs: &Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    arg_bufs: &Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    headroom: usize,
    gids: &mut Vec<u32>,
) -> exn::Result<(), ExecError> {
    for mut part in pieces {
        let key_vecs: Vec<Vector> = std::mem::take(&mut part.key_cols)
            .into_iter()
            .enumerate()
            .map(|(ki, c)| c.into_vector(key_bufs[ki].as_ref()))
            .collect();
        let resolved: Vec<ResolvedKeyVec<'_>> =
            key_vecs.iter().map(ResolvedKeyVec::from_vector).collect();
        let readers: Vec<KeyColReader<'_>> =
            resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        let num_rows = part.num_rows;
        tbl.check_group_capacity(num_rows)?;
        gids.clear();
        gids.reserve(num_rows);
        tbl.keys.prepare_batch_readers(&readers, headroom);
        let reuse = tbl.keys.batch_scratch.take();
        let packed = if let Some(layout) = static_layout {
            Some(packed::Packed::batch_static(
                layout.clone(),
                &readers,
                num_rows,
                reuse,
            ))
        } else {
            packed::Packed::batch(std::slice::from_ref(tbl), &readers, num_rows, reuse)
        };
        let hashes = fill_row_hashes(
            &mut part,
            packed.as_ref(),
            static_layout.is_some(),
            &key_vecs,
        );
        tbl.probe_batch(packed.as_ref(), &readers, &hashes, &[], gids);
        tbl.keys.batch_scratch = packed;
        update_accs_from_stage(&mut tbl.accs, gids, part.arg_cols, arg_bufs, true)?;
    }
    Ok(())
}

enum CompactKeyKind {
    I64(DataType),
    Utf8,
    Row(Vec<DataType>, Option<packed::Layout>),
}

enum CompactedTable {
    I64(I64AggTable),
    Utf8(Utf8AggTable),
    Row(GenericAggTable),
}

impl CompactedTable {
    fn num_groups(&self) -> usize {
        match self {
            Self::I64(t) => t.num_groups,
            Self::Utf8(t) => t.num_groups,
            Self::Row(t) => t.num_groups,
        }
    }
}

fn compact_pieces_into_table(
    kind: &CompactKeyKind,
    specs: &Arc<Vec<AggSpec>>,
    pieces: Vec<StagePart>,
    key_bufs: &Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    arg_bufs: &Arc<Vec<Option<Arc<Vec<StringBuffer>>>>>,
    headroom: usize,
    gids: &mut Vec<u32>,
) -> exn::Result<CompactedTable, ExecError> {
    match kind {
        CompactKeyKind::I64(dt) => {
            let mut tbl = AggHashTable::with_config(dt, Arc::clone(specs), 16);
            probe_i64_pieces_into(&mut tbl, pieces, arg_bufs, gids)?;
            Ok(CompactedTable::I64(tbl))
        }
        CompactKeyKind::Utf8 => {
            let mut tbl = AggHashTable::with_config(&(), Arc::clone(specs), 16);
            probe_utf8_pieces_into(&mut tbl, pieces, key_bufs, arg_bufs, headroom, gids)?;
            Ok(CompactedTable::Utf8(tbl))
        }
        CompactKeyKind::Row(types, static_layout) => {
            let mut tbl: GenericAggTable = AggHashTable::with_config(types, Arc::clone(specs), 16);
            if let Some(layout) = static_layout.as_ref() {
                tbl.keys.packed = Some(packed::Packed::empty_static(layout.clone()));
            }
            probe_row_pieces_into(
                &mut tbl,
                pieces,
                static_layout.as_ref(),
                key_bufs,
                arg_bufs,
                headroom,
                gids,
            )?;
            Ok(CompactedTable::Row(tbl))
        }
    }
}

fn emit_compacted_table_into_parts(
    tbl: CompactedTable,
    key_types: &[DataType],
    arg_types: &[Option<DataType>],
    store_hashes: bool,
    key_slabs: &mut [Option<DriverUtf8Slabs>],
    arg_slabs: &mut [Option<DriverUtf8Slabs>],
) -> exn::Result<(StagePart, Vec<StagePart>), ExecError> {
    match tbl {
        CompactedTable::I64(t) => emit_table_into_single_partition_parts(
            t,
            key_types,
            arg_types,
            store_hashes,
            key_slabs,
            arg_slabs,
        ),
        CompactedTable::Utf8(t) => emit_table_into_single_partition_parts(
            t,
            key_types,
            arg_types,
            store_hashes,
            key_slabs,
            arg_slabs,
        ),
        CompactedTable::Row(t) => emit_table_into_single_partition_parts(
            t,
            key_types,
            arg_types,
            store_hashes,
            key_slabs,
            arg_slabs,
        ),
    }
}

fn emit_table_into_single_partition_parts<K: GroupKeyStore>(
    mut table: AggHashTable<K>,
    key_types: &[DataType],
    arg_types: &[Option<DataType>],
    store_hashes: bool,
    key_slabs: &mut [Option<DriverUtf8Slabs>],
    arg_slabs: &mut [Option<DriverUtf8Slabs>],
) -> exn::Result<(StagePart, Vec<StagePart>), ExecError> {
    let total = table.num_groups;
    if total == 0 {
        return Ok((StagePart::new(key_types, arg_types), Vec::new()));
    }
    let backing = table.keys.prepare_emit();
    let mut sealed = Vec::new();
    let mut active = None;
    let mut rows_scratch = Vec::new();
    let mut start = 0usize;
    while start < total {
        let len = (total - start).min(PREAGG_COMPACT_SEAL_ROWS);
        let key_vecs = table.keys.emit_keys(start, len, &backing);
        let partial_cols = table.accs.emit_columns(start, len, HashAggMode::Partial)?;
        let mut part = StagePart::with_capacity(key_types, arg_types, store_hashes, len);
        part.num_rows = len;
        if store_hashes {
            for gid in start..start + len {
                part.hashes.push(table.keys.hash_at(&table.hashes, gid));
            }
        }
        rows_scratch.clear();
        rows_scratch.extend(0..len);
        let row_slice = std::slice::from_ref(&rows_scratch);
        let part_slice = std::slice::from_mut(&mut part);
        for (ki, kv) in key_vecs.iter().enumerate() {
            scatter_column(
                kv.as_ref(),
                row_slice,
                part_slice,
                key_slabs[ki].as_mut(),
                |dst| &mut dst.key_cols[ki],
            )?;
        }
        for (ai, av) in partial_cols.iter().enumerate() {
            scatter_column(
                av.as_ref(),
                row_slice,
                part_slice,
                arg_slabs[ai].as_mut(),
                |dst| dst.arg_cols[ai].as_mut().expect("StageCol present"),
            )?;
        }
        start += len;
        if start < total {
            sealed.push(part);
        } else {
            active = Some(part);
        }
    }
    Ok((
        active.unwrap_or_else(|| StagePart::new(key_types, arg_types)),
        sealed,
    ))
}

#[derive(Default)]
pub(super) struct RadixFinalizeStats {
    parts: AtomicU64,
    rehashes: AtomicU64,
    alloc_bytes: AtomicU64,
    preagg_flushes: AtomicU64,
    preagg_flushed_groups: AtomicU64,
    preagg_bails: AtomicU64,
}

impl RadixFinalizeStats {
    pub(super) fn record_preagg_flush(&self, flushed_groups: usize) {
        if flushed_groups > 0 {
            self.preagg_flushes.fetch_add(1, Ordering::Relaxed);
            self.preagg_flushed_groups
                .fetch_add(flushed_groups as u64, Ordering::Relaxed);
        }
    }

    pub(super) fn record_preagg_bail(&self) {
        self.preagg_bails.fetch_add(1, Ordering::Relaxed);
    }

    fn record_partition(&self, rehashes: u64, alloc_bytes: usize) {
        self.parts.fetch_add(1, Ordering::Relaxed);
        self.rehashes.fetch_add(rehashes, Ordering::Relaxed);
        self.alloc_bytes
            .fetch_add(alloc_bytes as u64, Ordering::Relaxed);
    }

    pub(super) fn note(&self) -> Option<String> {
        let parts = self.parts.load(Ordering::Relaxed);
        let bails = self.preagg_bails.load(Ordering::Relaxed);
        if parts == 0 {
            return (bails > 0).then(|| format!("preagg_bails={bails}"));
        }
        let rehashes = self.rehashes.load(Ordering::Relaxed);
        let alloc_bytes = self.alloc_bytes.load(Ordering::Relaxed);
        let flushes = self.preagg_flushes.load(Ordering::Relaxed);
        if flushes > 0 {
            let groups = self.preagg_flushed_groups.load(Ordering::Relaxed);
            if bails > 0 {
                Some(format!(
                    "radix_finalize: parts={parts}, rehashes={rehashes}, alloc_bytes={alloc_bytes}, preagg_flushes={flushes}, preagg_groups={groups}, preagg_bails={bails}"
                ))
            } else {
                Some(format!(
                    "radix_finalize: parts={parts}, rehashes={rehashes}, alloc_bytes={alloc_bytes}, preagg_flushes={flushes}, preagg_groups={groups}"
                ))
            }
        } else {
            Some(format!(
                "radix_finalize: parts={parts}, rehashes={rehashes}, alloc_bytes={alloc_bytes}"
            ))
        }
    }
}

pub(super) struct RadixFinalizeParams<'a> {
    pub(super) pool: Option<&'a Arc<MemoryPool>>,
    pub(super) spill: Option<&'a super::spill::AggSpillCoordinator>,
    pub(super) sink: Option<super::FinalGroupSink<'a>>,
    pub(super) stats: Option<&'a RadixFinalizeStats>,
    pub(super) key_types: &'a [DataType],
    pub(super) specs: &'a Arc<Vec<AggSpec>>,
    pub(super) radix_partitions: usize,
    pub(super) num_drivers: usize,
    pub(super) output_schema: &'a Arc<Schema>,
    pub(super) mode: &'a HashAggMode,
    pub(super) batch_size: usize,
}

#[expect(
    clippy::too_many_arguments,
    reason = "Internal generic partition-merge driver parameterizes table creation, slab pre-adoption, and key probing"
)]
fn finalize_radix_kind<K, P, F>(
    locals: Vec<AggHashTable<K>>,
    cfg: &K::Config,
    per_part_stages: Vec<Vec<PartitionPiece>>,
    params: &RadixFinalizeParams<'_>,
    radix_partitions: usize,
    p1_unique_ratio: f64,
    prepare_part: P,
    probe_piece: F,
) -> exn::Result<Vec<RowVector>, ExecError>
where
    K: GroupKeyStore,
    K::Config: Sync,
    P: Fn(&mut AggHashTable<K>, &[PartitionPiece]) + Sync,
    F: Fn(&mut AggHashTable<K>, &mut Vec<u32>, PartitionPiece) -> StagePart + Sync,
{
    let mut split_charge = MemoryReservation::new(params.pool.cloned(), "HashAggRadixSplit");
    // Splitting saved local tables first allocates a table per radix bucket. Keep
    // that allocation separate from the live driver input and partition workspaces.
    if let Some(spill) = params.spill {
        let mut slabs = SharedSlabs::default();
        let saved = locals
            .iter()
            .map(|t| t.approx_memory_bytes_dedup(&mut slabs))
            .fold(0usize, usize::saturating_add)
            .saturating_sub(slabs.values().sum());
        let fanout = locals
            .iter()
            .map(|t| t.num_groups.min(radix_partitions))
            .fold(0usize, usize::saturating_add)
            .saturating_mul(size_of::<AggHashTable<K>>() + 128);
        let estimate = saved.saturating_mul(2).saturating_add(fanout);
        if let Err(err) = split_charge.try_resize(estimate) {
            if err.code != goose_ir::ErrorCode::MemoryLimitExceeded {
                return Err(err);
            }
            spill.spill_radix_inputs(locals, per_part_stages)?;
            return Ok(Vec::new());
        }
    }
    let locals = split_locals_parallel(locals, params.num_drivers, radix_partitions)?;
    if let Some(spill) = params.spill {
        let mut slabs = SharedSlabs::default();
        let bytes = locals
            .iter()
            .flatten()
            .map(|t| t.approx_memory_bytes_dedup(&mut slabs))
            .fold(0usize, usize::saturating_add);
        if let Err(err) =
            split_charge.resize_state(bytes.saturating_sub(slabs.values().sum()), slabs)
        {
            if err.code != goose_ir::ErrorCode::MemoryLimitExceeded {
                return Err(err);
            }
            spill.spill_radix_inputs(locals.into_iter().flatten(), per_part_stages)?;
            return Ok(Vec::new());
        }
    }
    let tasks: Vec<_> = locals
        .into_iter()
        .zip(per_part_stages)
        .filter(|(ls, ss)| !ls.is_empty() || !ss.is_empty())
        .collect();
    run_partition_merge_tasks(tasks, params.num_drivers, |(mut locals, stages)| {
        let total_staged: usize = stages.iter().map(|s| s.part.num_rows).sum();
        let mut charge = MemoryReservation::new(params.pool.cloned(), "HashAggRadixPartition");
        let mut tbl = super::adaptive::take_largest(&mut locals, |table| table.num_groups)
            .unwrap_or_else(|| AggHashTable::with_config(cfg, Arc::clone(params.specs), 16));
        let mut locals = locals.into_iter();
        while let Some(mut other) = locals.next() {
            if let Err(error) = tbl.merge_from(&mut other, &mut charge) {
                let Some(spill) = params
                    .spill
                    .filter(|_| error.code == goose_ir::ErrorCode::MemoryLimitExceeded)
                else {
                    return Err(error);
                };
                // The donor has not been consumed. Spill both sides and every remaining piece.
                spill.spill_radix_inputs([tbl, other].into_iter().chain(locals), [stages])?;
                return Ok(Vec::new());
            }
        }
        let rehashes_before = tbl.rehash_count;
        prepare_part(&mut tbl, &stages);
        let mut gids = Vec::new();
        let mut pieces = stages.into_iter();
        let entry_bytes = super::exec::est_agg_entry_bytes(params.key_types, params.specs);
        let mut seen_pieces = 0usize;
        let mut consumed_rows = 0usize;
        let mut extrapolated = false;
        loop {
            if params.pool.is_some() {
                let mut slabs = SharedSlabs::default();
                let size = tbl
                    .approx_memory_bytes_dedup(&mut slabs)
                    .saturating_add(gids.capacity() * size_of::<u32>());
                let private = size.saturating_sub(slabs.values().sum());
                let next = pieces.as_slice().first().map_or(0, |p| p.part.num_rows);
                let private =
                    private.saturating_add(next.saturating_mul(entry_bytes + size_of::<u32>()));
                if let Err(error) = charge.resize_state(private, slabs) {
                    let Some(spill) = params
                        .spill
                        .filter(|_| error.code == goose_ir::ErrorCode::MemoryLimitExceeded)
                    else {
                        return Err(error);
                    };
                    // No group from this partition has reached the sink. The table
                    // contains exactly the consumed prefix, followed by untouched pieces.
                    spill.spill_radix_inputs([tbl], [pieces])?;
                    return Ok(Vec::new());
                }
            }
            let Some(piece) = pieces.next() else {
                break;
            };
            let groups_before = tbl.num_groups;
            let n = piece.part.num_rows;
            let piece_final_stage = piece.final_stage;
            if seen_pieces == 0 {
                if !piece_final_stage {
                    // Raw-row Radix carries a measured Phase-1 uniqueness ratio (>= 0.75).
                    let hint = ((n as f64) * p1_unique_ratio * 1.1).ceil().min(n as f64) as usize;
                    tbl.reserve_for_additional(hint);
                } else if tbl.num_groups == 0 {
                    // Pre-aggregated pieces (`piece_final_stage`) may still carry cross-flush
                    // duplicates within a driver and cross-driver duplicates across pieces, so
                    // reserve a bounded initial fraction of piece 0's staged row count `n`
                    // (capped at 16,384 groups) to avoid 7-8 doubling rehashes from cap=16
                    // before piece 1 measures true cross-driver marginal growth.
                    let hint = n.saturating_mul(3) / 4;
                    let hint = hint.min(16_384);
                    if hint > 0
                        && (params.pool.is_none()
                            || charge.try_grow(hint.saturating_mul(entry_bytes)).is_ok())
                    {
                        tbl.reserve_for_additional(hint);
                    }
                }
            }
            let arg_utf8_bufs = Arc::clone(&piece.arg_utf8_bufs);
            let done_part = probe_piece(&mut tbl, &mut gids, piece);
            update_accs_from_stage(
                &mut tbl.accs,
                &gids,
                done_part.arg_cols,
                &arg_utf8_bufs,
                piece_final_stage,
            )?;
            consumed_rows = consumed_rows.saturating_add(n);
            if !extrapolated && (!piece_final_stage || seen_pieces >= 1) {
                extrapolated = true;
                let extra = super::adaptive::estimate_remaining_groups(
                    tbl.num_groups - groups_before,
                    n,
                    total_staged.saturating_sub(consumed_rows),
                );
                // This is only a speculative capacity hint. Budget pressure can skip
                // the hint and admit real pieces one at a time.
                if extra > 0
                    && (params.pool.is_none()
                        || charge.try_grow(extra.saturating_mul(entry_bytes)).is_ok())
                {
                    tbl.reserve_for_additional(extra);
                }
            }
            seen_pieces += 1;
        }
        if let Some(stats) = params.stats {
            stats.record_partition(
                tbl.rehash_count.saturating_sub(rehashes_before),
                tbl.approx_memory_bytes(),
            );
        }
        tbl.emit_final_batches(
            params.output_schema,
            params.mode,
            params.batch_size,
            params.sink,
        )
    })
}

impl super::spill::AggSpillCoordinator {
    pub(super) fn spill_table<K: GroupKeyStore>(
        &self,
        table: AggHashTable<K>,
    ) -> exn::Result<(), ExecError> {
        let mut hashes = Vec::new();
        table.emit_batches_with(
            &self.partial_schema,
            &HashAggMode::Partial,
            self.batch_size,
            &mut |batch| self.write_radix_partial(batch, &mut hashes, None),
        )
    }

    fn spill_radix_inputs<K: GroupKeyStore>(
        &self,
        tables: impl IntoIterator<Item = AggHashTable<K>>,
        pieces: impl IntoIterator<Item = impl IntoIterator<Item = PartitionPiece>>,
    ) -> exn::Result<(), ExecError> {
        for table in tables {
            self.spill_table(table)?;
        }
        let mut hashes = Vec::new();
        let mut emit = |batch| self.write_radix_partial(batch, &mut hashes, None);
        for piece in pieces.into_iter().flatten() {
            let final_stage = piece.final_stage;
            piece.for_each_partial(
                &self.exec.agg_specs,
                &self.partial_schema,
                final_stage,
                self.batch_size,
                &mut emit,
            )?;
        }
        Ok(())
    }
}

/// Executes Phase 2 of lock-free two-phase radix aggregation.
pub(super) fn finalize_radix(
    driver_states: Vec<DriverAggState>,
    params: &RadixFinalizeParams<'_>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    enum KeyKind {
        I64(DataType),
        Utf8,
        Row(Vec<DataType>),
    }
    let kind = if params.key_types.len() == 1 {
        match &params.key_types[0] {
            dt if super::table::integral_group_key(dt) => KeyKind::I64(params.key_types[0].clone()),
            DataType::Utf8 => KeyKind::Utf8,
            _ => KeyKind::Row(params.key_types.to_vec()),
        }
    } else {
        KeyKind::Row(params.key_types.to_vec())
    };

    let radix_partitions = params.radix_partitions.max(2).next_power_of_two();
    let mut total_p1_groups = 0usize;
    let mut total_p1_rows = 0usize;
    let mut local_i64: Vec<I64AggTable> = Vec::new();
    let mut local_utf8: Vec<Utf8AggTable> = Vec::new();
    let mut local_row: Vec<GenericAggTable> = Vec::new();
    let mut per_part_stages: Vec<Vec<PartitionPiece>> =
        (0..radix_partitions).map(|_| Vec::new()).collect();

    for st in driver_states {
        match st {
            DriverAggState::Radix(mut stage) => {
                if stage.pre_agg.is_some() {
                    stage.flush_pre_agg(64)?;
                    stage.pre_agg = None;
                }
                total_p1_rows = total_p1_rows.saturating_add(stage.local_rows_seen);
                if let Some(saved) = stage.saved_local.take() {
                    match saved {
                        SavedLocal::I64(ts) => {
                            for t in ts {
                                if t.num_groups > 0 {
                                    total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                                    local_i64.push(t);
                                }
                            }
                        }
                        SavedLocal::Utf8(ts) => {
                            for t in ts {
                                if t.num_groups > 0 {
                                    total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                                    local_utf8.push(t);
                                }
                            }
                        }
                        SavedLocal::Row(ts) => {
                            for t in ts {
                                if t.num_groups > 0 {
                                    total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                                    local_row.push(t);
                                }
                            }
                        }
                    }
                }
                for (p, piece) in stage.into_pieces() {
                    per_part_stages[p].push(piece);
                }
            }
            DriverAggState::I64(AdaptiveState::Local {
                table, rows_seen, ..
            }) if table.num_groups > 0 => {
                total_p1_groups = total_p1_groups.saturating_add(table.num_groups);
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                local_i64.push(table);
            }
            DriverAggState::Utf8(AdaptiveState::Local {
                table, rows_seen, ..
            }) if table.num_groups > 0 => {
                total_p1_groups = total_p1_groups.saturating_add(table.num_groups);
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                local_utf8.push(table);
            }
            DriverAggState::Row(AdaptiveState::Local {
                table, rows_seen, ..
            }) if table.num_groups > 0 => {
                total_p1_groups = total_p1_groups.saturating_add(table.num_groups);
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                local_row.push(table);
            }
            DriverAggState::I64(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                ..
            }) => {
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                for t in partitions {
                    if t.num_groups > 0 {
                        total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                        local_i64.push(t);
                    }
                }
            }
            DriverAggState::Utf8(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                ..
            }) => {
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                for t in partitions {
                    if t.num_groups > 0 {
                        total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                        local_utf8.push(t);
                    }
                }
            }
            DriverAggState::Row(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                ..
            }) => {
                total_p1_rows = total_p1_rows.saturating_add(rows_seen);
                for t in partitions {
                    if t.num_groups > 0 {
                        total_p1_groups = total_p1_groups.saturating_add(t.num_groups);
                        local_row.push(t);
                    }
                }
            }
            _ => {}
        }
    }

    let p1_unique_ratio = if total_p1_rows > 0 {
        (total_p1_groups as f64 / total_p1_rows as f64).clamp(0.01, 1.0)
    } else {
        0.5
    };

    let headroom = || StringArena::headroom(params.pool.map(Arc::as_ref));
    match kind {
        KeyKind::I64(dt) => finalize_radix_kind(
            local_i64,
            &dt,
            per_part_stages,
            params,
            radix_partitions,
            p1_unique_ratio,
            |_, _| {},
            |tbl, gids, mut piece| {
                let key_vec = piece.part.key_cols.remove(0).into_vector(None);
                let Vector::Flat(flat) = &key_vec else {
                    unreachable!()
                };
                tbl.probe_integer_batch(flat, None, &[], gids);
                piece.part
            },
        ),
        KeyKind::Utf8 => finalize_radix_kind(
            local_utf8,
            &(),
            per_part_stages,
            params,
            radix_partitions,
            p1_unique_ratio,
            |tbl, stages| {
                pre_adopt_partition_utf8_slabs(&mut tbl.keys.arena, stages, 0, headroom())
            },
            |tbl, gids, mut piece| {
                let key_vec = piece
                    .part
                    .key_cols
                    .remove(0)
                    .into_vector(piece.key_utf8_bufs[0].as_ref());
                let hashes = std::mem::take(&mut piece.part.hashes);
                gids.clear();
                gids.reserve(hashes.len());
                let Vector::Flat(flat) = &key_vec else {
                    unreachable!()
                };
                tbl.probe_utf8_batch(flat, &hashes, None, true, headroom(), gids);
                piece.part
            },
        ),
        KeyKind::Row(types) => {
            let static_layout = packed::Layout::static_fixed(&types);
            finalize_radix_kind(
                local_row,
                &types,
                per_part_stages,
                params,
                radix_partitions,
                p1_unique_ratio,
                |tbl, stages| {
                    if tbl.num_groups == 0 && tbl.keys.packed.is_none() {
                        if let Some(layout) = static_layout.as_ref() {
                            tbl.keys.packed = Some(packed::Packed::empty_static(layout.clone()));
                        }
                    }
                    for (ci, col) in tbl.keys.key_cols.iter_mut().enumerate() {
                        if let StoredKeyCol::Bytes { arena, .. } = col {
                            pre_adopt_partition_utf8_slabs(arena, stages, ci, headroom());
                        }
                    }
                },
                |tbl, gids, mut piece| {
                    let key_vecs: Vec<Vector> = std::mem::take(&mut piece.part.key_cols)
                        .into_iter()
                        .enumerate()
                        .map(|(ki, c)| c.into_vector(piece.key_utf8_bufs[ki].as_ref()))
                        .collect();
                    let resolved: Vec<ResolvedKeyVec<'_>> =
                        key_vecs.iter().map(ResolvedKeyVec::from_vector).collect();
                    let readers: Vec<KeyColReader<'_>> =
                        resolved.iter().map(ResolvedKeyVec::as_reader).collect();
                    let num_rows = piece.part.num_rows;
                    gids.clear();
                    gids.reserve(num_rows);
                    tbl.keys.prepare_batch_readers(&readers, headroom());
                    let reuse = tbl.keys.batch_scratch.take();
                    let packed = if let Some(layout) = static_layout.as_ref() {
                        Some(packed::Packed::batch_static(
                            layout.clone(),
                            &readers,
                            num_rows,
                            reuse,
                        ))
                    } else {
                        packed::Packed::batch(std::slice::from_ref(tbl), &readers, num_rows, reuse)
                    };
                    let hashes = fill_row_hashes(
                        &mut piece.part,
                        packed.as_ref(),
                        static_layout.is_some(),
                        &key_vecs,
                    );
                    tbl.probe_batch(packed.as_ref(), &readers, &hashes, &[], gids);
                    tbl.keys.batch_scratch = packed;
                    piece.part
                },
            )
        }
    }
}

fn split_locals_parallel<K: GroupKeyStore>(
    locals: Vec<AggHashTable<K>>,
    num_drivers: usize,
    radix_partitions: usize,
) -> exn::Result<Vec<Vec<AggHashTable<K>>>, ExecError> {
    let mut per_part: Vec<Vec<AggHashTable<K>>> =
        (0..radix_partitions).map(|_| Vec::new()).collect();
    if locals.is_empty() {
        return Ok(per_part);
    }
    let split_all = run_partition_merge_tasks(locals, num_drivers, |tbl| {
        Ok(vec![tbl.split_into_partitions_nonempty(radix_partitions)])
    })?;
    for parts in split_all {
        for (p, t) in parts {
            if t.num_groups > 0 {
                per_part[p].push(t);
            }
        }
    }
    Ok(per_part)
}

fn update_accs_from_stage(
    accs: &mut ColumnarAccs,
    gids: &[u32],
    arg_cols: Vec<Option<StageCol>>,
    arg_utf8_bufs: &[Option<Arc<Vec<StringBuffer>>>],
    final_stage: bool,
) -> exn::Result<(), ExecError> {
    if final_stage {
        let partials: Vec<Arc<Vector>> = arg_cols
            .into_iter()
            .enumerate()
            .map(|(ai, c)| {
                Arc::new(
                    c.expect("partial state StageCol")
                        .into_vector(arg_utf8_bufs[ai].as_ref()),
                )
            })
            .collect();
        accs.merge_partials(gids, &[], &partials)?;
    } else {
        for ((col, spec), (ai, stage_arg)) in accs
            .cols
            .iter_mut()
            .zip(accs.specs.iter())
            .zip(arg_cols.into_iter().enumerate())
        {
            match stage_arg {
                None => col.update_grouped(spec, gids, &[], None),
                Some(sc) => {
                    let v = sc.into_vector(arg_utf8_bufs[ai].as_ref());
                    col.update_grouped(spec, gids, &[], Some(&v));
                }
            }
        }
    }
    Ok(())
}

/// Computes the staging argument column data types for `DriverRadixStage`.
pub(super) fn compute_arg_types(
    specs: &[AggSpec],
    final_stage: bool,
    input_schema: &Schema,
    num_keys: usize,
) -> Vec<Option<DataType>> {
    if final_stage {
        input_schema.fields[num_keys..]
            .iter()
            .map(|f| Some(f.data_type.clone()))
            .collect()
    } else {
        specs
            .iter()
            .map(|spec| spec.arg_expr.as_ref().map(|_| spec.input_type.clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scatter_scratch_and_consumed_pieces_release_their_driver_charge() {
        let pool = MemoryPool::unbounded();
        let mut charge = MemoryReservation::new(Some(pool.clone()), "RadixDriver");
        let saved = SavedLocal::I64(vec![I64AggTable::with_config(
            &DataType::Int64,
            Arc::default(),
            16,
        )]);
        let mut stage = DriverRadixStage::new(saved, 0, &[DataType::Int64], &[], false, 2);
        let data = (0..256)
            .map(goose_ir::ScalarValue::Int64)
            .collect::<Vec<_>>();
        let keys = Arc::new(Vector::from_scalars(&DataType::Int64, &data).unwrap());
        stage.hash_buf.resize(keys.len(), 0);
        goose_vector::hash_vector(&keys, &mut stage.hash_buf, false);
        stage.scatter_batch(&[keys], &[], &[], data.len()).unwrap();
        charge.try_grow(stage.approx_memory_bytes()).unwrap();
        let phase_one = pool.reserved_bytes();
        stage.finish_ingest(&mut charge).unwrap();
        let phase_two = pool.reserved_bytes();
        assert!(phase_two < phase_one);
        let pieces = stage.into_pieces().collect::<Vec<_>>();
        assert_eq!(pieces.len(), 2);
        assert_eq!(pool.reserved_bytes(), phase_two);
        for (_, piece) in pieces {
            let live = pool.reserved_bytes();
            let bytes = piece.part.allocated_bytes();
            assert!(bytes > 0);
            drop(piece);
            assert_eq!(pool.reserved_bytes(), live - bytes);
        }
        assert_eq!(pool.reserved_bytes(), charge.bytes());
        drop(charge);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}
