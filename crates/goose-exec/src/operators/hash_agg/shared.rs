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
use super::table::KeyColReader;
use super::table::ResolvedKeyVec;
use super::table::StoredKeyCol;
use super::table::StringArena;
use super::table::Utf8AggTable;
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
    fn new(dt: &DataType) -> Self {
        if matches!(dt, DataType::Utf8 | DataType::Binary) {
            Self::Views {
                binary: *dt == DataType::Binary,
                views: MutableBuffer::new(),
                nulls: Vec::new(),
                has_null: false,
            }
        } else {
            Self::Values(ColumnBuilder::with_capacity(dt, 0))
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
        Self {
            charge: None,
            num_rows: 0,
            hashes: Vec::new(),
            key_cols: key_types.iter().map(StageCol::new).collect(),
            arg_cols: arg_types
                .iter()
                .map(|opt| opt.as_ref().map(StageCol::new))
                .collect(),
        }
    }
}

struct PartitionPiece {
    part: StagePart,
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

pub(crate) struct DriverRadixStage {
    saved_local: Option<SavedLocal>,
    saved_local_bytes: usize,
    local_rows_seen: usize,
    num_partitions: usize,
    store_hashes: bool,
    single_null_route: bool,
    final_stage: bool,
    staged_rows: usize,
    next_sample: usize,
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
        let store_hashes = !matches!(saved_local, SavedLocal::I64(_));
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
            local_rows_seen,
            num_partitions,
            store_hashes,
            single_null_route,
            final_stage,
            staged_rows: 0,
            next_sample: 4096,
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

    fn into_pieces(self) -> impl Iterator<Item = (usize, PartitionPiece)> {
        let freeze = |cols: Vec<Option<DriverUtf8Slabs>>| {
            Arc::new(
                cols.into_iter()
                    .map(|s| s.map(DriverUtf8Slabs::finish))
                    .collect::<Vec<_>>(),
            )
        };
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
        if let Some(saved) = self.saved_local.take() {
            on_saved!(saved, ts => {
                for t in ts {
                    if t.num_groups > 0 {
                        t.emit_batches_with(schema, &HashAggMode::Partial, batch_size, &mut emit)?;
                    }
                }
            });
        }
        let final_stage = self.final_stage;
        for (_, piece) in self.into_pieces() {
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
        let mut bytes = self
            .approx_memory_bytes()
            .saturating_sub(self.saved_local_bytes)
            .saturating_add(saved);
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
    }

    /// Input no longer needs scatter scratch. Carry each staged buffer's private
    /// reservation into its partition so consumption releases that piece immediately.
    pub(super) fn finish_ingest(
        &mut self,
        driver: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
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

#[derive(Default)]
pub(super) struct RadixFinalizeStats {
    parts: AtomicU64,
    rehashes: AtomicU64,
    alloc_bytes: AtomicU64,
}

impl RadixFinalizeStats {
    fn record_partition(&self, rehashes: u64, alloc_bytes: usize) {
        self.parts.fetch_add(1, Ordering::Relaxed);
        self.rehashes.fetch_add(rehashes, Ordering::Relaxed);
        self.alloc_bytes
            .fetch_add(alloc_bytes as u64, Ordering::Relaxed);
    }

    pub(super) fn note(&self) -> Option<String> {
        let parts = self.parts.load(Ordering::Relaxed);
        if parts == 0 {
            return None;
        }
        let rehashes = self.rehashes.load(Ordering::Relaxed);
        let alloc_bytes = self.alloc_bytes.load(Ordering::Relaxed);
        Some(format!(
            "radix_finalize: parts={parts}, rehashes={rehashes}, alloc_bytes={alloc_bytes}"
        ))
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
    final_stage: bool,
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
            spill.spill_radix_inputs(locals, per_part_stages, final_stage)?;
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
            spill.spill_radix_inputs(locals.into_iter().flatten(), per_part_stages, final_stage)?;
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
                spill.spill_radix_inputs(
                    [tbl, other].into_iter().chain(locals),
                    [stages],
                    final_stage,
                )?;
                return Ok(Vec::new());
            }
        }
        let rehashes_before = tbl.rehash_count;
        prepare_part(&mut tbl, &stages);
        let mut gids = Vec::new();
        let mut pieces = stages.into_iter();
        let entry_bytes = super::exec::est_agg_entry_bytes(params.key_types, params.specs);
        let mut first = true;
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
                    spill.spill_radix_inputs([tbl], [pieces], final_stage)?;
                    return Ok(Vec::new());
                }
            }
            let Some(piece) = pieces.next() else {
                break;
            };
            let groups_before = tbl.num_groups;
            let n = piece.part.num_rows;
            if first {
                // Admit the piece before growing the hash slots, keys and accumulators.
                let hint = ((n as f64) * p1_unique_ratio * 1.1).ceil().min(n as f64) as usize;
                tbl.reserve_for_additional(hint);
            }
            let arg_utf8_bufs = Arc::clone(&piece.arg_utf8_bufs);
            let done_part = probe_piece(&mut tbl, &mut gids, piece);
            update_accs_from_stage(
                &mut tbl.accs,
                &gids,
                done_part.arg_cols,
                &arg_utf8_bufs,
                final_stage,
            )?;
            if first {
                first = false;
                let extra = super::adaptive::estimate_remaining_groups(
                    tbl.num_groups - groups_before,
                    n,
                    total_staged - n,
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
        final_stage: bool,
    ) -> exn::Result<(), ExecError> {
        for table in tables {
            self.spill_table(table)?;
        }
        let mut hashes = Vec::new();
        let mut emit = |batch| self.write_radix_partial(batch, &mut hashes, None);
        for piece in pieces.into_iter().flatten() {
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
    let mut final_stage = false;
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
                final_stage |= stage.final_stage;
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
            final_stage,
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
            final_stage,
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
                final_stage,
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
                    let hashes = std::mem::take(&mut piece.part.hashes);
                    gids.clear();
                    gids.reserve(hashes.len());
                    tbl.keys.prepare_batch_readers(&readers, headroom());
                    let reuse = tbl.keys.batch_scratch.take();
                    let packed = if let Some(layout) = static_layout.as_ref() {
                        Some(packed::Packed::batch_static(
                            layout.clone(),
                            &readers,
                            hashes.len(),
                            reuse,
                        ))
                    } else {
                        packed::Packed::batch(
                            std::slice::from_ref(tbl),
                            &readers,
                            hashes.len(),
                            reuse,
                        )
                    };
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
