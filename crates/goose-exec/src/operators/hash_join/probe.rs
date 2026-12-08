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

use std::sync::atomic::Ordering;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use super::assemble::assemble_join_batch;
use super::assemble::AssembleSpec;
use super::hash_u64;
use super::lookup::Lookup;
use super::lookup::Probe;
use super::DirectIntKey;
use super::HashJoinTable;
use super::JoinProbeScratch;
use super::ProbeSpec;
use super::EMPTY_BUCKET;
use super::NULL_ROW_SENTINEL;
use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::expr_eval::eval_filter;

/// Select physical inputs used by the residual, keeping their original binding order.
fn residual_inputs(
    filter: &Expr,
    left: &Schema,
    right: &Schema,
) -> (Schema, (Vec<usize>, Vec<usize>)) {
    let combined = left.merge(right);
    let mut needed = vec![false; combined.len()];
    let unresolved = filter.any_expr(&mut |e| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = e
        {
            let Some(slot) = combined.resolve_column(*id, qualifier.as_deref(), name) else {
                return true;
            };
            needed[slot] = true;
        }
        false
    });
    // Preserve evaluation order and original diagnostics for unresolved expressions.
    let slots = (0..combined.len()).filter(|&i| unresolved || needed[i]);
    let fields = slots.clone().map(|i| combined.field(i).clone()).collect();
    let (probe, build) = slots.partition::<Vec<_>, _>(|&i| i < left.len());
    let build = build.into_iter().map(|i| i - left.len()).collect();
    (Schema::new(fields), (probe, build))
}

/// The lookup is specialized once per batch. A visitor can stop on a first
/// witness or downstream error before walking more duplicates.
trait MatchRows {
    fn visit(&self, row: usize, next: impl FnMut(u32) -> bool);
}

/// Engage 2-stage software prefetching once the hash directory exceeds L2 cache
/// (131,072 u32 buckets = 512 KiB; combined with build keys + links >= 1.5 MiB).
#[cfg(target_arch = "x86_64")]
const PACKED_PREFETCH_MIN_BUCKETS: usize = 131_072;

/// Number of probe rows overlapped per prefetch block. 64 slots hide full DRAM
/// latency across bucket and build-key/link loads while keeping stack buffers in L1 (~1.75 KiB).
#[cfg(target_arch = "x86_64")]
const PACKED_PREFETCH_BLOCK: usize = 64;

#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn prefetch_ref<T>(elem: &T) {
    // SAFETY: `elem` is a valid shared reference to an in-bounds slice element.
    // `_mm_prefetch` is an architectural cache-line hint with no memory side effects
    // and cannot fault or alias mutably.
    unsafe {
        std::arch::x86_64::_mm_prefetch(
            std::ptr::from_ref(elem).cast::<i8>(),
            std::arch::x86_64::_MM_HINT_T0,
        );
    }
}

struct PackedRows<'a> {
    build: &'a [u64],
    buckets: &'a [u32],
    links: &'a [u32],
    probe: &'a [u64],
    valid: Option<&'a Bitmap>,
}

impl MatchRows for PackedRows<'_> {
    #[inline]
    fn visit(&self, row: usize, mut next: impl FnMut(u32) -> bool) {
        if self.valid.is_some_and(|valid| !valid.is_set(row)) {
            return;
        }
        let key = self.probe[row];
        let mut hit = self.buckets[hash_u64(key) as usize & (self.buckets.len() - 1)];
        while hit != EMPTY_BUCKET {
            let i = hit as usize;
            if self.build[i] == key && !next(hit) {
                break;
            }
            hit = self.links[i];
        }
    }
}

struct LookupRows<'a, 'b> {
    probe: &'a Probe<'b>,
    dictionary: Option<&'a goose_vector::DictionaryVector>,
}

impl MatchRows for LookupRows<'_, '_> {
    #[inline]
    fn visit(&self, row: usize, next: impl FnMut(u32) -> bool) {
        let slot = match self.dictionary {
            Some(d) if d.nulls.as_ref().is_some_and(|valid| !valid.is_set(row)) => return,
            Some(d) => d.indices[row] as usize,
            None => row,
        };
        self.probe.visit(slot, next);
    }
}

struct ProbeEmitter<'a, F> {
    table: &'a HashJoinTable,
    probe: &'a RowVector,
    assemble: AssembleSpec<'a>,
    chunk_limit: usize,
    emit_batch: F,
    downstream_ns: u64,
    flushed_any: bool,
}

impl<'a, F: FnMut(RowVector) -> exn::Result<(), ExecError>> ProbeEmitter<'a, F> {
    fn new(
        table: &'a HashJoinTable,
        probe: &'a RowVector,
        spec: &'a ProbeSpec<'_>,
        emit_batch: F,
    ) -> Self {
        Self {
            table,
            probe,
            assemble: AssembleSpec {
                probe_is_identity: false,
                output_schema: spec.output_schema,
                left_only: matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti),
                can_have_null_build: matches!(table.join_type, JoinType::Left | JoinType::Full),
                output_projection: spec.output_projection,
                right_col_map: table.right_col_map.as_deref(),
            },
            chunk_limit: spec.batch_size.max(1),
            emit_batch,
            downstream_ns: 0,
            flushed_any: false,
        }
    }

    fn flush(
        &mut self,
        p_idxs: &mut Vec<u32>,
        b_idxs: &mut Vec<u32>,
        probe_is_identity: bool,
    ) -> exn::Result<(), ExecError> {
        if p_idxs.is_empty() {
            return Ok(());
        }
        // A semi/anti join emits each probe row at most once, in input order.
        // Bound bitmap size to a normal output batch for heavily fragmented input.
        let masked = self.assemble.left_only
            && !probe_is_identity
            && self.probe.num_rows <= self.chunk_limit;
        self.assemble.probe_is_identity = probe_is_identity || masked;
        let mut batch = assemble_join_batch(
            self.probe,
            &self.table.build_batch,
            p_idxs,
            b_idxs,
            &self.assemble,
        )?;
        if masked {
            let mut keep = MutableBitmap::new_all_unset(self.probe.num_rows);
            for &row in p_idxs.iter() {
                keep.set(row as usize);
            }
            batch = batch.with_selection(SelectivityVector::from_bitmap(keep.freeze()));
        }
        self.table.metrics.add_rows_out(batch.active_rows() as u64);
        self.table.metrics.add_batches_out(1);
        p_idxs.clear();
        b_idxs.clear();
        let d0 = Instant::now();
        let res = (self.emit_batch)(batch);
        self.downstream_ns = self
            .downstream_ns
            .saturating_add(d0.elapsed().as_nanos() as u64);
        res
    }

    #[inline]
    fn push_pair(
        &mut self,
        row: usize,
        hit: u32,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<(), ExecError> {
        probe.push(row as u32);
        build.push(hit);
        if probe.len() >= self.chunk_limit {
            self.flushed_any = true;
            self.flush(probe, build, false)?;
        }
        Ok(())
    }

    fn probe_matches(
        &mut self,
        keys: &impl MatchRows,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        macro_rules! emit_as {
            ($kind:ident) => {
                self.emit_rows::<
                    { matches!(JoinType::$kind, JoinType::Right | JoinType::Full) },
                    { matches!(JoinType::$kind, JoinType::Left | JoinType::Full | JoinType::LeftAnti) },
                    { matches!(JoinType::$kind, JoinType::LeftSemi) },
                    { matches!(JoinType::$kind, JoinType::LeftAnti) },
                >(keys, probe, build)
            };
        }
        match self.table.join_type {
            JoinType::Inner => emit_as!(Inner),
            JoinType::Left => emit_as!(Left),
            JoinType::Right => emit_as!(Right),
            JoinType::Full => emit_as!(Full),
            JoinType::LeftSemi => emit_as!(LeftSemi),
            JoinType::LeftAnti => emit_as!(LeftAnti),
            _ => unreachable!("cross and subquery joins have dedicated probes"),
        }
    }

    fn emit_rows<const MARK: bool, const UNMATCHED: bool, const SEMI: bool, const ANTI: bool>(
        &mut self,
        keys: &impl MatchRows,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        let batch = self.probe;
        let mut identity = batch.selection.is_none();
        let mut emit_row = |row| -> exn::Result<(), ExecError> {
            let start = probe.len();
            let mut matched = false;
            let mut result = Ok(());
            keys.visit(row, |hit| {
                matched = true;
                if ANTI {
                    return false;
                }
                if MARK {
                    let flag = &self.table.matched_build[hit as usize];
                    if !flag.load(Ordering::Relaxed) {
                        flag.store(true, Ordering::Relaxed);
                    }
                }
                result = self.push_pair(row, hit, probe, build);
                !SEMI && result.is_ok()
            });
            result?;
            if UNMATCHED && !matched {
                self.push_pair(row, NULL_ROW_SENTINEL, probe, build)?;
            }
            identity &= !self.flushed_any && probe.len() == start + 1;
            Ok(())
        };
        if let Some(sel) = &batch.selection {
            sel.iter_selected().try_for_each(emit_row)?;
        } else {
            (0..batch.num_rows).try_for_each(&mut emit_row)?;
        }
        Ok(identity)
    }

    #[cfg(target_arch = "x86_64")]
    fn probe_packed_u64(
        &mut self,
        packed: &PackedRows<'_>,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        let _phase = goose_ir::timeline::phase("packed u64 prefetch");
        macro_rules! emit_as {
            ($kind:ident) => {
                self.emit_packed_u64::<
                    { matches!(JoinType::$kind, JoinType::Right | JoinType::Full) },
                    { matches!(JoinType::$kind, JoinType::Left | JoinType::Full | JoinType::LeftAnti) },
                    { matches!(JoinType::$kind, JoinType::LeftSemi) },
                    { matches!(JoinType::$kind, JoinType::LeftAnti) },
                    PACKED_PREFETCH_BLOCK,
                >(packed, probe, build)
            };
        }
        match self.table.join_type {
            JoinType::Inner => emit_as!(Inner),
            JoinType::Left => emit_as!(Left),
            JoinType::Right => emit_as!(Right),
            JoinType::Full => emit_as!(Full),
            JoinType::LeftSemi => emit_as!(LeftSemi),
            JoinType::LeftAnti => emit_as!(LeftAnti),
            _ => unreachable!("cross and subquery joins have dedicated probes"),
        }
    }

    #[cfg(target_arch = "x86_64")]
    fn emit_packed_u64<
        const MARK: bool,
        const UNMATCHED: bool,
        const SEMI: bool,
        const ANTI: bool,
        const BLOCK: usize,
    >(
        &mut self,
        packed: &PackedRows<'_>,
        out_probe: &mut Vec<u32>,
        out_build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        let batch = self.probe;
        let mut identity = batch.selection.is_none();
        let mut rows_buf = [0usize; BLOCK];
        if let Some(sel) = &batch.selection {
            let mut count = 0usize;
            for row in sel.iter_selected() {
                rows_buf[count] = row;
                count += 1;
                if count == BLOCK {
                    self.process_packed_block::<MARK, UNMATCHED, SEMI, ANTI, BLOCK>(
                        &rows_buf[..count],
                        packed,
                        out_probe,
                        out_build,
                        &mut identity,
                    )?;
                    count = 0;
                }
            }
            if count > 0 {
                self.process_packed_block::<MARK, UNMATCHED, SEMI, ANTI, BLOCK>(
                    &rows_buf[..count],
                    packed,
                    out_probe,
                    out_build,
                    &mut identity,
                )?;
            }
        } else {
            let mut base = 0usize;
            while base < batch.num_rows {
                let count = (batch.num_rows - base).min(BLOCK);
                for (k, slot) in rows_buf[..count].iter_mut().enumerate() {
                    *slot = base + k;
                }
                self.process_packed_block::<MARK, UNMATCHED, SEMI, ANTI, BLOCK>(
                    &rows_buf[..count],
                    packed,
                    out_probe,
                    out_build,
                    &mut identity,
                )?;
                base += count;
            }
        }
        Ok(identity)
    }

    #[cfg(target_arch = "x86_64")]
    #[inline(always)]
    fn process_packed_block<
        const MARK: bool,
        const UNMATCHED: bool,
        const SEMI: bool,
        const ANTI: bool,
        const BLOCK: usize,
    >(
        &mut self,
        rows: &[usize],
        packed: &PackedRows<'_>,
        out_probe: &mut Vec<u32>,
        out_build: &mut Vec<u32>,
        identity: &mut bool,
    ) -> exn::Result<(), ExecError> {
        let count = rows.len();
        let mask = packed.buckets.len() - 1;
        let mut keys_buf = [0u64; BLOCK];
        let mut slots_buf = [usize::MAX; BLOCK];
        let mut hits_buf = [EMPTY_BUCKET; BLOCK];

        // Stage 1: hash probe keys and prefetch bucket directory entries in parallel.
        if let Some(valid) = packed.valid {
            for k in 0..count {
                let row = rows[k];
                if valid.is_set(row) {
                    let key = packed.probe[row];
                    let slot = hash_u64(key) as usize & mask;
                    keys_buf[k] = key;
                    slots_buf[k] = slot;
                    prefetch_ref(&packed.buckets[slot]);
                }
            }
        } else {
            for k in 0..count {
                let key = packed.probe[rows[k]];
                let slot = hash_u64(key) as usize & mask;
                keys_buf[k] = key;
                slots_buf[k] = slot;
                prefetch_ref(&packed.buckets[slot]);
            }
        }

        // Stage 2: load bucket heads and prefetch build keys + chain links in parallel.
        for k in 0..count {
            let slot = slots_buf[k];
            if slot != usize::MAX {
                let hit = packed.buckets[slot];
                hits_buf[k] = hit;
                if hit != EMPTY_BUCKET {
                    let i = hit as usize;
                    prefetch_ref(&packed.build[i]);
                    prefetch_ref(&packed.links[i]);
                }
            }
        }

        // Stage 3: walk chains and emit pairs in exact input row order.
        for k in 0..count {
            let row = rows[k];
            let start = out_probe.len();
            let mut matched = false;
            let mut hit = hits_buf[k];
            if hit != EMPTY_BUCKET {
                let key = keys_buf[k];
                loop {
                    let i = hit as usize;
                    if packed.build[i] == key {
                        matched = true;
                        if ANTI {
                            break;
                        }
                        if MARK {
                            let flag = &self.table.matched_build[i];
                            if !flag.load(Ordering::Relaxed) {
                                flag.store(true, Ordering::Relaxed);
                            }
                        }
                        self.push_pair(row, hit, out_probe, out_build)?;
                        if SEMI {
                            break;
                        }
                    }
                    hit = packed.links[i];
                    if hit == EMPTY_BUCKET {
                        break;
                    }
                }
            }
            if UNMATCHED && !matched {
                self.push_pair(row, NULL_ROW_SENTINEL, out_probe, out_build)?;
            }
            *identity &= !self.flushed_any && out_probe.len() == start + 1;
        }
        Ok(())
    }

    #[inline]
    fn finish_wall(&self, t0: Instant) {
        let total_ns = t0.elapsed().as_nanos() as u64;
        self.table
            .metrics
            .add_wall_ns(total_ns.saturating_sub(self.downstream_ns));
    }
}

/// A direct table emits at most one pair per active probe row. Resolve the
/// physical width, validity and selection outside the inner lookup loop.
#[inline(always)]
fn probe_bitset_slice<const ANTI: bool, T: Copy + Into<i64>>(
    values: &[T],
    sel: Option<&SelectivityVector>,
    valid: Option<&Bitmap>,
    (min, span): (i64, u64),
    words: &[u64],
    probe: &mut Vec<u32>,
    build: &mut Vec<u32>,
) {
    let contains = |value: T| {
        let offset = (value.into() as u64).wrapping_sub(min as u64);
        offset <= span && (words[(offset >> 6) as usize] & (1u64 << (offset & 63))) != 0
    };
    let mut emit = |row: usize, hit: bool| {
        if hit != ANTI {
            probe.push(row as u32);
            build.push(NULL_ROW_SENTINEL);
        }
    };
    match (sel, valid) {
        (Some(rows), Some(valid)) => {
            for row in rows.iter_selected() {
                emit(row, valid.is_set(row) && contains(values[row]));
            }
        }
        (Some(rows), None) => {
            for row in rows.iter_selected() {
                emit(row, contains(values[row]));
            }
        }
        (None, Some(valid)) => {
            for (row, &value) in values.iter().enumerate() {
                emit(row, valid.is_set(row) && contains(value));
            }
        }
        (None, None) => {
            for (row, &value) in values.iter().enumerate() {
                emit(row, contains(value));
            }
        }
    }
}

fn probe_direct_slice<const LEFT: bool, const ANTI: bool, T: Copy + Into<i64>>(
    values: &[T],
    sel: Option<&SelectivityVector>,
    valid: Option<&Bitmap>,
    lo: u64,
    buckets: &[u32],
    probe: &mut Vec<u32>,
    build: &mut Vec<u32>,
) {
    let lookup = |value: T| {
        let offset = (value.into() as u64).wrapping_sub(lo);
        if offset < buckets.len() as u64 {
            buckets[offset as usize]
        } else {
            EMPTY_BUCKET
        }
    };
    let mut emit = |row: usize, hit: u32| {
        if hit != EMPTY_BUCKET {
            if !ANTI {
                probe.push(row as u32);
                build.push(hit);
            }
        } else if LEFT || ANTI {
            probe.push(row as u32);
            build.push(NULL_ROW_SENTINEL);
        }
    };
    match (sel, valid) {
        (Some(rows), Some(valid)) => {
            for row in rows.iter_selected() {
                emit(
                    row,
                    if valid.is_set(row) {
                        lookup(values[row])
                    } else {
                        EMPTY_BUCKET
                    },
                );
            }
        }
        (Some(rows), None) => {
            for row in rows.iter_selected() {
                emit(row, lookup(values[row]));
            }
        }
        (None, Some(valid)) => {
            for (row, &value) in values.iter().enumerate() {
                emit(
                    row,
                    if valid.is_set(row) {
                        lookup(value)
                    } else {
                        EMPTY_BUCKET
                    },
                );
            }
        }
        (None, None) => {
            for (row, &value) in values.iter().enumerate() {
                emit(row, lookup(value));
            }
        }
    }
}

impl HashJoinTable {
    #[cfg(test)]
    pub fn probe(
        &self,
        probe_batch: &RowVector,
        probe_key_exprs: &[Expr],
        residual_filter: Option<&Expr>,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let chunks = self.probe_chunks(
            probe_batch,
            probe_key_exprs,
            residual_filter,
            output_schema,
            output_projection,
            4_096,
        )?;
        match chunks.len() {
            0 => Ok(None),
            1 => Ok(chunks.into_iter().next()),
            _ => RowVector::concat(Arc::clone(output_schema), &chunks)
                .map(Some)
                .map_err(ExecError::from_vector),
        }
    }

    #[cfg(test)]
    pub fn probe_chunks(
        &self,
        probe_batch: &RowVector,
        probe_key_exprs: &[Expr],
        residual_filter: Option<&Expr>,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let mut scratch = JoinProbeScratch::default();
        let mut out = Vec::new();
        let spec = ProbeSpec {
            probe_keys: probe_key_exprs,
            residual_filter,
            output_schema,
            output_projection,
            batch_size,
        };
        self.probe_with_scratch(probe_batch, &spec, &mut scratch, |batch| {
            out.push(batch);
            Ok(())
        })?;
        Ok(out)
    }

    pub(crate) fn probe_with_scratch(
        &self,
        probe_batch: &RowVector,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let t0 = Instant::now();
        let active_in = probe_batch.active_rows();
        self.metrics.add_rows_in(active_in as u64);
        self.metrics.add_batches_in(1);

        if probe_batch.num_rows == 0 || active_in == 0 {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }

        if self.join_type == JoinType::Cross {
            let compact_probe = probe_batch.compact();
            return self.probe_cross(&compact_probe, spec, t0, emit_batch);
        }

        let Some(index) = &self.index else {
            return self.probe_empty_build(probe_batch, spec, scratch, t0, emit_batch);
        };

        if let Some(flt) = spec.residual_filter {
            return self.probe_with_residual(
                probe_batch,
                index,
                flt,
                spec,
                scratch,
                t0,
                emit_batch,
            );
        }

        self.probe_equijoin(probe_batch, index, active_in, spec, scratch, t0, emit_batch)
    }

    fn probe_empty_build(
        &self,
        probe_batch: &RowVector,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        t0: Instant,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        match self.join_type {
            JoinType::LeftMark | JoinType::LeftMarkIn | JoinType::Single => {
                unreachable!("subquery join uses its own probe")
            }
            JoinType::Inner | JoinType::Right | JoinType::LeftSemi => {
                self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
                Ok(())
            }
            JoinType::Full | JoinType::Left | JoinType::LeftAnti => {
                let compact = probe_batch.compact();
                let probe_rows = compact.num_rows;
                let mut emitter = ProbeEmitter::new(self, &compact, spec, emit_batch);
                let mut off = 0usize;
                while off < probe_rows {
                    let end = (off + emitter.chunk_limit).min(probe_rows);
                    scratch.out_probe_indices.clear();
                    scratch.out_probe_indices.extend(off as u32..end as u32);
                    scratch.out_build_indices.clear();
                    scratch
                        .out_build_indices
                        .resize(end - off, NULL_ROW_SENTINEL);
                    emitter.flush(
                        &mut scratch.out_probe_indices,
                        &mut scratch.out_build_indices,
                        off == 0 && end == probe_rows,
                    )?;
                    off = end;
                }
                emitter.finish_wall(t0);
                Ok(())
            }
            JoinType::Cross => unreachable!(),
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keeps equijoin fast paths monomorphized without re-evaluating batch metadata"
    )]
    fn probe_equijoin(
        &self,
        probe_batch: &RowVector,
        index: &Lookup,
        active_in: usize,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        t0: Instant,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let mut probe_keys = Vec::with_capacity(spec.probe_keys.len());
        for ke in spec.probe_keys {
            probe_keys.push(eval_expr(ke, probe_batch)?);
        }

        let probe_rows = probe_batch.num_rows;
        let sel = probe_batch.selection.as_ref();
        let chunk_limit = spec.batch_size.max(1);
        let reserve_cap = active_in.min(chunk_limit);
        if scratch.out_probe_indices.capacity() < reserve_cap {
            scratch.out_probe_indices.reserve(reserve_cap);
        }
        if scratch.out_build_indices.capacity() < reserve_cap {
            scratch.out_build_indices.reserve(reserve_cap);
        }
        scratch.out_probe_indices.clear();
        scratch.out_build_indices.clear();

        let mut emitter = ProbeEmitter::new(self, probe_batch, spec, emit_batch);

        // Hash and pack each dictionary value once. The row's validity is distinct from
        // dictionary-value validity; null-safe probes with null indices use the general path.
        let dictionary = match probe_keys.as_slice() {
            [key] => match key.as_ref() {
                Vector::Dictionary(d)
                    if d.values.len() < active_in
                        && (!index.is_null_safe_key(0) || d.nulls.is_none()) =>
                {
                    Some(d)
                }
                _ => None,
            },
            _ => None,
        };

        // Tight vectorized batch fast path for unique direct-mapped integer build tables
        // and existence-only integer bitsets (LeftSemi / LeftAnti).
        if dictionary.is_none()
            && probe_keys.len() == 1
            && active_in <= chunk_limit
            && matches!(
                self.join_type,
                JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
            )
        {
            if let Some((min, span, words, build_dt)) = index.int_bitset_info() {
                let flat_key = probe_keys[0].to_flat();
                if let Some(dkey) = DirectIntKey::from_flat(&flat_key, &build_dt) {
                    return self.probe_int_bitset(
                        probe_batch,
                        dkey,
                        sel,
                        min,
                        span,
                        words,
                        scratch,
                        &mut emitter,
                        t0,
                    );
                }
            }
            if let Some((lo, buckets, build_dt)) = index.unique_direct_info() {
                let flat_key = probe_keys[0].to_flat();
                if let Some(dkey) = DirectIntKey::from_flat(&flat_key, &build_dt) {
                    return self.probe_direct_unique(
                        probe_batch,
                        dkey,
                        sel,
                        lo,
                        buckets,
                        scratch,
                        &mut emitter,
                        t0,
                    );
                }
            }
        }

        let flat: Vec<_> = if let Some(d) = dictionary {
            vec![d.values.to_flat()]
        } else {
            probe_keys.iter().map(|v| v.to_flat()).collect()
        };
        let probe = index.probe(
            &flat,
            dictionary.map_or(probe_rows, |d| d.values.len()),
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );
        let out_probe_indices = &mut scratch.out_probe_indices;
        let out_build_indices = &mut scratch.out_build_indices;

        let matches = match (index.hashed_u64_info(), probe.hashed_u64_slices()) {
            (Some((build, buckets, links)), Some((values, valid))) if dictionary.is_none() => {
                let packed = PackedRows {
                    build,
                    buckets,
                    links,
                    probe: values,
                    valid,
                };
                #[cfg(target_arch = "x86_64")]
                let res = if buckets.len() >= PACKED_PREFETCH_MIN_BUCKETS {
                    emitter.probe_packed_u64(&packed, out_probe_indices, out_build_indices)
                } else {
                    emitter.probe_matches(&packed, out_probe_indices, out_build_indices)
                };
                #[cfg(not(target_arch = "x86_64"))]
                let res = emitter.probe_matches(&packed, out_probe_indices, out_build_indices);
                res
            }
            _ => emitter.probe_matches(
                &LookupRows {
                    probe: &probe,
                    dictionary,
                },
                out_probe_indices,
                out_build_indices,
            ),
        };
        let result = matches.and_then(|identity| {
            emitter.flush(
                out_probe_indices,
                out_build_indices,
                identity && out_probe_indices.len() == probe_rows,
            )
        });
        emitter.finish_wall(t0);
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Existence-only integer bitset probe fast path for LeftSemi/LeftAnti"
    )]
    fn probe_int_bitset<F: FnMut(RowVector) -> exn::Result<(), ExecError>>(
        &self,
        probe_batch: &RowVector,
        dkey: DirectIntKey<'_>,
        sel: Option<&SelectivityVector>,
        min: i64,
        span: u64,
        words: &[u64],
        scratch: &mut JoinProbeScratch,
        emitter: &mut ProbeEmitter<'_, F>,
        t0: Instant,
    ) -> exn::Result<(), ExecError> {
        let probe_rows = probe_batch.num_rows;
        let out_p = &mut scratch.out_probe_indices;
        let out_b = &mut scratch.out_build_indices;
        macro_rules! probe_as {
            ($values:expr, $valid:expr) => {
                match self.join_type {
                    JoinType::LeftAnti => {
                        probe_bitset_slice::<true, _>(
                            $values,
                            sel,
                            $valid,
                            (min, span),
                            words,
                            out_p,
                            out_b,
                        );
                    }
                    _ => {
                        probe_bitset_slice::<false, _>(
                            $values,
                            sel,
                            $valid,
                            (min, span),
                            words,
                            out_p,
                            out_b,
                        );
                    }
                }
            };
        }
        match dkey {
            DirectIntKey::I32(values, valid) => probe_as!(values, valid),
            DirectIntKey::I64(values, valid) => probe_as!(values, valid),
        }
        emitter.flush(out_p, out_b, sel.is_none() && out_p.len() == probe_rows)?;
        emitter.finish_wall(t0);
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Direct-mapped unique integer probe fast path"
    )]
    fn probe_direct_unique<F: FnMut(RowVector) -> exn::Result<(), ExecError>>(
        &self,
        probe_batch: &RowVector,
        dkey: DirectIntKey<'_>,
        sel: Option<&SelectivityVector>,
        lo: u64,
        buckets: &[u32],
        scratch: &mut JoinProbeScratch,
        emitter: &mut ProbeEmitter<'_, F>,
        t0: Instant,
    ) -> exn::Result<(), ExecError> {
        let probe_rows = probe_batch.num_rows;
        let out_p = &mut scratch.out_probe_indices;
        let out_b = &mut scratch.out_build_indices;
        macro_rules! probe_as {
            ($values:expr, $valid:expr) => {
                match self.join_type {
                    JoinType::Left => probe_direct_slice::<true, false, _>(
                        $values, sel, $valid, lo, buckets, out_p, out_b,
                    ),
                    JoinType::LeftAnti => probe_direct_slice::<false, true, _>(
                        $values, sel, $valid, lo, buckets, out_p, out_b,
                    ),
                    _ => probe_direct_slice::<false, false, _>(
                        $values, sel, $valid, lo, buckets, out_p, out_b,
                    ),
                }
            };
        }
        match dkey {
            DirectIntKey::I32(values, valid) => probe_as!(values, valid),
            DirectIntKey::I64(values, valid) => probe_as!(values, valid),
        }
        emitter.flush(out_p, out_b, sel.is_none() && out_p.len() == probe_rows)?;
        emitter.finish_wall(t0);
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Streams candidate pairs in bounded chunks to evaluate residual predicates"
    )]
    fn probe_with_residual(
        &self,
        probe_batch: &RowVector,
        index: &Lookup,
        flt: &Expr,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        t0: Instant,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let compact_probe = probe_batch.compact();
        let probe_rows = compact_probe.num_rows;
        let mut probe_keys = Vec::with_capacity(spec.probe_keys.len());
        for ke in spec.probe_keys {
            probe_keys.push(eval_expr(ke, &compact_probe)?);
        }
        let flat = probe_keys.iter().map(|v| v.to_flat()).collect::<Vec<_>>();
        let probe = index.probe(
            &flat,
            probe_rows,
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );

        let chunk_limit = spec.batch_size.max(1);
        let (candidate_schema, inputs) =
            residual_inputs(flt, &compact_probe.schema, &self.build_batch.schema);
        let candidate_schema = Arc::new(candidate_schema);
        let mut cand_p = Vec::with_capacity(chunk_limit.min(probe_rows.saturating_mul(2).max(16)));
        let mut cand_b = Vec::with_capacity(cand_p.capacity());
        let mut matched_probe = vec![false; probe_rows];
        scratch.out_probe_indices.clear();
        scratch.out_build_indices.clear();

        let mut emitter = ProbeEmitter::new(self, &compact_probe, spec, emit_batch);
        let cand_assemble = AssembleSpec {
            probe_is_identity: false,
            output_schema: &candidate_schema,
            left_only: false,
            can_have_null_build: false,
            output_projection: Some(&inputs),
            right_col_map: None,
        };

        let mut eval_candidates = |cp: &mut Vec<u32>,
                                   cb: &mut Vec<u32>,
                                   matched: &mut [bool],
                                   out_p: &mut Vec<u32>,
                                   out_b: &mut Vec<u32>|
         -> exn::Result<(), ExecError> {
            if cp.is_empty() {
                return Ok(());
            }
            let cand_batch =
                assemble_join_batch(&compact_probe, &self.build_batch, cp, cb, &cand_assemble)?;
            let sel = eval_filter(flt, &cand_batch)?;
            for i in sel.iter_selected() {
                let p_row = cp[i];
                let b_row = cb[i];
                let already_matched = matched[p_row as usize];
                matched[p_row as usize] = true;
                match self.join_type {
                    JoinType::LeftMark | JoinType::LeftMarkIn | JoinType::Single => {
                        unreachable!("subquery join uses its own probe")
                    }
                    JoinType::Inner | JoinType::Left => {
                        out_p.push(p_row);
                        out_b.push(b_row);
                    }
                    JoinType::Right | JoinType::Full => {
                        let mb = &self.matched_build[b_row as usize];
                        if !mb.load(Ordering::Relaxed) {
                            mb.store(true, Ordering::Relaxed);
                        }
                        out_p.push(p_row);
                        out_b.push(b_row);
                    }
                    JoinType::LeftSemi => {
                        if !already_matched {
                            out_p.push(p_row);
                            out_b.push(NULL_ROW_SENTINEL);
                        }
                    }
                    JoinType::LeftAnti | JoinType::Cross => {}
                }
                if out_p.len() >= chunk_limit {
                    emitter.flush(out_p, out_b, false)?;
                }
            }
            cp.clear();
            cb.clear();
            Ok(())
        };

        let mut visit_err: Option<exn::Exn<ExecError>> = None;
        for p_row in 0..probe_rows {
            probe.visit(p_row, |br| {
                cand_p.push(p_row as u32);
                cand_b.push(br);
                if cand_p.len() >= chunk_limit {
                    if let Err(e) = eval_candidates(
                        &mut cand_p,
                        &mut cand_b,
                        &mut matched_probe,
                        &mut scratch.out_probe_indices,
                        &mut scratch.out_build_indices,
                    ) {
                        visit_err = Some(e);
                        return false;
                    }
                }
                true
            });
            if let Some(err) = visit_err {
                emitter.finish_wall(t0);
                return Err(err);
            }
        }
        eval_candidates(
            &mut cand_p,
            &mut cand_b,
            &mut matched_probe,
            &mut scratch.out_probe_indices,
            &mut scratch.out_build_indices,
        )?;

        if matches!(
            self.join_type,
            JoinType::Full | JoinType::Left | JoinType::LeftAnti
        ) {
            for (p_row, &was_matched) in matched_probe.iter().enumerate() {
                if !was_matched {
                    scratch.out_probe_indices.push(p_row as u32);
                    scratch.out_build_indices.push(NULL_ROW_SENTINEL);
                    if scratch.out_probe_indices.len() >= chunk_limit {
                        emitter.flush(
                            &mut scratch.out_probe_indices,
                            &mut scratch.out_build_indices,
                            false,
                        )?;
                    }
                }
            }
        }

        emitter.flush(
            &mut scratch.out_probe_indices,
            &mut scratch.out_build_indices,
            false,
        )?;
        emitter.finish_wall(t0);
        Ok(())
    }

    fn probe_cross(
        &self,
        compact_probe: &RowVector,
        spec: &ProbeSpec<'_>,
        t0: Instant,
        mut emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let residual_filter = spec.residual_filter;
        let output_schema = spec.output_schema;
        let output_projection = spec.output_projection;
        let chunk_limit = spec.batch_size.max(1);
        let probe_rows = compact_probe.num_rows;
        let bn = self.build_batch.num_rows;
        if probe_rows == 0 || bn == 0 {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }
        let full_or_proj_schema = if residual_filter.is_some() {
            Arc::new(compact_probe.schema.merge(&self.build_batch.schema))
        } else {
            Arc::clone(output_schema)
        };
        let assemble_spec = AssembleSpec {
            probe_is_identity: false,
            output_schema: &full_or_proj_schema,
            left_only: false,
            can_have_null_build: false,
            output_projection: if residual_filter.is_some() {
                None
            } else {
                output_projection
            },
            right_col_map: self.right_col_map.as_deref(),
        };
        let cap = (probe_rows.saturating_mul(bn)).min(chunk_limit);
        let mut p_idx = Vec::with_capacity(cap);
        let mut b_idx = Vec::with_capacity(cap);
        let mut downstream_ns = 0u64;

        let mut flush_cross =
            |p_idxs: &mut Vec<u32>, b_idxs: &mut Vec<u32>| -> exn::Result<(), ExecError> {
                if p_idxs.is_empty() {
                    return Ok(());
                }
                let mut out = assemble_join_batch(
                    compact_probe,
                    &self.build_batch,
                    p_idxs,
                    b_idxs,
                    &assemble_spec,
                )?;
                p_idxs.clear();
                b_idxs.clear();
                if let Some(flt) = residual_filter {
                    let sel = eval_filter(flt, &out)?;
                    if sel.active_count() == 0 {
                        return Ok(());
                    }
                    out = out.with_selection(sel).compact();
                    if let Some((l_idxs, r_idxs)) = output_projection {
                        let l_len = compact_probe.columns.len();
                        let mut proj_cols = Vec::with_capacity(l_idxs.len() + r_idxs.len());
                        for &i in l_idxs {
                            proj_cols.push(Arc::clone(&out.columns[i]));
                        }
                        for &j in r_idxs {
                            proj_cols.push(Arc::clone(&out.columns[l_len + j]));
                        }
                        out = RowVector::new_with_rows(
                            Arc::clone(output_schema),
                            proj_cols,
                            out.num_rows,
                        )
                        .map_err(ExecError::from_vector)?;
                    }
                }
                self.metrics.add_rows_out(out.num_rows as u64);
                self.metrics.add_batches_out(1);
                let d0 = Instant::now();
                let res = emit_batch(out);
                downstream_ns = downstream_ns.saturating_add(d0.elapsed().as_nanos() as u64);
                res
            };

        for pr in 0..probe_rows as u32 {
            for br in 0..bn as u32 {
                p_idx.push(pr);
                b_idx.push(br);
                if p_idx.len() >= chunk_limit {
                    flush_cross(&mut p_idx, &mut b_idx)?;
                }
            }
        }
        flush_cross(&mut p_idx, &mut b_idx)?;
        self.metrics
            .add_wall_ns((t0.elapsed().as_nanos() as u64).saturating_sub(downstream_ns));
        Ok(())
    }

    /// Marks `keep[row] = true` for every active row (still `false` in `keep`) whose
    /// `flat_keys` match at least one row in this join table's index.
    pub(crate) fn mark_matching_rows(
        &self,
        flat_keys: &[FlatVector],
        num_rows: usize,
        sel: Option<&SelectivityVector>,
        keep: &mut [bool],
        scratch: &mut JoinProbeScratch,
    ) {
        let Some(index) = &self.index else {
            return;
        };
        let probe = index.probe(
            flat_keys,
            num_rows,
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );
        #[cfg(target_arch = "x86_64")]
        if let (Some((build, buckets, links)), Some((values, valid))) =
            (index.hashed_u64_info(), probe.hashed_u64_slices())
        {
            if buckets.len() >= PACKED_PREFETCH_MIN_BUCKETS {
                let packed = PackedRows {
                    build,
                    buckets,
                    links,
                    probe: values,
                    valid,
                };
                mark_packed_u64_prefetch::<PACKED_PREFETCH_BLOCK>(&packed, num_rows, sel, keep);
                return;
            }
        }
        if let Some(sel) = sel {
            for row in sel.iter_selected() {
                if !keep[row] && probe.contains(row) {
                    keep[row] = true;
                }
            }
        } else {
            for (row, kept) in keep.iter_mut().enumerate().take(num_rows) {
                if !*kept && probe.contains(row) {
                    *kept = true;
                }
            }
        }
    }
}

#[cfg(target_arch = "x86_64")]
fn mark_packed_u64_prefetch<const BLOCK: usize>(
    packed: &PackedRows<'_>,
    num_rows: usize,
    sel: Option<&SelectivityVector>,
    keep: &mut [bool],
) {
    let mut rows_buf = [0usize; BLOCK];
    let mut count = 0usize;
    if let Some(sel) = sel {
        for row in sel.iter_selected() {
            if !keep[row] {
                rows_buf[count] = row;
                count += 1;
                if count == BLOCK {
                    mark_packed_u64_block::<BLOCK>(&rows_buf[..count], packed, keep);
                    count = 0;
                }
            }
        }
    } else {
        for row in 0..num_rows {
            if !keep[row] {
                rows_buf[count] = row;
                count += 1;
                if count == BLOCK {
                    mark_packed_u64_block::<BLOCK>(&rows_buf[..count], packed, keep);
                    count = 0;
                }
            }
        }
    }
    if count > 0 {
        mark_packed_u64_block::<BLOCK>(&rows_buf[..count], packed, keep);
    }
}

#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn mark_packed_u64_block<const BLOCK: usize>(
    rows: &[usize],
    packed: &PackedRows<'_>,
    keep: &mut [bool],
) {
    let count = rows.len();
    let mask = packed.buckets.len() - 1;
    let mut keys_buf = [0u64; BLOCK];
    let mut slots_buf = [usize::MAX; BLOCK];
    let mut hits_buf = [EMPTY_BUCKET; BLOCK];

    // Stage 1: hash probe keys and prefetch bucket directory entries in parallel.
    if let Some(valid) = packed.valid {
        for k in 0..count {
            let row = rows[k];
            if valid.is_set(row) {
                let key = packed.probe[row];
                let slot = hash_u64(key) as usize & mask;
                keys_buf[k] = key;
                slots_buf[k] = slot;
                prefetch_ref(&packed.buckets[slot]);
            }
        }
    } else {
        for k in 0..count {
            let key = packed.probe[rows[k]];
            let slot = hash_u64(key) as usize & mask;
            keys_buf[k] = key;
            slots_buf[k] = slot;
            prefetch_ref(&packed.buckets[slot]);
        }
    }

    // Stage 2: load bucket heads and prefetch build keys + chain links in parallel.
    for k in 0..count {
        let slot = slots_buf[k];
        if slot != usize::MAX {
            let hit = packed.buckets[slot];
            hits_buf[k] = hit;
            if hit != EMPTY_BUCKET {
                let i = hit as usize;
                prefetch_ref(&packed.build[i]);
                prefetch_ref(&packed.links[i]);
            }
        }
    }

    // Stage 3: walk chains and mark the first key match.
    for k in 0..count {
        let mut hit = hits_buf[k];
        if hit != EMPTY_BUCKET {
            let key = keys_buf[k];
            loop {
                let i = hit as usize;
                if packed.build[i] == key {
                    keep[rows[k]] = true;
                    break;
                }
                hit = packed.links[i];
                if hit == EMPTY_BUCKET {
                    break;
                }
            }
        }
    }
}

#[cfg(all(test, target_arch = "x86_64"))]
mod tests {
    use goose_ir::col;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::MutableBitmap;

    use super::*;
    use crate::OperatorMetrics;

    #[test]
    fn prefetched_packed_u64_matches_serial_for_all_join_types_nulls_and_selection() {
        let build_rows = 100_000usize;
        let schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int32, true),
            Field::new("k2", DataType::Int32, true),
        ]));
        // Include duplicate keys (rows 0,1,2 share (10,20); rows 3,4 share (30,40)) and
        // 100K unique rows so `buckets.len()` = 262,144 >= PACKED_PREFETCH_MIN_BUCKETS.
        let mut bk1 = Vec::with_capacity(build_rows);
        let mut bk2 = Vec::with_capacity(build_rows);
        for i in 0..build_rows as i32 {
            match i {
                0..=2 => {
                    bk1.push(10);
                    bk2.push(20);
                }
                3..=4 => {
                    bk1.push(30);
                    bk2.push(40);
                }
                _ => {
                    bk1.push(i + 100);
                    bk2.push((i % 997) + 100);
                }
            }
        }
        let build_batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from(bk1),
                    nulls: None,
                })),
                Arc::new(Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from(bk2),
                    nulls: None,
                })),
            ],
        )
        .unwrap();

        // Probe batch: mix of multi-match, single-match, miss, and NULL rows.
        let probe_n = 128usize;
        let mut pk1 = Vec::with_capacity(probe_n);
        let mut pk2 = Vec::with_capacity(probe_n);
        let mut pvalid = MutableBitmap::new_all_set(probe_n);
        for r in 0..probe_n as i32 {
            match r % 5 {
                0 => {
                    pk1.push(10);
                    pk2.push(20);
                }
                1 => {
                    pk1.push(30);
                    pk2.push(40);
                }
                2 => {
                    pk1.push(r + 500);
                    pk2.push(((r + 400) % 997) + 100);
                }
                3 => {
                    pk1.push(999_999);
                    pk2.push(999_999);
                }
                _ => {
                    pk1.push(10);
                    pk2.push(20);
                    pvalid.unset(r as usize);
                }
            }
        }
        let base_probe = RowVector::new(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from(pk1),
                    nulls: Some(pvalid.freeze()),
                })),
                Arc::new(Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from(pk2),
                    nulls: None,
                })),
            ],
        )
        .unwrap();

        let mut sparse = MutableBitmap::new_all_unset(probe_n);
        for r in (0..probe_n).step_by(3) {
            sparse.set(r);
        }
        let sparse_probe = base_probe
            .clone()
            .with_selection(SelectivityVector::from_bitmap(sparse.freeze()));

        let join_keys = vec![col("k1"), col("k2")];
        let out_schema_both = Arc::new(Schema::new(vec![
            Field::new("lk1", DataType::Int32, true),
            Field::new("lk2", DataType::Int32, true),
            Field::new("rk1", DataType::Int32, true),
            Field::new("rk2", DataType::Int32, true),
        ]));

        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
        ] {
            let out_schema = if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                Arc::clone(&schema)
            } else {
                Arc::clone(&out_schema_both)
            };
            for (use_sel, probe_batch) in [(false, &base_probe), (true, &sparse_probe)] {
                let table_pref = HashJoinTable::build(
                    vec![build_batch.clone()],
                    Arc::clone(&schema),
                    &join_keys,
                    join_type,
                    None,
                    OperatorMetrics::new_arc(),
                )
                .unwrap();
                let table_ser = HashJoinTable::build(
                    vec![build_batch.clone()],
                    Arc::clone(&schema),
                    &join_keys,
                    join_type,
                    None,
                    OperatorMetrics::new_arc(),
                )
                .unwrap();
                let index_pref = table_pref.index.as_ref().unwrap();
                let (build_u64, buckets, links) = index_pref.hashed_u64_info().unwrap();
                assert!(buckets.len() >= PACKED_PREFETCH_MIN_BUCKETS);

                let flat = vec![
                    probe_batch.column(0).to_flat(),
                    probe_batch.column(1).to_flat(),
                ];
                let mut h_buf = Vec::new();
                let mut w_buf = Vec::new();
                let probe_view =
                    index_pref.probe(&flat, probe_batch.num_rows, (&mut h_buf, &mut w_buf));
                let (probe_u64, valid) = probe_view.hashed_u64_slices().unwrap();
                let packed = PackedRows {
                    build: build_u64,
                    buckets,
                    links,
                    probe: probe_u64,
                    valid,
                };

                // Use chunk_limit = 13 (< BLOCK=32) to exercise mid-block flushes.
                let spec = ProbeSpec {
                    probe_keys: &join_keys,
                    output_schema: &out_schema,
                    output_projection: None,
                    batch_size: 13,
                    residual_filter: None,
                };
                let mut pref_batches = Vec::new();
                let mut ser_batches = Vec::new();
                let mut ep = ProbeEmitter::new(&table_pref, probe_batch, &spec, |b| {
                    pref_batches.push(b);
                    Ok(())
                });
                let mut es = ProbeEmitter::new(&table_ser, probe_batch, &spec, |b| {
                    ser_batches.push(b);
                    Ok(())
                });
                let (mut p1, mut b1) = (Vec::new(), Vec::new());
                let (mut p2, mut b2) = (Vec::new(), Vec::new());
                let id1 = ep.probe_packed_u64(&packed, &mut p1, &mut b1).unwrap();
                let full1 = id1 && p1.len() == probe_batch.num_rows;
                ep.flush(&mut p1, &mut b1, full1).unwrap();
                let id2 = es.probe_matches(&packed, &mut p2, &mut b2).unwrap();
                let full2 = id2 && p2.len() == probe_batch.num_rows;
                es.flush(&mut p2, &mut b2, full2).unwrap();

                assert_eq!(id1, id2, "join_type={join_type:?} use_sel={use_sel}");
                let collect_rows = |batches: &[RowVector]| -> Vec<Vec<ScalarValue>> {
                    let mut rows = Vec::new();
                    for b in batches {
                        let c = b.compact();
                        for r in 0..c.num_rows {
                            rows.push(
                                (0..c.columns.len())
                                    .map(|ci| c.column(ci).get_scalar(r))
                                    .collect(),
                            );
                        }
                    }
                    rows
                };
                assert_eq!(
                    collect_rows(&pref_batches),
                    collect_rows(&ser_batches),
                    "join_type={join_type:?} use_sel={use_sel}"
                );
                if matches!(join_type, JoinType::Right | JoinType::Full) {
                    let m1: Vec<bool> = table_pref
                        .matched_build
                        .iter()
                        .map(|f| f.load(Ordering::Relaxed))
                        .collect();
                    let m2: Vec<bool> = table_ser
                        .matched_build
                        .iter()
                        .map(|f| f.load(Ordering::Relaxed))
                        .collect();
                    assert_eq!(m1, m2, "matched_build mismatch for {join_type:?}");
                }
            }
        }
    }

    #[test]
    #[ignore = "release-mode DS78/DS97 PackedRows software prefetch microbenchmark"]
    fn packed_rows_prefetch_bench() {
        const BUILD_N: usize = 20_000_000;
        const PROBE_N: usize = 20_000_000;
        let slots = (BUILD_N * 2).next_power_of_two();
        let mask = slots - 1;
        let mut build = Vec::with_capacity(BUILD_N);
        let mut buckets = vec![EMPTY_BUCKET; slots];
        let mut links = vec![EMPTY_BUCKET; BUILD_N];
        for i in 0..BUILD_N as u64 {
            let key = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (i >> 7);
            build.push(key);
            let slot = hash_u64(key) as usize & mask;
            links[i as usize] = buckets[slot];
            buckets[slot] = i as u32;
        }
        // 99.98% miss keys (DS78 oid=8/16 & DS97 oid=6)
        let probe_miss: Vec<u64> = (0..PROBE_N as u64)
            .map(|i| {
                if i % 5000 == 0 {
                    build[(i as usize) % BUILD_N]
                } else {
                    (i + 1_000_000_000).wrapping_mul(0xBF58_476D_1CE4_E5B9)
                }
            })
            .collect();
        // 10% hit keys (DS78 oid=19/11/3 LeftAnti)
        let probe_anti: Vec<u64> = (0..PROBE_N as u64)
            .map(|i| {
                if i % 10 == 0 {
                    build[(i as usize * 7) % BUILD_N]
                } else {
                    (i + 2_000_000_000).wrapping_mul(0x94D0_49BB_1331_11EB)
                }
            })
            .collect();
        // 0% miss / 100% hit keys (every probe walks bucket -> build -> links)
        let probe_all_hit: Vec<u64> = (0..PROBE_N)
            .map(|i| build[(i.wrapping_mul(2_654_435_761)) % BUILD_N])
            .collect();

        let bench_scalar = |keys: &[u64]| -> (f64, u64) {
            let t0 = Instant::now();
            let mut hits_cnt = 0u64;
            for &key in keys {
                let mut hit = buckets[hash_u64(key) as usize & mask];
                while hit != EMPTY_BUCKET {
                    let i = hit as usize;
                    if build[i] == key {
                        hits_cnt += 1;
                        break;
                    }
                    hit = links[i];
                }
            }
            (t0.elapsed().as_secs_f64() * 1e3, hits_cnt)
        };

        fn bench_pref<const B: usize>(
            keys: &[u64],
            build: &[u64],
            buckets: &[u32],
            links: &[u32],
        ) -> (f64, u64) {
            let mask = buckets.len() - 1;
            let t0 = Instant::now();
            let mut hits_cnt = 0u64;
            let mut slots_buf = [0usize; B];
            let mut hits_buf = [EMPTY_BUCKET; B];
            let mut base = 0usize;
            while base < keys.len() {
                let count = (keys.len() - base).min(B);
                let chunk = &keys[base..base + count];
                for k in 0..count {
                    let slot = hash_u64(chunk[k]) as usize & mask;
                    slots_buf[k] = slot;
                    prefetch_ref(&buckets[slot]);
                }
                for k in 0..count {
                    let hit = buckets[slots_buf[k]];
                    hits_buf[k] = hit;
                    if hit != EMPTY_BUCKET {
                        let i = hit as usize;
                        prefetch_ref(&build[i]);
                        prefetch_ref(&links[i]);
                    }
                }
                for k in 0..count {
                    let mut hit = hits_buf[k];
                    let key = chunk[k];
                    while hit != EMPTY_BUCKET {
                        let i = hit as usize;
                        if build[i] == key {
                            hits_cnt += 1;
                            break;
                        }
                        hit = links[i];
                    }
                }
                base += count;
            }
            (t0.elapsed().as_secs_f64() * 1e3, hits_cnt)
        }

        for (name, keys) in [
            ("99.98%_miss", &probe_miss),
            ("90%_miss_anti", &probe_anti),
            ("0%_miss_allhit", &probe_all_hit),
        ] {
            let (ms_s, h_s) = bench_scalar(keys);
            let (ms_32, h_32) = bench_pref::<32>(keys, &build, &buckets, &links);
            let (ms_64, h_64) = bench_pref::<64>(keys, &build, &buckets, &links);
            assert_eq!(h_s, h_32);
            assert_eq!(h_s, h_64);
            println!(
                "{name:<14}: scalar={ms_s:7.1}ms | pref32={ms_32:7.1}ms ({:+.1}%) | pref64={ms_64:7.1}ms ({:+.1}%) | hits={h_s}",
                (ms_32 - ms_s) / ms_s * 100.0,
                (ms_64 - ms_s) / ms_s * 100.0,
            );
        }
    }

    #[test]
    fn mark_matching_rows_prefetch_matches_generic() {
        let build_rows = 100_000usize;
        let schema = Arc::new(Schema::new(vec![
            Field::new("k1", DataType::Int32, true),
            Field::new("k2", DataType::Int32, true),
        ]));
        let mut bk1 = Vec::with_capacity(build_rows);
        let mut bk2 = Vec::with_capacity(build_rows);
        for i in 0..build_rows as i32 {
            bk1.push(if i < 3 { 10 } else { i * 2 });
            bk2.push(if i < 3 { 20 } else { i * 2 + 1 });
        }
        let build_batch = RowVector::new_with_rows(
            Arc::clone(&schema),
            vec![
                Arc::new(Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&bk1),
                    nulls: None,
                })),
                Arc::new(Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&bk2),
                    nulls: None,
                })),
            ],
            build_rows,
        )
        .unwrap();
        let table = HashJoinTable::build(
            vec![build_batch],
            Arc::clone(&schema),
            &[col("k1"), col("k2")],
            JoinType::Left,
            None,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let index = table.index.as_ref().unwrap();
        let (_, buckets, _) = index.hashed_u64_info().unwrap();
        assert!(buckets.len() >= PACKED_PREFETCH_MIN_BUCKETS);

        let n = 256usize;
        let mut pk1 = Vec::with_capacity(n);
        let mut pk2 = Vec::with_capacity(n);
        let mut pnulls = MutableBitmap::with_capacity(n);
        for i in 0..n as i32 {
            match i % 5 {
                0 => {
                    pk1.push(10);
                    pk2.push(20);
                    pnulls.push(true);
                }
                1 => {
                    pk1.push(i * 2);
                    pk2.push(i * 2 + 1);
                    pnulls.push(true);
                }
                2 => {
                    pk1.push(999_999);
                    pk2.push(999_999);
                    pnulls.push(true);
                }
                3 => {
                    pk1.push(10);
                    pk2.push(20);
                    pnulls.push(false);
                }
                _ => {
                    pk1.push((i + 500) * 2);
                    pk2.push((i + 500) * 2 + 1);
                    pnulls.push(true);
                }
            }
        }
        let flat = vec![
            FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&pk1),
                nulls: Some(pnulls.freeze()),
            },
            FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&pk2),
                nulls: None,
            },
        ];

        for use_sel in [false, true] {
            let sel = use_sel.then(|| {
                let mut bm = MutableBitmap::with_capacity(n);
                for i in 0..n {
                    bm.push(i % 3 != 0);
                }
                SelectivityVector::from_bitmap(bm.freeze())
            });
            let mut keep_pref = vec![false; n];
            keep_pref[7] = true;
            let mut scratch = JoinProbeScratch::default();
            table.mark_matching_rows(&flat, n, sel.as_ref(), &mut keep_pref, &mut scratch);

            let mut keep_ref = vec![false; n];
            keep_ref[7] = true;
            let probe = index.probe(
                &flat,
                n,
                (&mut scratch.probe_hashes, &mut scratch.packed_wide),
            );
            if let Some(s) = &sel {
                for r in s.iter_selected() {
                    if !keep_ref[r] && probe.contains(r) {
                        keep_ref[r] = true;
                    }
                }
            } else {
                for (r, k) in keep_ref.iter_mut().enumerate() {
                    if !*k && probe.contains(r) {
                        *k = true;
                    }
                }
            }
            assert_eq!(keep_pref, keep_ref, "mismatch with use_sel={use_sel}");
        }
    }
}
