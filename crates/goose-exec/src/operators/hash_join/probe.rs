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

        // Tight vectorized batch fast path for unique direct-mapped integer build tables.
        if dictionary.is_none()
            && probe_keys.len() == 1
            && active_in <= chunk_limit
            && matches!(
                self.join_type,
                JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
            )
        {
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
                emitter.probe_matches(&packed, out_probe_indices, out_build_indices)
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
}
