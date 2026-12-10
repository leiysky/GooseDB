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

//! 16-way radix-partitioned Grace Hash Join spill (`Inner`, `Left`, `Right`, `Full`,
//! `LeftSemi`, `LeftAnti`, `RightSemi`) with recursive re-partitioning on skew up to
//! `MAX_SPILL_DEPTH`.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use parking_lot::Mutex;

use super::assemble::projected_batch;
use super::hash_u64;
use super::HashJoinTable;
use super::JoinProbeScratch;
use super::ProbeSpec;
use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::spill_partitions;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::spill_arbiter::SpillWork;
use crate::spill_buffer::spill_decode_scratch;
use crate::spill_buffer::spill_working_bytes;
const MAX_SPILL_DEPTH: u8 = 6;

#[inline]
fn check_cancelled(
    cancelled: Option<&AtomicBool>,
    parent_cancelled: Option<&AtomicBool>,
) -> exn::Result<(), ExecError> {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        || cancelled.is_some_and(|c| c.load(Ordering::Relaxed))
        || parent_cancelled.is_some_and(|c| c.load(Ordering::Relaxed))
    {
        return Err(exn::Exn::new(ExecError::cancelled("Query cancelled")));
    }
    Ok(())
}

/// Returns whether a hash join supports Grace hash spill.
///
/// Requires non-empty equijoin keys, a standard hash join type (excluding `Cross`, `Single`,
/// and `LeftMark*`), and hash-compatible coerced key types on every join pair so build and
/// probe rows with equal keys always map to the same radix partition.
pub(crate) fn can_grace_spill(
    join_type: JoinType,
    on: &[(Expr, Expr)],
    left_schema: &Schema,
    right_schema: &Schema,
    probe_keys: &[Expr],
    build_keys: &[Expr],
) -> bool {
    if on.is_empty()
        || !matches!(
            join_type,
            JoinType::Inner
                | JoinType::Left
                | JoinType::Right
                | JoinType::Full
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::RightSemi
        )
    {
        return false;
    }
    probe_keys.iter().zip(build_keys).all(|(pk, bk)| {
        match (pk.data_type(left_schema), bk.data_type(right_schema)) {
            (Ok(lt), Ok(rt)) => {
                lt == rt || matches!((lt, rt), (DataType::Decimal(..), DataType::Decimal(..)))
            }
            _ => false,
        }
    })
}

/// Observed only while partitioning a spilled build. The range becomes usable
/// once every writer has finished, including batches retained before the spill.
pub(crate) struct SpillKeyRange {
    key: usize,
    target: Field,
    low: AtomicI64,
    high: AtomicI64,
}

impl SpillKeyRange {
    pub(crate) fn new(key: usize, target: &Field, build_type: &DataType) -> Option<Arc<Self>> {
        if target.data_type != *build_type
            || !matches!(
                build_type,
                DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::TimestampMicros
            )
        {
            return None;
        }
        Some(Arc::new(Self {
            key,
            target: target.clone(),
            low: AtomicI64::new(i64::MAX),
            high: AtomicI64::new(i64::MIN),
        }))
    }

    fn observe(&self, vector: &Vector) {
        fn bounds<T: Copy + Into<i64>>(values: &[T]) -> Option<(i64, i64)> {
            let (first, rest) = values.split_first()?;
            Some(
                rest.iter()
                    .fold(((*first).into(), (*first).into()), |(lo, hi), &v| {
                        (lo.min(v.into()), hi.max(v.into()))
                    }),
            )
        }
        // Including physical values under nulls or unreferenced dictionary
        // entries can widen an advisory range, and can never exclude a match.
        let limits = match vector {
            Vector::Dictionary(d) => return self.observe(&d.values),
            Vector::Flat(FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. }) => {
                bounds(values)
            }
            Vector::Flat(
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. },
            ) => bounds(values),
            Vector::Constant(c) => match &c.value {
                goose_ir::ScalarValue::Int32(v) | goose_ir::ScalarValue::Date32(v) => {
                    Some((i64::from(*v), i64::from(*v)))
                }
                goose_ir::ScalarValue::Int64(v) | goose_ir::ScalarValue::TimestampMicros(v) => {
                    Some((*v, *v))
                }
                _ => None,
            },
            _ => unreachable!("key type checked when building the filter"),
        };
        if let Some((lo, hi)) = limits {
            self.low.fetch_min(lo, Ordering::Relaxed);
            self.high.fetch_max(hi, Ordering::Relaxed);
        }
    }

    /// Re-read a single projected integer key from sealed, rewindable partitions.
    /// On a duplicate or a memory miss the caller can still use those same partitions.
    pub(crate) fn exact_spilled_membership(
        &self,
        readers: &[Option<Box<dyn SpillFileReader>>],
        unique: bool,
        charge: &mut MemoryReservation,
        check: impl Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<Option<(RuntimeFilter, usize)>, ExecError> {
        let is_i32 = matches!(self.target.data_type, DataType::Int32 | DataType::Date32);
        if !is_i32 && self.target.data_type != DataType::Int64 {
            return Ok(None);
        }
        let lo = self.low.load(Ordering::Relaxed);
        let hi = self.high.load(Ordering::Relaxed);
        let span = i128::from(hi) - i128::from(lo);
        let mut rows = 0usize;
        let mut decoder = 0usize;
        for reader in readers.iter().flatten() {
            for index in 0..reader.num_batches() {
                let (Some(n), Some(bytes)) =
                    (reader.batch_rows(index), reader.read_working_bytes(index))
                else {
                    return Ok(None);
                };
                rows = rows.saturating_add(n);
                decoder = decoder.max(bytes);
            }
        }
        // This bitmap replaces both the hash table and the probe-side spill.
        // Bound it by the headroom for a direct-address lookup and by its density.
        let budget = super::direct_memory_budget_from_pool(charge.pool())
            .min(super::rf_memory_budget_from_pool(charge.pool()).saturating_mul(4));
        if !goose_vector::exact_bitset_allowed_with_budget(span, rows, budget) {
            return Ok(None);
        }
        let words = (span as usize + 1).div_ceil(64);
        let bytes = words * size_of::<u64>();
        if charge.try_resize(bytes.saturating_add(decoder)).is_err() {
            return Ok(None);
        }
        let mut bits = vec![0u64; words];
        for reader in readers.iter().flatten() {
            for index in 0..reader.num_batches() {
                check()?;
                let batch = reader.read_batch(index).map_err(ExecError::from_io)?;
                let chunk = super::filter::IntKeyChunk::new(
                    super::filter::IntKeySource::Vector(batch.column(0).as_ref()),
                    batch.selection.as_ref(),
                    0..batch.num_rows,
                );
                if !super::filter::fill_exact_bitset_chunk(
                    &mut bits,
                    &chunk,
                    (lo, hi),
                    is_i32,
                    unique,
                ) {
                    return Ok(None);
                }
            }
        }
        charge.shrink(decoder);
        let Some(filter) = RuntimeFilter::from_int_domain(
            &self.target.name,
            &self.target.data_type,
            lo,
            hi,
            Some(bits.into()),
            1.,
        ) else {
            return Ok(None);
        };
        Ok(Some((filter, rows)))
    }

    pub(crate) fn finish(&self, join_id: u64) -> RuntimeFilter {
        let (lo, hi) = (
            self.low.load(Ordering::Relaxed),
            self.high.load(Ordering::Relaxed),
        );
        let rf = if lo > hi {
            RuntimeFilter::empty_for_type(self.target.name.as_str(), &self.target.data_type)
        } else {
            RuntimeFilter::from_int_domain(
                self.target.name.as_str(),
                &self.target.data_type,
                lo,
                hi,
                None,
                1.,
            )
            .expect("SpillKeyRange only tracks integer-domain join keys")
        };
        rf.with_producer_join_id(join_id).advisory()
    }
}

fn partition_batch_by_exprs(
    batch: &RowVector,
    key_exprs: &[Expr],
    seed: u64,
    hash_buf: &mut Vec<u64>,
    filter: Option<&SpillKeyRange>,
    parts: usize,
) -> exn::Result<Vec<Vec<u32>>, ExecError> {
    let n = batch.num_rows;
    let key_vecs: Vec<Arc<Vector>> = key_exprs
        .iter()
        .map(|expr| eval_expr(expr, batch))
        .collect::<Result<Vec<_>, _>>()?;
    if let Some(filter) = filter {
        filter.observe(&key_vecs[filter.key]);
    }
    hash_buf.resize(n, 0);
    for (ki, kv) in key_vecs.iter().enumerate() {
        goose_vector::hash_key_column(kv, hash_buf, ki, key_vecs.len());
    }
    let seed_mix = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut buckets: Vec<Vec<u32>> = (0..parts).map(|_| Vec::new()).collect();
    for (row, &h) in hash_buf.iter().enumerate() {
        let mixed = hash_u64(h ^ seed_mix);
        let part = (mixed as usize) & (parts - 1);
        buckets[part].push(row as u32);
    }
    Ok(buckets)
}

/// Thread-safe 16-way radix spill writer set for one side (build or probe) of a Grace join.
pub(crate) struct GracePartitionWriters {
    tag_prefix: &'static str,
    key_exprs: Vec<Expr>,
    spill_runtime: Arc<dyn SpillRuntime>,
    metrics: Arc<OperatorMetrics>,
    writers: Vec<Mutex<Option<Box<dyn SpillFileWriter>>>>,
    seed: u64,
    first_partition: AtomicUsize,
    filter: Option<Arc<SpillKeyRange>>,
}

impl GracePartitionWriters {
    pub(crate) fn new(
        tag_prefix: &'static str,
        key_exprs: Vec<Expr>,
        spill_runtime: Arc<dyn SpillRuntime>,
        metrics: Arc<OperatorMetrics>,
        seed: u64,
        parts: usize,
    ) -> Self {
        let writers = (0..parts).map(|_| Mutex::new(None)).collect();
        Self {
            tag_prefix,
            key_exprs,
            spill_runtime,
            metrics,
            writers,
            seed,
            first_partition: AtomicUsize::new(0),
            filter: None,
        }
    }

    pub(crate) fn write_batch(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        self.write_partitions(batch, None)
    }

    fn write_partitions(
        &self,
        batch: RowVector,
        mut work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        let batch = batch.compact();
        if batch.num_rows == 0 {
            return Ok(());
        }
        let t0 = Instant::now();
        let mut hash_buf = Vec::new();
        let buckets = partition_batch_by_exprs(
            &batch,
            &self.key_exprs,
            self.seed,
            &mut hash_buf,
            self.filter.as_deref(),
            self.writers.len(),
        )?;
        // Drivers enter the partition writers at different points to avoid a convoy on shard 0.
        let first = self.first_partition.fetch_add(1, Ordering::Relaxed) % buckets.len();
        for (part, rows) in buckets
            .iter()
            .enumerate()
            .skip(first)
            .chain(buckets.iter().enumerate().take(first))
        {
            if rows.is_empty() {
                continue;
            }
            let sub = if rows.len() == batch.num_rows {
                batch.clone()
            } else {
                batch.take(rows)
            };
            let mut slot = self.writers[part].lock();
            let before = work
                .as_ref()
                .and_then(|_| slot.as_ref())
                .map_or(0, |w| w.retained_bytes());
            if slot.is_none() {
                let tag = format!("{}_d{}_p{}", self.tag_prefix, self.seed, part);
                let w = self
                    .spill_runtime
                    .create_spill_file(&tag)
                    .map_err(ExecError::from_io)?;
                self.metrics.add_spill_files(1);
                *slot = Some(w);
            }
            let writer = slot.as_mut().expect("spill writer initialized");
            let written = writer
                .write_streaming_batch(&sub)
                .map_err(ExecError::from_io)?;
            self.metrics.add_spilled_bytes(written);
            if let Some(work) = &mut work {
                work.record(written, before, writer.retained_bytes())?;
            }
        }
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(())
    }

    pub(crate) fn finish(self) -> exn::Result<Vec<Option<Box<dyn SpillFileReader>>>, ExecError> {
        let mut readers = Vec::with_capacity(self.writers.len());
        for slot in self.writers {
            if let Some(writer) = slot.into_inner() {
                readers.push(Some(writer.finish().map_err(ExecError::from_io)?));
            } else {
                readers.push(None);
            }
        }
        Ok(readers)
    }
}

enum CollectorState {
    InMemory {
        batches: Vec<RowVector>,
        seen_allocs: goose_ir::hash::TableSet<usize>,
        reservation: MemoryReservation,
    },
    Spilled,
    Failed(ExecError),
}

impl CollectorState {
    fn check_live(&self) -> exn::Result<(), ExecError> {
        match self {
            Self::Failed(error) => Err(exn::Exn::new(error.clone())),
            _ => Ok(()),
        }
    }
}

/// Outcome of collecting the build side through [`GraceBuildCollector`].
pub(crate) enum GraceBuildOutcome {
    InMemory {
        batches: Vec<RowVector>,
        writers: Box<GracePartitionWriters>,
        reservation: MemoryReservation,
    },
    Spilled(Vec<Option<Box<dyn SpillFileReader>>>),
}

/// Streaming build-side collector that stays in RAM when within `MemoryPool` and transitions
/// smoothly into 16-way radix spill files the moment the build side exceeds memory.
pub(crate) struct GraceBuildCollector {
    spilled: AtomicBool,
    state: Mutex<CollectorState>,
    // Arbitration must observe the old charge released; new input may write concurrently.
    drain: Mutex<()>,
    writers: GracePartitionWriters,
}

impl crate::spill_arbiter::SpillConsumer for GraceBuildCollector {
    fn reclaimable_bytes(&self) -> usize {
        let _drain = self.drain.lock();
        match &*self.state.lock() {
            CollectorState::InMemory {
                batches,
                reservation,
                ..
            } => reservation.releasable_batch_bytes(batches),
            CollectorState::Spilled | CollectorState::Failed(_) => 0,
        }
    }
    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        self.spill_buffered(Some(work))
    }
}

impl GraceBuildCollector {
    pub(crate) fn new(
        build_keys: Vec<Expr>,
        spill_runtime: Arc<dyn SpillRuntime>,
        metrics: Arc<OperatorMetrics>,
        memory_pool: Option<Arc<MemoryPool>>,
        volume: usize,
        drivers: usize,
    ) -> Self {
        let parts = spill_partitions(volume, memory_pool.as_deref())
            .max(drivers.clamp(1, 64).next_power_of_two());
        Self {
            spilled: AtomicBool::new(false),
            drain: Mutex::new(()),
            state: Mutex::new(CollectorState::InMemory {
                batches: Vec::new(),
                seen_allocs: goose_ir::hash::TableSet::default(),
                reservation: MemoryReservation::new(memory_pool, "HashJoinBuildCollect"),
            }),
            writers: GracePartitionWriters::new(
                "grace_build",
                build_keys,
                spill_runtime,
                metrics,
                0,
                parts,
            ),
        }
    }

    pub(crate) fn with_spill_filter(mut self, filter: Option<Arc<SpillKeyRange>>) -> Self {
        self.writers.filter = filter;
        self
    }

    fn write_spilled_batch(
        &self,
        batch: RowVector,
        work: Option<&mut SpillWork>,
    ) -> exn::Result<(), ExecError> {
        self.state.lock().check_live()?;
        let result = self.writers.write_partitions(batch, work);
        let mut state = self.state.lock();
        state.check_live()?;
        if let Err(error) = result {
            *state = CollectorState::Failed((*error).clone());
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn ingest_batch(&self, batch: RowVector) -> exn::Result<(), ExecError> {
        let batch = batch.compact();
        if batch.num_rows == 0 {
            return self.state.lock().check_live();
        }
        if self.spilled.load(Ordering::Acquire) {
            return self.write_spilled_batch(batch, None);
        }
        // Visiting nested dictionary buffers can be expensive. Collect their unique sizes
        // outside the lock; only publication and deduplication across batches must serialize.
        let mut allocations = Vec::new();
        batch.visit_allocations(|id, bytes| allocations.push((id, bytes)));
        allocations.sort_unstable_by_key(|entry| entry.0);
        allocations.dedup_by_key(|entry| entry.0);
        let mut guard = self.state.lock();
        match &mut *guard {
            CollectorState::Failed(error) => return Err(exn::Exn::new(error.clone())),
            CollectorState::Spilled => {
                drop(guard);
                return self.write_spilled_batch(batch, None);
            }
            CollectorState::InMemory {
                batches,
                seen_allocs,
                reservation,
            } => {
                let mut bytes = std::mem::size_of::<RowVector>().saturating_add(
                    batch
                        .columns
                        .capacity()
                        .saturating_mul(std::mem::size_of::<Arc<Vector>>()),
                );
                allocations.retain(|(id, _)| !seen_allocs.contains(id));
                for (_, size) in &allocations {
                    bytes = bytes.saturating_add(*size);
                }
                match reservation.try_grow(bytes) {
                    Ok(()) => {
                        seen_allocs.extend(allocations.into_iter().map(|(id, _)| id));
                        batches.push(batch);
                        return Ok(());
                    }
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {}
                    Err(err) => return Err(err),
                }
            }
        }
        drop(guard);
        self.spill_buffered(None)?;
        self.write_spilled_batch(batch, None)
    }

    /// Move the retained build input to its existing partition writers. Wait for any
    /// concurrent transition to finish releasing its input reservations.
    fn spill_buffered(&self, mut work: Option<&mut SpillWork>) -> exn::Result<usize, ExecError> {
        let _drain = self.drain.lock();
        let mut guard = self.state.lock();
        guard.check_live()?;
        let CollectorState::InMemory {
            batches,
            reservation,
            ..
        } = std::mem::replace(&mut *guard, CollectorState::Spilled)
        else {
            return Ok(0);
        };
        self.spilled.store(true, Ordering::Release);
        drop(guard);
        let freed = reservation.releasable_charge();
        for batch in batches {
            self.write_spilled_batch(batch, work.as_deref_mut())?;
        }
        drop(reservation);
        Ok(freed)
    }

    pub(crate) fn into_outcome(self) -> exn::Result<GraceBuildOutcome, ExecError> {
        match self.state.into_inner() {
            CollectorState::Failed(error) => Err(exn::Exn::new(error)),
            CollectorState::InMemory {
                batches,
                reservation,
                ..
            } => Ok(GraceBuildOutcome::InMemory {
                batches,
                writers: Box::new(self.writers),
                reservation,
            }),
            CollectorState::Spilled => Ok(GraceBuildOutcome::Spilled(self.writers.finish()?)),
        }
    }
}

/// The sealed build and probe partitions form a source. A driver opens its
/// partition only after its downstream operators and sink are ready for rows.
pub(crate) struct GraceSource {
    pub(crate) partitions: Vec<JoinPartition>,
    pub(crate) join_type: JoinType,
    pub(crate) probe_schema: Arc<Schema>,
    pub(crate) build_schema: Arc<Schema>,
    pub(crate) output_schema: Arc<Schema>,
    pub(crate) probe_keys: Vec<Expr>,
    pub(crate) build_keys: Vec<Expr>,
    pub(crate) null_equals_null: Vec<bool>,
    pub(crate) residual_filter: Option<Expr>,
    pub(crate) output_projection: Option<(Vec<usize>, Vec<usize>)>,
    pub(crate) metrics: Arc<OperatorMetrics>,
    pub(crate) spill_runtime: Arc<dyn SpillRuntime>,
}

pub(crate) type JoinPartition = (
    Option<Box<dyn SpillFileReader>>,
    Option<Box<dyn SpillFileReader>>,
);

impl GraceSource {
    pub(crate) fn drivers(&self, max: usize, pool: Option<&MemoryPool>) -> usize {
        let headroom = pool.map_or(usize::MAX, MemoryPool::available_bytes);
        let largest = self
            .partitions
            .iter()
            .try_fold(0, |peak, (build, probe)| {
                let build = build
                    .as_ref()
                    .map_or(Some(0), |r| spill_working_bytes(r.as_ref(), 3))?;
                let probe = probe
                    .as_ref()
                    .map_or(Some(0), |r| spill_decode_scratch(r.as_ref()))?;
                Some(peak.max(build.saturating_add(probe)))
            })
            .unwrap_or(usize::MAX);
        (headroom / largest.max(1))
            .min(self.partitions.len())
            .clamp(1, max.max(1))
    }

    pub(crate) fn push_partition(
        &self,
        (build, probe): JoinPartition,
        ctx: &crate::engine::ExecutionContext<'_>,
        parallel: bool,
        emit: &mut Emit<'_>,
    ) -> exn::Result<Option<JoinPartition>, ExecError> {
        let params = GraceJoinParams {
            plan: self,
            batch_size: ctx.config.batch_size,
            drivers: if parallel { 1 } else { ctx.config.num_drivers },
            memory_pool: ctx.memory_pool.clone(),
            cancelled: ctx.cancelled.or(ctx.shared_cancelled.as_deref()),
            parent_cancelled: ctx.parent_cancelled,
        };
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        execute_single_partition(build, probe, 0, parallel, &params, emit)
    }
}

type Emit<'a> = dyn FnMut(RowVector) -> exn::Result<(), ExecError> + 'a;

struct GraceJoinParams<'a> {
    plan: &'a GraceSource,
    batch_size: usize,
    drivers: usize,
    memory_pool: Option<Arc<MemoryPool>>,
    cancelled: Option<&'a AtomicBool>,
    parent_cancelled: Option<&'a AtomicBool>,
}
impl std::ops::Deref for GraceJoinParams<'_> {
    type Target = GraceSource;
    fn deref(&self) -> &GraceSource {
        self.plan
    }
}

impl GraceJoinParams<'_> {
    fn read_batches(
        &self,
        reader: &dyn SpillFileReader,
        start: usize,
        mut visit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        for idx in start..reader.num_batches() {
            check_cancelled(self.cancelled, self.parent_cancelled)?;
            visit(reader.read_batch(idx).map_err(ExecError::from_io)?)?;
        }
        Ok(())
    }

    fn probe_partition(
        &self,
        table: &HashJoinTable,
        reader: Box<dyn SpillFileReader>,
        out: &mut Emit<'_>,
    ) -> exn::Result<(), ExecError> {
        let spec = ProbeSpec {
            probe_keys: &self.probe_keys,
            residual_filter: self.residual_filter.as_ref(),
            output_schema: &self.output_schema,
            output_projection: self.output_projection.as_ref(),
            batch_size: self.batch_size,
        };
        let mut scratch = JoinProbeScratch::default();
        self.read_batches(reader.as_ref(), 0, |batch| {
            table.probe_with_scratch(&batch, &spec, &mut scratch, &mut *out)
        })?;
        drop(reader);
        self.emit_unmatched(table, out)
    }

    fn emit_unmatched(
        &self,
        table: &HashJoinTable,
        out: &mut Emit<'_>,
    ) -> exn::Result<(), ExecError> {
        table.for_each_unmatched_right(
            &self.probe_schema,
            &self.output_schema,
            self.output_projection.as_ref(),
            self.batch_size,
            || check_cancelled(self.cancelled, self.parent_cancelled),
            out,
        )
    }
}

fn emit_unmatched_build_only(
    build_reader: Box<dyn SpillFileReader>,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let t0 = Instant::now();
    params.read_batches(build_reader.as_ref(), 0, |build_batch| {
        let n = build_batch.num_rows;
        if n == 0 {
            return Ok(());
        }
        let combined = projected_batch(
            &params.output_schema,
            n,
            params.output_projection.as_ref(),
            params.probe_schema.len(),
            Some(build_batch.columns.len()),
            |i| {
                Arc::new(Vector::new_null(
                    params.probe_schema.field(i).data_type.clone(),
                    n,
                ))
            },
            |i| Arc::clone(&build_batch.columns[i]),
        )?;
        params.metrics.add_rows_in(n as u64);
        params.metrics.add_rows_out(n as u64);
        params.metrics.add_batches_out(1);
        out_batches(combined)
    })?;
    params.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(())
}

fn execute_single_partition(
    build_opt: Option<Box<dyn SpillFileReader>>,
    probe_opt: Option<Box<dyn SpillFileReader>>,
    depth: u8,
    parallel: bool,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<Option<JoinPartition>, ExecError> {
    let right_output_indices = if params.residual_filter.is_none() {
        if matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
            Some(&[][..])
        } else {
            params.output_projection.as_ref().map(|(_, r)| r.as_slice())
        }
    } else {
        None
    };

    // Each driver owns at most one live reader decode while probing its table.
    let mut decode = MemoryReservation::new(params.memory_pool.clone(), "GraceJoinDecode");
    if parallel {
        let scratch = [build_opt.as_deref(), probe_opt.as_deref()]
            .into_iter()
            .flatten()
            .filter_map(spill_decode_scratch)
            .max()
            .unwrap_or(0);
        if decode.try_grow(scratch).is_err() {
            return Ok(Some((build_opt, probe_opt)));
        }
    }
    match (build_opt, probe_opt) {
        (None, None) => Ok(None),
        (None, Some(probe_reader)) => {
            if !matches!(
                params.join_type,
                JoinType::Left | JoinType::Full | JoinType::LeftAnti
            ) {
                return Ok(None);
            }
            let empty_table = HashJoinTable::build_with_drivers_and_pool(
                Vec::new(),
                Arc::clone(&params.build_schema),
                &params.build_keys,
                params.join_type,
                right_output_indices,
                Arc::clone(&params.metrics),
                1,
                None,
                &params.null_equals_null,
            )?;
            drop(decode);
            params.probe_partition(&empty_table, probe_reader, out_batches)?;
            Ok(None)
        }
        (Some(build_reader), None) => {
            drop(decode);
            if matches!(params.join_type, JoinType::Right | JoinType::Full) {
                emit_unmatched_build_only(build_reader, params, out_batches)?;
            }
            Ok(None)
        }
        (Some(build_reader), Some(probe_reader)) => {
            let mut part_build = Vec::new();
            let mut load_res =
                MemoryReservation::new(params.memory_pool.clone(), "GraceJoinLoadPartition");
            let mut overflow_next_idx: Option<usize> = None;

            let num_build_batches = build_reader.num_batches();
            for idx in 0..num_build_batches {
                check_cancelled(params.cancelled, params.parent_cancelled)?;
                let batch = build_reader.read_batch(idx).map_err(ExecError::from_io)?;
                if batch.num_rows == 0 {
                    continue;
                }
                let bytes = batch.approx_memory_bytes();
                match load_res.try_grow(bytes) {
                    Ok(()) => part_build.push(batch),
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                        part_build.push(batch);
                        overflow_next_idx = Some(idx + 1);
                        break;
                    }
                    Err(err) => return Err(err),
                }
            }
            let table = if overflow_next_idx.is_none() {
                match HashJoinTable::build_with_input_charge(
                    std::mem::take(&mut part_build),
                    Arc::clone(&params.build_schema),
                    &params.build_keys,
                    params.join_type,
                    right_output_indices,
                    Arc::clone(&params.metrics),
                    params.drivers,
                    params.memory_pool.clone(),
                    Some(&mut load_res),
                    &params.null_equals_null,
                ) {
                    Ok(table) => Some(table),
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                        // The build consumed the buffered batches, so repartitioning
                        // replays the whole partition from its spill file.
                        overflow_next_idx = Some(0);
                        None
                    }
                    Err(err) => return Err(err),
                }
            } else {
                None
            };
            drop(decode);
            let Some(table) = table else {
                if parallel {
                    return Ok(Some((Some(build_reader), Some(probe_reader))));
                }
                let remaining = overflow_next_idx.map(|next| (build_reader, next));
                repartition_partition(
                    part_build,
                    remaining,
                    probe_reader,
                    depth,
                    params,
                    out_batches,
                    load_res,
                )?;
                return Ok(None);
            };
            drop(load_res);
            drop(build_reader);
            params.probe_partition(&table, probe_reader, out_batches)?;
            Ok(None)
        }
    }
}

fn repartition_partition(
    buffered_build: Vec<RowVector>,
    remaining_build: Option<(Box<dyn SpillFileReader>, usize)>,
    probe_reader: Box<dyn SpillFileReader>,
    depth: u8,
    params: &GraceJoinParams<'_>,
    out_batches: &mut Emit<'_>,
    input_charge: MemoryReservation,
) -> exn::Result<(), ExecError> {
    let next_depth = depth + 1;
    let seed = next_depth as u64;
    let observed = crate::memory_pool::estimate_batches_bytes(&buffered_build);
    let parts = spill_partitions(observed, params.memory_pool.as_deref());
    let writers = |label, keys: &[Expr]| {
        GracePartitionWriters::new(
            label,
            keys.to_vec(),
            Arc::clone(&params.spill_runtime),
            Arc::clone(&params.metrics),
            seed,
            parts,
        )
    };
    let sub_build = writers("grace_build", &params.build_keys);
    let sub_probe = writers("grace_probe", &params.probe_keys);

    for batch in buffered_build {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        sub_build.write_batch(batch)?;
    }
    drop(input_charge);
    if let Some((reader, start_idx)) = remaining_build {
        params.read_batches(reader.as_ref(), start_idx, |batch| {
            sub_build.write_batch(batch)
        })?;
    }
    params.read_batches(probe_reader.as_ref(), 0, |batch| {
        sub_probe.write_batch(batch)
    })?;
    drop(probe_reader);

    let build_readers = sub_build.finish()?;
    let probe_readers = sub_probe.finish()?;
    let no_progress = build_readers.iter().flatten().count() <= 1 || next_depth >= MAX_SPILL_DEPTH;
    for (b_opt, p_opt) in build_readers.into_iter().zip(probe_readers) {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        match (b_opt, p_opt) {
            (Some(build), Some(probe)) if no_progress => {
                chunked_join(&*build, &*probe, params, out_batches)?
            }
            (b, p) => {
                execute_single_partition(b, p, next_depth, false, params, out_batches)?;
            }
        }
    }
    Ok(())
}

/// Replay one probe frame at a time against each bounded build chunk. Probe
/// matches survive between passes in a one-bit-per-row spill stream. Right-side
/// matches live only as long as the current build table.
fn chunked_join(
    build: &dyn SpillFileReader,
    probe: &dyn SpillFileReader,
    params: &GraceJoinParams<'_>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_vector::Bitmap;
    use goose_vector::FlatVector;
    let left_only = matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
    let track = left_only || matches!(params.join_type, JoinType::Left | JoinType::Full);
    // A right semi join marks build rows of the current chunk and emits them before the next.
    let kind = if left_only {
        JoinType::LeftSemi
    } else if matches!(params.join_type, JoinType::Right | JoinType::Full) {
        JoinType::Right
    } else if params.join_type == JoinType::RightSemi {
        JoinType::RightSemi
    } else {
        JoinType::Inner
    };
    let probe_width = params.probe_schema.len();
    let mut tagged = (*params.probe_schema).clone();
    let mut row_name = String::from("probe row");
    while (tagged.fields.iter())
        .chain(&params.build_schema.fields)
        .any(|f| f.name == row_name)
    {
        row_name.push('_');
    }
    tagged
        .fields
        .push(Field::new(row_name, DataType::Int64, false).with_id(goose_ir::next_column_id()));
    let tagged = Arc::new(tagged);
    let joined = if left_only {
        tagged.clone()
    } else {
        Arc::new(tagged.merge(&params.build_schema))
    };
    let flag_schema = Arc::new(Schema::new(vec![Field::new(
        "matched",
        DataType::Boolean,
        false,
    )]));
    let mut flags: Option<Box<dyn SpillFileReader>> = None;
    let mut built = false;
    for bi in 0..build.num_batches() {
        let batch = build.read_batch(bi).map_err(ExecError::from_io)?;
        let mut at = 0;
        let mut chunk = batch.num_rows;
        while at < batch.num_rows {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let len = chunk.min(batch.num_rows - at);
            let piece = if len == batch.num_rows {
                batch.clone()
            } else {
                batch.take(&(at as u32..(at + len) as u32).collect::<Vec<_>>())
            };
            let table = match HashJoinTable::build_with_drivers_and_pool(
                vec![piece],
                params.build_schema.clone(),
                &params.build_keys,
                kind,
                None,
                params.metrics.clone(),
                1,
                params.memory_pool.clone(),
                &params.null_equals_null,
            ) {
                Ok(table) => table,
                Err(e) if e.code == ErrorCode::MemoryLimitExceeded && len > 1 => {
                    chunk = len.div_ceil(2);
                    continue;
                }
                Err(e) => return Err(e),
            };
            at += len;
            let last = bi + 1 == build.num_batches() && at == batch.num_rows;
            let mut next = if track && !last {
                params.metrics.add_spill_files(1);
                Some(
                    params
                        .spill_runtime
                        .create_spill_file("grace_probe_matches")
                        .map_err(ExecError::from_io)?,
                )
            } else {
                None
            };
            let mut scratch = JoinProbeScratch::default();
            for pi in 0..probe.num_batches() {
                check_cancelled(params.cancelled, params.parent_cancelled)?;
                let p = probe.read_batch(pi).map_err(ExecError::from_io)?;
                let n = p.num_rows;
                let mut matches = if let Some(previous) = &flags {
                    let stored = previous.read_batch(pi).map_err(ExecError::from_io)?;
                    let FlatVector::Boolean { values, .. } = stored.column(0).to_flat() else {
                        unreachable!()
                    };
                    (0..n).map(|i| values.is_set(i)).collect::<Vec<_>>()
                } else {
                    vec![false; if track { n } else { 0 }]
                };
                let mut cols = p.columns.clone();
                cols.push(Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: goose_vector::AlignedBuffer::from((0..n as i64).collect::<Vec<_>>()),
                    nulls: None,
                })));
                let tagged_batch = RowVector::new_with_rows(tagged.clone(), cols, n)
                    .map_err(ExecError::from_vector)?;
                let spec = ProbeSpec {
                    probe_keys: &params.probe_keys,
                    residual_filter: params.residual_filter.as_ref(),
                    output_schema: &joined,
                    output_projection: None,
                    batch_size: params.batch_size,
                };
                table.probe_with_scratch(&tagged_batch, &spec, &mut scratch, |result| {
                    if track {
                        // A semi chunk returns its whole probe batch with only the
                        // matched rows selected, so only active rows record a match.
                        for r in result.active_indices() {
                            let ScalarValue::Int64(index) =
                                result.column(probe_width).get_scalar(r)
                            else {
                                unreachable!()
                            };
                            matches[index as usize] = true;
                        }
                    }
                    if !left_only {
                        out(projected_batch(
                            &params.output_schema,
                            result.num_rows,
                            params.output_projection.as_ref(),
                            probe_width,
                            Some(params.build_schema.len()),
                            |i| result.columns[i].clone(),
                            |i| result.columns[probe_width + 1 + i].clone(),
                        )?)?;
                    }
                    Ok(())
                })?;
                if let Some(writer) = next.as_mut() {
                    let bits = Vector::Flat(FlatVector::Boolean {
                        values: Bitmap::from_bools(&matches),
                        len: n,
                        nulls: None,
                    });
                    let b = RowVector::new(flag_schema.clone(), vec![Arc::new(bits)])
                        .map_err(ExecError::from_vector)?;
                    params
                        .metrics
                        .add_spilled_bytes(writer.write_batch(&b).map_err(ExecError::from_io)?);
                } else if track {
                    emit_probe_outcome(&p, &matches, params, out)?;
                }
            }
            flags = next
                .map(|w| w.finish().map_err(ExecError::from_io))
                .transpose()?;
            built = true;
            params.emit_unmatched(&table, out)?;
        }
    }
    // Trailing empty build batches leave the last chunk's flags pending, and an
    // empty build never probes at all; settle every probe row either way.
    if track && (flags.is_some() || !built) {
        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?;
            let matches = match &flags {
                Some(previous) => {
                    let stored = previous.read_batch(pi).map_err(ExecError::from_io)?;
                    let FlatVector::Boolean { values, .. } = stored.column(0).to_flat() else {
                        unreachable!()
                    };
                    (0..p.num_rows).map(|i| values.is_set(i)).collect()
                }
                None => vec![false; p.num_rows],
            };
            emit_probe_outcome(&p, &matches, params, out)?;
        }
    }
    Ok(())
}

/// Emits the probe rows whose final match state selects them: matched rows for a
/// semi join, unmatched rows (padded with NULL build columns) otherwise.
fn emit_probe_outcome(
    p: &RowVector,
    matches: &[bool],
    params: &GraceJoinParams<'_>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let left_only = matches!(params.join_type, JoinType::LeftSemi | JoinType::LeftAnti);
    let rows: Vec<_> = matches
        .iter()
        .enumerate()
        .filter(|(_, m)| **m == (params.join_type == JoinType::LeftSemi))
        .map(|(i, _)| i as u32)
        .collect();
    if rows.is_empty() {
        return Ok(());
    }
    let selected = p.take(&rows);
    out(projected_batch(
        &params.output_schema,
        rows.len(),
        params.output_projection.as_ref(),
        params.probe_schema.len(),
        (!left_only).then_some(params.build_schema.len()),
        |i| selected.columns[i].clone(),
        |i| {
            Arc::new(Vector::new_null(
                params.build_schema.field(i).data_type.clone(),
                rows.len(),
            ))
        },
    )?)
}

#[cfg(test)]
mod arbitration_tests {
    use goose_ir::ScalarValue;

    use super::*;
    use crate::spill_arbiter::SpillConsumer;

    #[test]
    fn grace_rejects_publication_and_new_input_after_partial_spill_failure() {
        for cancel in [false, true] {
            let pool = MemoryPool::new(16 << 20);
            let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
            let collector = Arc::new(GraceBuildCollector::new(
                vec![goose_ir::col("k")],
                runtime.clone(),
                OperatorMetrics::new_arc(),
                Some(pool.clone()),
                1,
                1,
            ));
            let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
            let make = |key| {
                RowVector::new(
                    schema.clone(),
                    vec![Arc::new(Vector::new_constant(ScalarValue::Int64(key), 128))],
                )
                .unwrap()
            };
            collector.ingest_batch(make(1)).unwrap();
            collector.ingest_batch(make(2)).unwrap();
            let writing = std::sync::Barrier::new(2);
            let resume = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let worker = scope.spawn(|| {
                    let check = || {
                        writing.wait();
                        resume.wait();
                        if cancel {
                            exn::bail!(ExecError::cancelled("cancelled during eviction"))
                        }
                        Ok(())
                    };
                    // A zero-byte budget injects an error after the first real write.
                    let mut work = SpillWork::new(if cancel { u64::MAX } else { 0 }, &check);
                    collector.spill(&mut work).unwrap_err().code
                });
                writing.wait();
                // The forced write is paused with its partition locked. A batch for a
                // different writer must complete before the failing write resumes.
                let partition = |key| {
                    partition_batch_by_exprs(
                        &make(key),
                        &collector.writers.key_exprs,
                        collector.writers.seed,
                        &mut vec![],
                        None,
                        collector.writers.writers.len(),
                    )
                    .unwrap()
                    .iter()
                    .position(|bucket| !bucket.is_empty())
                    .unwrap()
                };
                let first = partition(1);
                let other = (3..1024).find(|&k| partition(k) != first).unwrap();
                let ingested = collector.ingest_batch(make(other));
                resume.wait();
                ingested.unwrap();
                let expected = if cancel {
                    ErrorCode::Cancelled
                } else {
                    ErrorCode::MemoryLimitExceeded
                };
                assert_eq!(worker.join().unwrap(), expected);
                let mut work = SpillWork::new(u64::MAX, &|| Ok(()));
                assert_eq!(collector.spill(&mut work).unwrap_err().code, expected);
                assert_eq!(collector.ingest_batch(make(4)).unwrap_err().code, expected);
            });
            let result = Arc::into_inner(collector).unwrap().into_outcome();
            assert!(result.is_err());
            assert!(runtime.bytes_spilled() > 0);
        }
    }

    #[test]
    fn grace_evicts_unique_input_preserving_shared_columns_and_all_rows() {
        let pool = MemoryPool::new(32 << 20);
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let collector = Arc::new(GraceBuildCollector::new(
            vec![goose_ir::col("k")],
            runtime.clone(),
            OperatorMetrics::new_arc(),
            Some(pool.clone()),
            1,
            1,
        ));
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let batch_rows = 32768;
        let keys: Vec<_> = (0..batch_rows).map(ScalarValue::Int64).collect();
        let new_batch = || {
            RowVector::new(
                schema.clone(),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, &keys).unwrap(),
                )],
            )
            .unwrap()
        };
        let outside = new_batch();
        collector.ingest_batch(outside.clone()).unwrap();
        assert!(collector.reclaimable_bytes() < 1024);
        for _ in 0..12 {
            collector.ingest_batch(new_batch()).unwrap();
        }
        assert!(collector.reclaimable_bytes() >= (12 * batch_rows * 8) as usize);
        let registration = pool.spill_arbiter.register(&collector);
        let needed = pool.available_bytes() + 1;
        pool.spill_arbiter
            .retry(
                || {
                    let mut lease = MemoryReservation::new(Some(pool.clone()), "Replay");
                    lease.try_grow(needed)
                },
                || Ok(()),
            )
            .unwrap();
        drop(registration);
        let GraceBuildOutcome::Spilled(parts) =
            Arc::into_inner(collector).unwrap().into_outcome().unwrap()
        else {
            panic!("pressure must spill the real collector")
        };
        let mut counts = vec![0; batch_rows as usize];
        for reader in parts.into_iter().flatten() {
            for index in 0..reader.num_batches() {
                let batch = reader.read_batch(index).unwrap();
                for row in 0..batch.active_rows() {
                    let ScalarValue::Int64(key) = batch.column(0).get_scalar(row) else {
                        panic!("expected integer key")
                    };
                    counts[key as usize] += 1;
                }
            }
        }
        assert!(counts.into_iter().all(|occurrences| occurrences == 13));
        assert_eq!(outside.get_row(17), [ScalarValue::Int64(17)]);
    }
}
