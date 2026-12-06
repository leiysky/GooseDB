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

use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::hash::TableSet;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::hash_vector;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::adaptive::scatter_partition_rows;
use super::adaptive::AdaptiveState;
use super::adaptive::DriverAggState;
use super::adaptive::TARGET_LOCAL_L2_BYTES;
use super::filtered;
use super::packed;
use super::rollup;
use super::shared;
use super::slot::AggSlot;
use super::slot::AggSpec;
use super::slot::ColumnarAccs;
use super::slot::HashAggMode;
use super::table::KeyColReader;
use super::table::ResolvedKeyVec;
use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::partition_batch;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

fn key_entry_bytes(dt: &DataType) -> usize {
    match dt {
        DataType::Null => 0,
        DataType::Int8
        | DataType::Int16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => 8,
        DataType::Boolean => 1,
        DataType::Int32 | DataType::Date32 | DataType::Float32 => 4,
        DataType::Int64 | DataType::TimestampMicros | DataType::Float64 => 8,
        DataType::Decimal(..) => 16,
        DataType::Utf8 | DataType::Binary => 32,
        DataType::Variant => 48,
    }
}

fn agg_entry_bytes(spec: &AggSpec) -> usize {
    if spec.distinct {
        return 64;
    }
    match spec.func {
        AggFunc::Count => 8,
        AggFunc::Sum if spec.wide_decimal_sum => 40,
        AggFunc::Sum => match spec.output_type {
            DataType::Decimal(..) => 17,
            _ => 9,
        },
        AggFunc::Avg if matches!(spec.input_type, DataType::Decimal(..)) => 40,
        AggFunc::Avg => 16,
        AggFunc::StddevSamp => 24,
        AggFunc::Min | AggFunc::Max => key_entry_bytes(&spec.output_type).max(8) + 1,
        AggFunc::ApproxCountDistinct => 1 << spec.hll_precision(),
        _ => 64,
    }
}

pub(super) fn est_agg_entry_bytes(key_types: &[DataType], agg_specs: &[AggSpec]) -> usize {
    // 16 bytes base accounts for open-addressing slot (~6 B at 0.7 load) + stored 8 B hash.
    let keys: usize = key_types.iter().map(key_entry_bytes).sum();
    let accs: usize = agg_specs.iter().map(agg_entry_bytes).sum();
    16usize.saturating_add(keys).saturating_add(accs)
}

pub(super) fn compute_local_spill_threshold(entry_bytes: usize) -> usize {
    (TARGET_LOCAL_L2_BYTES / entry_bytes.max(16)).clamp(1_024, 16_384)
}

fn stage_col_cost_bytes(dt: &DataType) -> usize {
    match dt {
        DataType::Null => 0,
        DataType::Int8
        | DataType::Int16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => 8,
        DataType::Boolean => 1,
        DataType::Int32 | DataType::Date32 | DataType::Float32 => 4,
        DataType::Int64 | DataType::TimestampMicros | DataType::Float64 => 8,
        DataType::Decimal(..) => 16,
        // Account for 16 B StringView plus slab resolution / out-of-line comparison cost.
        DataType::Utf8 | DataType::Binary => 48,
        DataType::Variant => 64,
    }
}

fn est_radix_stage_row_bytes(key_types: &[DataType], arg_types: &[Option<DataType>]) -> usize {
    let store_hashes = !matches!(key_types, [dt] if super::table::integral_group_key(dt));
    let keys: usize = key_types.iter().map(stage_col_cost_bytes).sum();
    let args: usize = arg_types.iter().flatten().map(stage_col_cost_bytes).sum();
    keys.saturating_add(args)
        .saturating_add(if store_hashes { 8 } else { 0 })
}

/// Decides between lock-free radix staging (`true`) and per-driver partitioned pre-aggregation
/// (`false`) by comparing per-input-row extra memory traffic:
/// - `Radix` writes and re-reads each raw input row through staging buffers (`2 * stage_row_bytes`)
///   before probing a single L2-resident partition table.
/// - `Partitioned` inserts `u` partial groups per input row into per-driver tables (`u *
///   (entry_bytes + 64)` including cache-line probe misses) and merges the `(D - 1) / D` peer
///   copies in Phase 2 (`((D - 1) / D) * u * (2 * entry_bytes + 64)`).
pub(super) fn should_use_radix_scatter(
    groups: usize,
    rows_seen: usize,
    stage_row_bytes: usize,
    entry_bytes: usize,
    num_drivers: usize,
) -> bool {
    if num_drivers <= 1 || rows_seen == 0 {
        return false;
    }
    let u = (groups as f64) / (rows_seen as f64);
    let entry = entry_bytes.max(16) as f64;
    let peer_frac = (num_drivers - 1) as f64 / (num_drivers as f64);
    let partitioned_extra = u * ((entry + 64.0) + peer_frac * (2.0 * entry + 64.0));
    let radix_extra = (stage_row_bytes.max(8) as f64) * 2.0;
    partitioned_extra >= radix_extra
}

enum IngestValues {
    Final(Vec<Arc<Vector>>),
    Raw(Vec<filtered::Argument>),
}

impl IngestValues {
    fn update_accs(
        &self,
        accs: &mut ColumnarAccs,
        gids: &[u32],
        rows: &[usize],
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Final(partials) => accs.merge_partials(gids, rows, partials),
            Self::Raw(args) => {
                filtered::update(accs, gids.len(), Some(gids), rows, args);
                Ok(())
            }
        }
    }
}

/// Shared coordinator for adaptive morsel-driven local & partitioned HashAggregation.
#[derive(Clone)]
pub struct HashAggExec {
    memory_pool: Option<Arc<crate::memory_pool::MemoryPool>>,
    use_radix: bool,
    keep_radix_for_spill: bool,
    radix_partitions: usize,
    radix_drivers: usize,
    radix_stage_row_bytes: usize,
    radix_arg_types: Vec<Option<DataType>>,
    local_spill_threshold: usize,
    pub(super) est_entry_bytes: usize,
    pub group_exprs: Vec<Expr>,
    pub(crate) positional_groups: bool,
    pub agg_specs: Arc<Vec<AggSpec>>,
    prepared_args: Option<filtered::PreparedArguments>,
    pub mode: HashAggMode,
    pub output_schema: Arc<Schema>,
    pub num_partitions: usize,
    pub key_types: Vec<DataType>,
    pub metrics: Arc<OperatorMetrics>,
}

impl HashAggExec {
    pub(crate) fn rewrite_inputs(&mut self, mut rewrite: impl FnMut(&mut Expr)) {
        self.group_exprs.iter_mut().for_each(&mut rewrite);
        for spec in Arc::make_mut(&mut self.agg_specs) {
            spec.arg_expr
                .iter_mut()
                .chain(&mut spec.extra_arg)
                .chain(&mut spec.filter_expr)
                .for_each(&mut rewrite);
            for order in Arc::make_mut(&mut spec.order_by) {
                rewrite(&mut order.expr);
            }
        }
        self.prepared_args =
            filtered::PreparedArguments::compile(&self.agg_specs, self.group_exprs.is_empty());
    }

    pub(crate) fn with_memory_pool(
        mut self,
        pool: Option<&Arc<crate::memory_pool::MemoryPool>>,
    ) -> Self {
        self.memory_pool = pool.filter(|p| p.limit_bytes() < usize::MAX).cloned();
        self
    }

    pub(super) fn memory_limit(&self) -> Option<usize> {
        self.memory_pool.as_ref().map(|pool| pool.limit_bytes())
    }

    pub(super) fn check_payloads(
        &self,
        columns: &[Arc<Vector>],
        batch: &RowVector,
        kind: &str,
    ) -> exn::Result<(), ExecError> {
        if let Some(limit) = self.memory_limit() {
            for column in columns {
                if let Some(bytes) = column
                    .oversized_payload(limit, batch.selection.as_ref())
                    .map_err(ExecError::from_vector)?
                {
                    exn::bail!(ExecError::memory_limit_exceeded(format!(
                        "HashAgg {kind} needs {bytes} bytes for one value, query limit is {limit} bytes"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Complete empty grouping sets after all morsels have been merged. Route
    /// potential defaults with the same vector hashing code as real group keys.
    pub(crate) fn append_missing_groups(
        &self,
        batches: BatchStream,
        out: &mut SpillableBatchBuffer,
        defaults: &[Vec<ScalarValue>],
        positions: &[usize],
        shard: Option<(usize, usize)>,
        virtual_buckets: Option<(usize, &[u16])>,
    ) -> exn::Result<(), ExecError> {
        if self.mode == HashAggMode::Partial {
            return Err(exn::Exn::new(ExecError::internal(
                "Partial aggregate cannot synthesize default groups",
            )));
        }
        let (worker, n) = shard.unwrap_or((0, 1));
        let width = self.group_exprs.len();
        if width == 0
            || self.output_schema.len() != width + self.agg_specs.len()
            || defaults.iter().any(|key| key.len() != width)
        {
            return Err(exn::Exn::new(ExecError::invalid_sql(
                "Invalid aggregate default grouping width",
            )));
        }
        let schema = Arc::new(Schema::new(self.output_schema.fields[..width].to_vec()));
        let cols = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let values = defaults
                    .iter()
                    .map(|key| key[i].clone())
                    .collect::<Vec<_>>();
                Ok(Arc::new(
                    Vector::from_scalars(&f.data_type, &values).map_err(ExecError::from_vector)?,
                ))
            })
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let keys = RowVector::new_with_rows(schema.clone(), cols, defaults.len())
            .map_err(ExecError::from_vector)?;
        let group_keys = schema
            .fields
            .iter()
            .map(goose_ir::col_ref)
            .collect::<Vec<_>>();
        let hash_keys = if positions.is_empty() {
            group_keys
        } else {
            positions
                .iter()
                .map(|&i| {
                    group_keys
                        .get(i)
                        .cloned()
                        .ok_or_else(|| ExecError::internal("Default group owner key out of range"))
                })
                .collect::<Result<_, _>>()?
        };
        let (num_buckets, is_owned): (usize, Box<dyn Fn(usize) -> bool + '_>) =
            if let Some((m, assigned)) = virtual_buckets {
                (m.max(1), Box::new(move |b| assigned.contains(&(b as u16))))
            } else {
                (n, Box::new(move |b| b == worker))
            };
        let by = Partitioning::Hash(hash_keys, num_buckets);
        let buckets = partition_batch(keys.clone(), &by, num_buckets, &AtomicUsize::new(0))?;
        let mut missing = TableSet::default();
        for (b, bucket_keys) in buckets {
            if is_owned(b) {
                for i in 0..bucket_keys.num_rows {
                    missing.insert(bucket_keys.get_row(i));
                }
            }
        }
        let null_prefix = defaults
            .iter()
            .all(|k| k[..width - 1].iter().all(ScalarValue::is_null));
        while let Some(batch) = batches.next_batch()? {
            if !missing.is_empty() {
                for row in 0..batch.num_rows {
                    if null_prefix && batch.columns[..width - 1].iter().any(|v| !v.is_null(row)) {
                        continue;
                    }
                    let key = batch.columns[..width]
                        .iter()
                        .map(|v| v.get_scalar(row))
                        .collect::<Vec<_>>();
                    missing.remove(&key);
                    if missing.is_empty() {
                        break;
                    }
                }
            }
            out.push(batch)?;
        }
        if missing.is_empty() {
            return Ok(());
        }
        let selected = (0..keys.num_rows)
            .filter(|&i| missing.contains(&keys.get_row(i)))
            .map(|i| i as u32)
            .collect::<Vec<_>>();
        let mut batch = keys.take(&selected);
        for spec in self.agg_specs.iter() {
            let value = AggSlot::new(spec).finalize(&spec.output_type)?;
            batch
                .columns
                .push(Arc::new(Vector::new_constant(value, selected.len())));
        }
        batch.schema = self.output_schema.clone();
        self.metrics.add_rows_out(batch.num_rows as u64);
        self.metrics.add_batches_out(1);
        out.push(batch)
    }

    pub fn new(
        group_exprs: Vec<Expr>,
        aggr_exprs: &[Expr],
        input_schema: &Schema,
        mode: HashAggMode,
        output_schema: Arc<Schema>,
        num_partitions: usize,
        metrics: Arc<OperatorMetrics>,
    ) -> exn::Result<Self, ExecError> {
        let key_types = group_exprs
            .iter()
            .map(|g| g.data_type(input_schema))
            .collect::<Result<Vec<_>, _>>()
            .map_err(ExecError::from)?;
        let agg_specs = if mode == HashAggMode::Final {
            let mut specs = Vec::with_capacity(aggr_exprs.len());
            let mut partial_col_idx = group_exprs.len();
            for (ai, a) in aggr_exprs.iter().enumerate() {
                let inner = match a {
                    Expr::Alias { expr, .. } => expr.as_ref(),
                    expression => expression,
                };
                let Expr::Aggregate {
                    func,
                    args,
                    distinct,
                    order_by,
                    ..
                } = inner
                else {
                    return Err(exn::Exn::new(ExecError::internal(format!(
                        "Expected Aggregate expr, got {a}"
                    ))));
                };
                if !func.valid_ordered_set(args, order_by) {
                    exn::bail!(ExecError::invalid_sql(format!(
                        "{func} requires a single WITHIN GROUP order key"
                    )));
                }
                let out_dt = output_schema
                    .fields
                    .get(group_exprs.len() + ai)
                    .map(|f| f.data_type.clone())
                    .unwrap_or(DataType::Float64);
                let in_dt = input_schema
                    .fields
                    .get(partial_col_idx)
                    .map(|f| f.data_type.clone())
                    .unwrap_or_else(|| out_dt.clone());
                let wide_decimal_sum = *func == AggFunc::Sum
                    && matches!(out_dt, DataType::Decimal(..))
                    && in_dt == DataType::Int64;
                if wide_decimal_sum
                    && !(input_schema
                        .fields
                        .get(partial_col_idx + 1)
                        .is_some_and(|f| f.data_type == out_dt)
                        && input_schema
                            .fields
                            .get(partial_col_idx + 2)
                            .is_some_and(|f| f.data_type == DataType::Decimal(38, 0)))
                {
                    return Err(exn::Exn::new(ExecError::invalid_sql(
                        "Invalid wide decimal SUM partial state",
                    )));
                }
                let extra_type = if order_by.is_empty() && func.partial_width() == 2 {
                    input_schema
                        .fields
                        .get(partial_col_idx + 1)
                        .map(|field| field.data_type.clone())
                        .ok_or_else(|| ExecError::invalid_sql("Missing aggregate partial state"))?
                } else {
                    DataType::Null
                };
                let extra_arg = if *func == AggFunc::PercentileDisc {
                    args.get(1).cloned()
                } else if *func == AggFunc::ApproxCountDistinct {
                    let error = args.get(1);
                    AggSpec::validate_approx_error(error)?;
                    error.cloned()
                } else {
                    None
                };
                let spec = AggSpec {
                    func: *func,
                    arg_expr: args.first().cloned(),
                    extra_arg,
                    extra_type,
                    filter_expr: None,
                    order_by: order_by.clone().into(),
                    distinct: *distinct,
                    wide_decimal_sum,
                    input_type: if wide_decimal_sum {
                        out_dt.clone()
                    } else {
                        in_dt
                    },
                    output_type: out_dt,
                    name: a.output_name(),
                };
                if spec.has_signed_sum_state()
                    && !(input_schema
                        .fields
                        .get(partial_col_idx)
                        .is_some_and(|f| f.data_type == DataType::Int64)
                        && input_schema
                            .fields
                            .get(partial_col_idx + 1)
                            .is_some_and(|f| f.data_type == DataType::Int64))
                {
                    exn::bail!(ExecError::invalid_sql("Invalid signed SUM partial state"));
                }
                partial_col_idx += spec.partial_col_count();
                specs.push(spec);
            }
            specs
        } else {
            aggr_exprs
                .iter()
                .map(|a| AggSpec::from_expr(a, input_schema))
                .collect::<Result<Vec<_>, _>>()?
        };
        let est_entry_bytes = est_agg_entry_bytes(&key_types, &agg_specs);
        let local_spill_threshold = compute_local_spill_threshold(est_entry_bytes);
        let agg_specs = Arc::new(agg_specs);
        let prepared_args = if mode == HashAggMode::Final {
            None
        } else {
            filtered::PreparedArguments::compile(&agg_specs, group_exprs.is_empty())
        };
        Ok(Self {
            memory_pool: None,
            use_radix: false,
            keep_radix_for_spill: false,
            radix_partitions: 0,
            radix_drivers: 1,
            radix_stage_row_bytes: 0,
            radix_arg_types: Vec::new(),
            local_spill_threshold,
            est_entry_bytes,
            positional_groups: false,
            group_exprs,
            agg_specs,
            prepared_args,
            mode,
            output_schema,
            num_partitions: num_partitions.max(1).next_power_of_two(),
            key_types,
            metrics,
        })
    }

    /// Returns true if this `HashAggMode::Final` operator can finalize incoming partial-aggregate
    /// batches 1:1 (bypassing hashing) when upstream uniqueness proves every row already belongs
    /// to a distinct final group.
    pub(crate) fn can_finalize_unique_partial(&self, input_schema: &Schema) -> bool {
        if self.mode != HashAggMode::Final || self.group_exprs.is_empty() {
            return false;
        }
        let num_keys = self.group_exprs.len();
        if self.output_schema.len() != num_keys + self.agg_specs.len() {
            return false;
        }
        for (i, g) in self.group_exprs.iter().enumerate() {
            let mut expr = g;
            while let Expr::Alias { expr: inner, .. } = expr {
                expr = inner;
            }
            let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = expr
            else {
                return false;
            };
            if input_schema.resolve_column(*id, qualifier.as_deref(), name) != Some(i) {
                return false;
            }
            if input_schema.field(i).data_type != self.output_schema.field(i).data_type {
                return false;
            }
        }
        let mut pos = num_keys;
        for (ai, spec) in self.agg_specs.iter().enumerate() {
            if spec.distinct
                || !(spec.func.uses_moments()
                    || matches!(
                        spec.func,
                        AggFunc::Count
                            | AggFunc::Sum
                            | AggFunc::Min
                            | AggFunc::Max
                            | AggFunc::Avg
                            | AggFunc::StddevSamp
                    ))
            {
                return false;
            }
            let width = spec.partial_col_count();
            if pos + width > input_schema.len() {
                return false;
            }
            let out_dt = &self.output_schema.field(num_keys + ai).data_type;
            if spec.output_type != *out_dt {
                return false;
            }
            if spec.func.uses_moments() {
                if input_schema.field(pos).data_type != DataType::Binary {
                    return false;
                }
            } else if width == 1 && input_schema.field(pos).data_type != *out_dt {
                return false;
            }
            pos += width;
        }
        pos == input_schema.len()
    }

    /// Finalizes one batch of already-uniquely-grouped partial aggregate states into the
    /// final output schema without building or probing a hash table.
    pub(crate) fn finalize_unique_partial_batch(
        &self,
        batch: &RowVector,
    ) -> exn::Result<RowVector, ExecError> {
        let compact;
        let src = if batch.selection.is_some() {
            compact = batch.compact();
            &compact
        } else {
            batch
        };
        let num_keys = self.group_exprs.len();
        let mut cols = Vec::with_capacity(self.output_schema.len());
        for col in src.columns.iter().take(num_keys) {
            cols.push(Arc::clone(col));
        }
        let mut pos = num_keys;
        for spec in self.agg_specs.iter() {
            let width = spec.partial_col_count();
            cols.push(rollup::final_column(spec, &src.columns[pos..pos + width])?);
            pos += width;
        }
        RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, src.num_rows)
            .map_err(ExecError::from_vector)
    }

    /// Enables lock-free two-phase radix-partitioned aggregation (256 partitions) for
    /// multi-driver in-memory runs whose arguments are ordinary (non-conditional, non-distinct).
    pub(crate) fn enable_shared_partitions(
        &mut self,
        input_schema: &Schema,
        num_drivers: usize,
        memory_limit_bytes: Option<usize>,
        spill_available: bool,
    ) {
        if num_drivers <= 1
            || self.group_exprs.is_empty()
            || !matches!(
                self.mode,
                HashAggMode::Single | HashAggMode::Partial | HashAggMode::Final
            )
        {
            return;
        }
        let final_stage = self.mode == HashAggMode::Final;
        if self.agg_specs.iter().any(|s| {
            !s.supports_radix_staging(final_stage)
                || (!final_stage
                    && (s.distinct || s.filter_expr.is_some() || s.conditional().is_some()))
        }) {
            return;
        }
        self.radix_arg_types = shared::compute_arg_types(
            &self.agg_specs,
            final_stage,
            input_schema,
            self.group_exprs.len(),
        );
        self.radix_stage_row_bytes =
            est_radix_stage_row_bytes(&self.key_types, &self.radix_arg_types);
        self.radix_drivers = num_drivers;
        self.radix_partitions = shared::compute_radix_partitions(
            num_drivers,
            self.radix_stage_row_bytes,
            memory_limit_bytes,
        );
        self.use_radix = true;
        self.keep_radix_for_spill = spill_available && self.memory_pool.is_some();
    }

    /// A materialized rollup level knows how many active rows it will ingest before
    /// its drivers choose their first bucket. Keep small levels in local tables.
    pub(super) fn size_rollup_partitions(&mut self, rows: usize, workers: usize) {
        if !self.use_radix {
            return;
        }
        let partitions = self.rollup_partition_count(rows, workers);
        self.radix_partitions = partitions;
        self.num_partitions = self.num_partitions.min(partitions);
        self.use_radix = partitions > 1;
    }

    fn rollup_partition_count(&self, rows: usize, workers: usize) -> usize {
        // A full partition amortizes scattering pieces and merging driver tables.
        const TARGET_ROWS: usize = 16_384;
        // Concurrent tables also need room for rehashing and output. Retain the
        // existing fanout ceiling, which accounts for the cost of bucket metadata.
        let rows_per_partition = self.memory_pool.as_ref().map_or(TARGET_ROWS, |pool| {
            let workspace = pool.available_bytes() / workers.max(1) / 2;
            (workspace / self.est_entry_bytes.max(self.radix_stage_row_bytes).max(1))
                .clamp(1, TARGET_ROWS)
        });
        rows.div_ceil(rows_per_partition)
            .clamp(1, self.radix_partitions)
            .next_power_of_two()
    }

    pub fn new_driver_state(&self) -> DriverAggState {
        if self.group_exprs.is_empty() {
            let mut accs = ColumnarAccs::new(Arc::clone(&self.agg_specs));
            accs.push_group();
            return DriverAggState::Global {
                accs,
                has_rows: false,
            };
        }
        if self.key_types.len() == 1 {
            match &self.key_types[0] {
                dt if super::table::integral_group_key(dt) => {
                    return DriverAggState::I64(AdaptiveState::new_local(
                        &self.key_types[0],
                        Arc::clone(&self.agg_specs),
                    ));
                }
                DataType::Utf8 => {
                    return DriverAggState::Utf8(AdaptiveState::new_local(
                        &(),
                        Arc::clone(&self.agg_specs),
                    ));
                }
                _ => {}
            }
        }
        DriverAggState::Row(AdaptiveState::new_local(
            &self.key_types,
            Arc::clone(&self.agg_specs),
        ))
    }

    /// DISTINCT and holistic aggregates replay input values when their accumulators exceed the
    /// budget.
    pub(crate) fn needs_raw_spill(&self) -> bool {
        self.mode == HashAggMode::Single
            && self
                .agg_specs
                .iter()
                .any(|s| s.func.is_holistic() || s.distinct)
    }

    pub(crate) fn can_streaming_partial_flush(&self) -> bool {
        self.mode == HashAggMode::Partial
            && self.agg_specs.iter().all(|spec| {
                !spec.distinct
                    && !spec.func.is_holistic()
                    && (spec.func != AggFunc::StddevSamp || spec.input_type.is_numeric())
            })
    }

    pub(crate) fn partial_accumulates_multiple_values(&self) -> bool {
        self.agg_specs.iter().any(|spec| {
            matches!(
                spec.func,
                AggFunc::StringAgg
                    | AggFunc::ArrayAgg
                    | AggFunc::ApproxCountDistinct
                    | AggFunc::Mode
                    | AggFunc::PercentileDisc
            )
        })
    }

    pub(crate) fn ingest_streaming_partial(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        retained: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        debug_assert!(!self.use_radix && self.can_streaming_partial_flush());
        // An over-budget input slice can be retried after discarding its table.
        self.ingest_batch_impl(state, batch, false, false, false, Some(retained))
    }

    pub(crate) fn can_spill(&self) -> bool {
        if self.needs_raw_spill() {
            return true;
        }
        if self.group_exprs.is_empty()
            || !matches!(
                self.mode,
                HashAggMode::Single | HashAggMode::Final | HashAggMode::Partial
            )
        {
            return false;
        }
        self.agg_specs.iter().all(|spec| {
            !spec.distinct && (spec.func != AggFunc::StddevSamp || spec.input_type.is_numeric())
        })
    }

    /// Schema of intermediate partial-state batches spilled to disk and re-ingested in Phase 2.
    pub(crate) fn partial_state_schema(&self) -> Arc<Schema> {
        let mut fields = Vec::with_capacity(self.key_types.len() + self.agg_specs.len() * 3);
        for (i, dt) in self.key_types.iter().enumerate() {
            fields.push(Field::new(format!("__g{i}"), dt.clone(), true));
        }
        for (ai, spec) in self.agg_specs.iter().enumerate() {
            fields.extend(spec.partial_fields(ai));
        }
        Arc::new(Schema::new(fields))
    }

    #[cfg(test)]
    pub(crate) fn ingest_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
    ) -> exn::Result<(), ExecError> {
        self.ingest_driver_batch(state, batch, None)
    }

    pub(crate) fn ingest_driver_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.ingest_batch_impl(
            state,
            batch,
            self.mode == HashAggMode::Final,
            true,
            true,
            retained,
        )
    }

    /// Ingests a spilled partial-state batch during Phase 2 without double-counting input metrics
    /// or promoting the single-partition hash table.
    pub(crate) fn ingest_partial_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.ingest_batch_impl(state, batch, true, false, false, retained)
    }

    fn ingest_i64(
        &self,
        adaptive: &mut AdaptiveState<super::table::I64KeyStore>,
        key_vec: &Vector,
        active_n: usize,
        active_indices: &[usize],
        num_rows: usize,
        values_in: &IngestValues,
    ) -> exn::Result<(), ExecError> {
        let flat_holder;
        let flat = match key_vec {
            Vector::Flat(f) => f,
            _ => {
                flat_holder = key_vec.to_flat();
                &flat_holder
            }
        };
        match adaptive {
            AdaptiveState::Local {
                table,
                gids_buf,
                rows_seen,
                ..
            } => {
                *rows_seen += active_n;
                table.probe_integer_batch(flat, None, active_indices, gids_buf);
                values_in.update_accs(&mut table.accs, gids_buf, active_indices)
            }
            AdaptiveState::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
            } => {
                hash_buf.resize(num_rows, 0);
                hash_vector(key_vec, hash_buf, false);
                scatter_partition_rows(
                    part_rows,
                    hash_buf,
                    active_indices,
                    num_rows,
                    flat.nulls(),
                    false,
                    self.num_partitions,
                );
                for ((table, gids), rows) in partitions.iter_mut().zip(part_gids).zip(part_rows) {
                    if !rows.is_empty() {
                        table.probe_integer_batch(flat, Some(hash_buf), rows, gids);
                        values_in.update_accs(&mut table.accs, gids, rows)?;
                    }
                }
                Ok(())
            }
        }
    }

    fn ingest_utf8(
        &self,
        adaptive: &mut AdaptiveState<super::table::Utf8KeyStore>,
        key_vec: &Vector,
        active_n: usize,
        active_indices: &[usize],
        num_rows: usize,
        values_in: &IngestValues,
    ) -> exn::Result<(), ExecError> {
        let large_slab_headroom = super::table::StringArena::headroom(self.memory_pool.as_deref());
        if let (
            Vector::Dictionary(dict),
            AdaptiveState::Local {
                table,
                hash_buf,
                gids_buf,
                rows_seen,
            },
        ) = (key_vec, &mut *adaptive)
        {
            let codes = dict.values.len();
            let same_dictionary = table
                .keys
                .dictionary
                .upgrade()
                .is_some_and(|previous| Arc::ptr_eq(&previous, &dict.values));
            if same_dictionary || codes < active_n {
                let owned;
                let flat = match dict.values.as_ref() {
                    Vector::Flat(flat) => flat,
                    other => {
                        owned = other.to_flat();
                        &owned
                    }
                };
                let FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                } = flat
                else {
                    unreachable!()
                };
                hash_buf.resize(codes * 2, 0);
                let (hashes, code_to_gid) = hash_buf.split_at_mut(codes);
                if !same_dictionary {
                    hash_vector(&dict.values, hashes, false);
                    code_to_gid.fill(u64::MAX);
                    table.keys.dictionary = Arc::downgrade(&dict.values);
                }
                let base = table
                    .keys
                    .arena
                    .prepare_shared_input(buffers, large_slab_headroom);
                let mut group = |row: usize| {
                    if dict.nulls.as_ref().is_some_and(|mask| !mask.is_set(row)) {
                        return table.find_or_insert_null();
                    }
                    let code = dict.indices[row] as usize;
                    if code_to_gid[code] == u64::MAX {
                        let gid = if nulls.as_ref().is_some_and(|mask| !mask.is_set(code)) {
                            table.find_or_insert_null()
                        } else {
                            table.find_or_insert_view_with_base(
                                views[code],
                                buffers,
                                base,
                                hashes[code],
                            )
                        };
                        code_to_gid[code] = u64::from(gid);
                    }
                    code_to_gid[code] as u32
                };
                gids_buf.clear();
                if active_indices.is_empty() {
                    gids_buf.extend((0..num_rows).map(&mut group));
                } else {
                    gids_buf.extend(active_indices.iter().copied().map(group));
                }
                *rows_seen += active_n;
                return values_in.update_accs(&mut table.accs, gids_buf, active_indices);
            }
        }
        let flat_holder;
        let flat = match key_vec {
            Vector::Flat(f) => f,
            _ => {
                flat_holder = key_vec.to_flat();
                &flat_holder
            }
        };
        let FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } = flat
        else {
            unreachable!()
        };
        let v_slice = views.as_slice();
        match adaptive {
            AdaptiveState::Local {
                table,
                hash_buf,
                gids_buf,
                rows_seen,
            } => {
                *rows_seen += active_n;
                if active_indices.is_empty()
                    && nulls.is_none()
                    && table.try_inline_groups(v_slice, gids_buf)
                {
                    return values_in.update_accs(&mut table.accs, gids_buf, active_indices);
                }
                table.keys.dictionary = Default::default();
                hash_buf.resize(num_rows, 0);
                hash_vector(key_vec, hash_buf, false);
                let adopted_base = table
                    .keys
                    .arena
                    .prepare_shared_input(buffers, large_slab_headroom);
                gids_buf.clear();
                gids_buf.reserve(active_n);
                if active_indices.is_empty() {
                    match nulls {
                        None => {
                            for (r, &v) in v_slice.iter().enumerate() {
                                gids_buf.push(table.find_or_insert_view_with_base(
                                    v,
                                    buffers,
                                    adopted_base,
                                    hash_buf[r],
                                ));
                            }
                        }
                        Some(n) => {
                            for (r, &v) in v_slice.iter().enumerate() {
                                gids_buf.push(if n.is_set(r) {
                                    table.find_or_insert_view_with_base(
                                        v,
                                        buffers,
                                        adopted_base,
                                        hash_buf[r],
                                    )
                                } else {
                                    table.find_or_insert_null()
                                });
                            }
                        }
                    }
                } else {
                    for &r in active_indices {
                        gids_buf.push(if nulls.as_ref().is_some_and(|n| !n.is_set(r)) {
                            table.find_or_insert_null()
                        } else {
                            table.find_or_insert_view_with_base(
                                v_slice[r],
                                buffers,
                                adopted_base,
                                hash_buf[r],
                            )
                        });
                    }
                }
                values_in.update_accs(&mut table.accs, gids_buf, active_indices)
            }
            AdaptiveState::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
            } => {
                hash_buf.resize(num_rows, 0);
                hash_vector(key_vec, hash_buf, false);
                scatter_partition_rows(
                    part_rows,
                    hash_buf,
                    active_indices,
                    num_rows,
                    nulls.as_ref(),
                    false,
                    self.num_partitions,
                );
                for p in 0..self.num_partitions {
                    let rows = &part_rows[p];
                    if rows.is_empty() {
                        continue;
                    }
                    let tbl = &mut partitions[p];
                    let base = tbl
                        .keys
                        .arena
                        .prepare_shared_input(buffers, large_slab_headroom);
                    let gids = &mut part_gids[p];
                    gids.clear();
                    gids.reserve(rows.len());
                    if p != 0 || nulls.is_none() {
                        for &r in rows {
                            gids.push(tbl.find_or_insert_view_with_base(
                                v_slice[r],
                                buffers,
                                base,
                                hash_buf[r],
                            ));
                        }
                    } else {
                        let bm = nulls.as_ref().unwrap();
                        for &r in rows {
                            gids.push(if bm.is_set(r) {
                                tbl.find_or_insert_view_with_base(
                                    v_slice[r],
                                    buffers,
                                    base,
                                    hash_buf[r],
                                )
                            } else {
                                tbl.find_or_insert_null()
                            });
                        }
                    }
                    values_in.update_accs(&mut tbl.accs, gids, rows)?;
                }
                Ok(())
            }
        }
    }

    fn ingest_row(
        &self,
        adaptive: &mut AdaptiveState<super::table::RowKeyStore>,
        key_vecs: &[Arc<Vector>],
        active_indices: &[usize],
        num_rows: usize,
        values_in: &IngestValues,
        mut retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let active_n = if active_indices.is_empty() {
            num_rows
        } else {
            active_indices.len()
        };
        if let AdaptiveState::Local {
            table,
            gids_buf,
            rows_seen,
            ..
        } = adaptive
        {
            if table
                .dictionary_pairs(key_vecs, active_indices, active_n, gids_buf)
                .is_some()
            {
                *rows_seen += active_n;
                return values_in.update_accs(&mut table.accs, gids_buf, active_indices);
            }
        }
        let resolved: Vec<ResolvedKeyVec<'_>> = key_vecs
            .iter()
            .map(|kv| ResolvedKeyVec::from_vector(kv.as_ref()))
            .collect();
        let readers: Vec<KeyColReader<'_>> =
            resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        match adaptive {
            AdaptiveState::Local {
                table,
                hash_buf,
                gids_buf,
                rows_seen,
            } => {
                *rows_seen += active_n;
                if table
                    .short_pair_groups(&readers, active_indices, active_n, gids_buf)
                    .is_some()
                {
                    return values_in.update_accs(&mut table.accs, gids_buf, active_indices);
                }
                hash_buf.resize(num_rows, 0);
                for (ki, kv) in key_vecs.iter().enumerate() {
                    goose_vector::hash_key_column(kv, hash_buf, ki, key_vecs.len());
                }
                table.keys.prepare_batch_readers(
                    &readers,
                    super::table::StringArena::headroom(self.memory_pool.as_deref()),
                );
                gids_buf.clear();
                gids_buf.reserve(active_n);
                let reuse = table.keys.batch_scratch.take();
                let packed = packed::Packed::batch(
                    std::slice::from_ref(table),
                    &readers,
                    hash_buf.len(),
                    reuse,
                );
                if packed.is_none() {
                    table.reserve_probe_slots(retained.as_deref_mut());
                }
                table.probe_batch(
                    packed.as_ref(),
                    &readers,
                    hash_buf,
                    active_indices,
                    gids_buf,
                );
                table.keys.batch_scratch = packed;
                values_in.update_accs(&mut table.accs, gids_buf, active_indices)
            }
            AdaptiveState::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
            } => {
                hash_buf.resize(num_rows, 0);
                for (ki, kv) in key_vecs.iter().enumerate() {
                    goose_vector::hash_key_column(kv, hash_buf, ki, key_vecs.len());
                }
                scatter_partition_rows(
                    part_rows,
                    hash_buf,
                    active_indices,
                    num_rows,
                    None,
                    false,
                    self.num_partitions,
                );
                let reuse = partitions[0].keys.batch_scratch.take();
                let packed = packed::Packed::batch(partitions, &readers, hash_buf.len(), reuse);
                for p in 0..self.num_partitions {
                    if !part_rows[p].is_empty() {
                        part_gids[p].clear();
                        partitions[p].keys.prepare_batch_readers(
                            &readers,
                            super::table::StringArena::headroom(self.memory_pool.as_deref()),
                        );
                        if packed.is_none() {
                            partitions[p].reserve_probe_slots(retained.as_deref_mut());
                        }
                        partitions[p].probe_batch(
                            packed.as_ref(),
                            &readers,
                            hash_buf,
                            &part_rows[p],
                            &mut part_gids[p],
                        );
                        values_in.update_accs(
                            &mut partitions[p].accs,
                            &part_gids[p],
                            &part_rows[p],
                        )?;
                    }
                }
                partitions[0].keys.batch_scratch = packed;
                Ok(())
            }
        }
    }

    fn ingest_radix(
        &self,
        state: &mut DriverAggState,
        key_vecs: &[Arc<Vector>],
        active_indices: &[usize],
        num_rows: usize,
        values_in: IngestValues,
        mut retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let DriverAggState::Radix(stage) = state else {
            unreachable!()
        };
        let raw = matches!(&values_in, IngestValues::Raw(_));
        let arg_vecs: Vec<Option<Arc<Vector>>> = match values_in {
            IngestValues::Final(partials) => partials.into_iter().map(Some).collect(),
            IngestValues::Raw(args) => args
                .into_iter()
                .map(|a| match a {
                    filtered::Argument::Ordinary(v) => v,
                    filtered::Argument::Extended {
                        selected: None,
                        value,
                        extra: None,
                        order_keys,
                    } if order_keys.is_empty() => match value {
                        filtered::Value::Column(vector) => Some(vector),
                        filtered::Value::Literal(v) => {
                            Some(Arc::new(Vector::new_constant(v, num_rows)))
                        }
                        filtered::Value::Compact { .. } => {
                            unreachable!("a compact argument requires a selection")
                        }
                    },
                    _ => unreachable!("unsupported radix argument"),
                })
                .collect(),
        };
        let folded = if raw && active_indices.is_empty() {
            super::runs::decimal_sum(
                key_vecs,
                &arg_vecs,
                &self.agg_specs,
                self.memory_pool.clone(),
            )
        } else {
            None
        };
        let (key_vecs, arg_vecs, num_rows) = match folded.as_ref() {
            Some((key, sum, _charge)) => (
                std::slice::from_ref(key),
                std::slice::from_ref(sum),
                key.len(),
            ),
            None => (key_vecs, arg_vecs.as_slice(), num_rows),
        };
        stage.hash_buf.resize(num_rows, 0);
        for (ki, kv) in key_vecs.iter().enumerate() {
            goose_vector::hash_key_column(kv, &mut stage.hash_buf, ki, key_vecs.len());
        }
        stage.scatter_batch(key_vecs, arg_vecs, active_indices, num_rows)?;
        // Bounded external aggregation can flush these raw pieces directly. An
        // eager duplicate-tail fold would build a second table before spill admission.
        if !self.keep_radix_for_spill && stage.duplicate_tail(active_indices) {
            let staged = std::mem::replace(state, self.new_driver_state());
            let partial = self.partial_state_schema();
            let params = shared::RadixFinalizeParams {
                pool: None,
                spill: None,
                key_types: &self.key_types,
                specs: &self.agg_specs,
                radix_partitions: self.radix_partitions,
                num_drivers: 1,
                sink: None,
                output_schema: &partial,
                mode: &HashAggMode::Partial,
                batch_size: 1024,
            };
            let batches = shared::finalize_radix(vec![staged], &params)?;
            for batch in batches {
                self.ingest_partial_batch(state, &batch, retained.as_deref_mut())?;
            }
            state.promote_if_needed(self.num_partitions, 0);
        }
        Ok(())
    }

    fn maybe_promote_or_radix(&self, state: &mut DriverAggState, final_stage: bool) {
        if !self.use_radix {
            state.promote_if_needed(self.num_partitions, self.local_spill_threshold);
            return;
        }
        let local_stats = match state {
            DriverAggState::I64(AdaptiveState::Local {
                table, rows_seen, ..
            }) => Some((table.num_groups, *rows_seen)),
            DriverAggState::Utf8(AdaptiveState::Local {
                table, rows_seen, ..
            }) => Some((table.num_groups, *rows_seen)),
            DriverAggState::Row(AdaptiveState::Local {
                table, rows_seen, ..
            }) => Some((table.num_groups, *rows_seen)),
            _ => None,
        };
        let Some((groups, rows_seen)) = local_stats else {
            return;
        };
        if groups <= self.local_spill_threshold
            && state.approx_memory_bytes() <= TARGET_LOCAL_L2_BYTES
        {
            return;
        }
        if !should_use_radix_scatter(
            groups,
            rows_seen,
            self.radix_stage_row_bytes,
            self.est_entry_bytes,
            self.radix_drivers,
        ) {
            state.promote_if_needed(self.num_partitions, self.local_spill_threshold);
            return;
        }
        let placeholder = DriverAggState::Global {
            accs: ColumnarAccs::new(Arc::clone(&self.agg_specs)),
            has_rows: false,
        };
        let saved = match std::mem::replace(state, placeholder) {
            DriverAggState::I64(AdaptiveState::Local { table, .. }) => {
                shared::SavedLocal::I64(table)
            }
            DriverAggState::Utf8(AdaptiveState::Local { table, .. }) => {
                shared::SavedLocal::Utf8(table)
            }
            DriverAggState::Row(AdaptiveState::Local { table, .. }) => {
                shared::SavedLocal::Row(table)
            }
            _ => unreachable!(),
        };
        *state = DriverAggState::Radix(Box::new(shared::DriverRadixStage::new(
            saved,
            rows_seen,
            &self.key_types,
            &self.radix_arg_types,
            final_stage,
            self.radix_partitions,
        )));
    }

    pub(super) fn ingest_batch_impl(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        final_stage: bool,
        record_input_metrics: bool,
        allow_promote: bool,
        mut retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let t0 = Instant::now();
        let active_n = batch.active_rows();
        if record_input_metrics {
            self.metrics.add_rows_in(active_n as u64);
            self.metrics.add_batches_in(1);
        }
        if active_n == 0 {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }

        // These arrays die before the driver measures its retained table. Split
        // before expression evaluation or state mutation if the scratch cannot fit.
        let sparse = batch.selection.as_ref().filter(|s| !s.is_all_selected());
        let scratch_per_row = usize::from(sparse.is_some()) * size_of::<usize>()
            + usize::from(final_stage && matches!(state, DriverAggState::Global { .. }))
                * size_of::<u32>();
        let mut transient = MemoryReservation::new(self.memory_pool.clone(), "HashAggRowIndices");
        if let Err(error) = transient.try_grow(active_n.saturating_mul(scratch_per_row)) {
            if batch.num_rows <= 1 {
                return Err(error);
            }
            let mid = batch.num_rows / 2;
            for (offset, len) in [(0, mid), (mid, batch.num_rows - mid)] {
                self.ingest_batch_impl(
                    state,
                    &batch.slice(offset, len),
                    final_stage,
                    false,
                    allow_promote,
                    retained.as_deref_mut(),
                )?;
            }
            return Ok(());
        }
        let mut active_indices = Vec::new();
        if let Some(selected) = sparse {
            active_indices.reserve_exact(active_n);
            active_indices.extend(selected.iter_selected());
        }

        let num_keys = self.group_exprs.len();
        let key_vecs = if final_stage || self.positional_groups {
            batch.columns[..num_keys].to_vec()
        } else {
            self.group_exprs
                .iter()
                .map(|g| eval_expr(g, batch))
                .collect::<Result<Vec<_>, _>>()?
        };
        self.check_payloads(&key_vecs, batch, "group key")?;
        let values_in = if final_stage {
            IngestValues::Final(
                batch.columns[num_keys..]
                    .iter()
                    .map(|v| match v.as_ref() {
                        Vector::Flat(_) => Arc::clone(v),
                        _ => Arc::new(Vector::Flat(v.to_flat())),
                    })
                    .collect(),
            )
        } else {
            IngestValues::Raw(filtered::arguments_for_execution(
                &self.agg_specs,
                batch,
                self.prepared_args.as_ref().filter(|_| match state {
                    DriverAggState::Global { accs, .. } => {
                        super::shifted_sum::has_headroom(accs, active_n)
                    }
                    _ => true,
                }),
            )?)
        };
        let mut active_n = active_n;
        if let ([key], IngestValues::Raw(args)) = (key_vecs.as_slice(), &values_in) {
            if sparse.is_none()
                && super::runs::fold_majority(state, key, args, &mut active_indices, &mut transient)
                    .is_some()
            {
                active_n = active_indices.len();
                if active_n == 0 {
                    self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
                    return Ok(());
                }
            }
        }
        match state {
            DriverAggState::Global { accs, has_rows } => {
                *has_rows = true;
                let active_count = if active_indices.is_empty() {
                    batch.num_rows
                } else {
                    active_indices.len()
                };
                match &values_in {
                    IngestValues::Final(partials) => {
                        accs.merge_partials(&vec![0; active_count], &active_indices, partials)?;
                    }
                    IngestValues::Raw(args) => {
                        filtered::update(accs, active_count, None, &active_indices, args);
                    }
                }
            }
            DriverAggState::I64(adaptive) => {
                self.ingest_i64(
                    adaptive,
                    &key_vecs[0],
                    active_n,
                    &active_indices,
                    batch.num_rows,
                    &values_in,
                )?;
            }
            DriverAggState::Utf8(adaptive) => {
                self.ingest_utf8(
                    adaptive,
                    &key_vecs[0],
                    active_n,
                    &active_indices,
                    batch.num_rows,
                    &values_in,
                )?;
            }
            DriverAggState::Row(adaptive) => {
                // A metered index may grow early only against its owner's live reservation.
                // Unmetered callers can use the batch scratch without charging a pool.
                let slot_charge =
                    retained.or_else(|| self.memory_pool.is_none().then_some(&mut transient));
                self.ingest_row(
                    adaptive,
                    &key_vecs,
                    &active_indices,
                    batch.num_rows,
                    &values_in,
                    slot_charge,
                )?;
            }
            DriverAggState::Radix(_) => {
                self.ingest_radix(
                    state,
                    &key_vecs,
                    &active_indices,
                    batch.num_rows,
                    values_in,
                    retained,
                )?;
            }
        }

        if allow_promote {
            self.maybe_promote_or_radix(state, final_stage);
        }
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(())
    }

    /// Merges all driver states (directly when low-cardinality unpartitioned, or in parallel
    /// across partition morsels when any driver spilled) and emits output `RowVector` batches.
    pub fn finalize_parallel(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let t0 = Instant::now();
        let batches = self.finalize_batches(driver_states, num_drivers, batch_size)?;
        self.metrics
            .add_rows_out(batches.iter().map(|b| b.num_rows as u64).sum());
        self.metrics.add_batches_out(batches.len() as u64);
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(batches)
    }

    pub(super) fn finalize_batches(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        self.finalize_with_sink(driver_states, num_drivers, batch_size, None)
    }

    pub(super) fn finalize_radix(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
        sink: Option<super::FinalGroupSink<'_>>,
        pool: Option<&Arc<crate::memory_pool::MemoryPool>>,
        spill: Option<&super::spill::AggSpillCoordinator>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let params = shared::RadixFinalizeParams {
            pool,
            spill,
            key_types: &self.key_types,
            specs: &self.agg_specs,
            radix_partitions: self.radix_partitions,
            num_drivers,
            sink,
            output_schema: &self.output_schema,
            mode: &self.mode,
            batch_size,
        };
        shared::finalize_radix(driver_states, &params)
    }

    pub(crate) fn finalize_with_sink(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
        sink: Option<super::FinalGroupSink<'_>>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        if self.group_exprs.is_empty() {
            let mut merged = ColumnarAccs::new(Arc::clone(&self.agg_specs));
            merged.push_group();
            for st in driver_states {
                let DriverAggState::Global { accs, .. } = st else {
                    unreachable!()
                };
                merged.merge_group_from(0, &accs, 0);
            }
            let cols = merged.emit_columns(0, 1, self.mode.clone())?;
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, 1)
                .map_err(ExecError::from_vector)?;
            if let Some(consume) = sink {
                return Ok(consume(batch)?.into_iter().collect());
            }
            return Ok(vec![batch]);
        }

        if driver_states.is_empty() {
            return Ok(vec![]);
        }

        let out_batches = if driver_states
            .iter()
            .any(|st| matches!(st, DriverAggState::Radix(_)))
        {
            self.finalize_radix(
                driver_states,
                num_drivers,
                batch_size,
                sink,
                self.memory_pool.as_ref(),
                None,
            )?
        } else {
            macro_rules! finalize_variant {
                ($variant:ident) => {
                    AdaptiveState::finalize_all(
                        driver_states
                            .into_iter()
                            .map(|st| match st {
                                DriverAggState::$variant(s) => s,
                                _ => unreachable!(),
                            })
                            .collect(),
                        self.num_partitions,
                        num_drivers,
                        &self.output_schema,
                        &self.mode,
                        batch_size,
                        sink,
                    )?
                };
            }
            match driver_states.first() {
                Some(DriverAggState::I64(_)) => finalize_variant!(I64),
                Some(DriverAggState::Utf8(_)) => finalize_variant!(Utf8),
                Some(DriverAggState::Row(_)) => finalize_variant!(Row),
                _ => unreachable!(),
            }
        };

        Ok(out_batches)
    }
}
