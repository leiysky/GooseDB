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

use std::cmp::Ordering;
use std::mem::size_of;
use std::sync::Arc;

use goose_ir::types::cmp_i64_f64;
use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::execute_sort_node_with_spill_output;
use super::steps::PipelineSource;
use super::ExecutionContext;
use crate::error::ExecError;
use crate::expr_eval::eval_expr;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::sort::scalar_slice_bytes;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::charge_batch;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::CheckCancelled;
use crate::ProfileOperatorKind;

const MERGE_LABEL: &str = "AsofJoinMerge";

pub(super) fn build_source(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let PhysicalPlan::AsofJoin {
        left,
        right,
        join_type,
        on,
        left_time,
        right_time,
        match_op,
        schema,
        output_projection,
    } = plan
    else {
        unreachable!("ASOF source requires AsofJoin")
    };
    let (left_keys, right_keys): (Vec<_>, Vec<_>) = on.iter().cloned().unzip();
    let left_sort = sort_order(&left_keys, left_time, *match_op);
    let right_sort = sort_order(&right_keys, right_time, *match_op);
    // With a finite pool and spill available, release the left sort footprint before
    // reserving space for the right sort.
    let (sorted_left, lp) = execute_sort_node_with_spill_output(left, &left_sort, ctx, true)?;
    // Equal right times select the first matching input row. Keep source ranges
    // in order as the sorted runs are built, even when drivers finish out of order.
    let (sorted_right, rp) = super::run_sort(
        right,
        &right_sort,
        ctx,
        super::SortOutput::Buffer,
        true,
        0..usize::MAX,
        OperatorMetrics::new_arc(),
    )?;
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    metrics.add_rows_in(
        sorted_left
            .num_rows()
            .saturating_add(sorted_right.num_rows()) as u64,
    );
    metrics.add_batches_in(
        sorted_left
            .num_batches()
            .saturating_add(sorted_right.num_batches()) as u64,
    );

    let left_schema = left.schema();
    let right_schema = right.schema();
    let (left_columns, right_columns) = output_projection.clone().unwrap_or_else(|| {
        (
            (0..left_schema.len()).collect(),
            (0..right_schema.len()).collect(),
        )
    });
    let right_types = right_columns
        .iter()
        .map(|&i| right_schema.field(i).data_type.clone())
        .collect();
    let mut merge = AsofMerge {
        left: Cursor::new(sorted_left, left_keys, left_time.clone()),
        right: Cursor::new(sorted_right, right_keys, right_time.clone()),
        best: None,
        pool: ctx.memory_pool.clone(),
        batch_size: ctx.config.batch_size.max(1),
        output_schema: Arc::new(schema.clone()),
        left_columns,
        right_columns,
        right_types,
        join_type: *join_type,
        match_op: *match_op,
    };
    Ok(PipelineSource::Materialized {
        batches: BatchStream::from_pull(Box::new(move |check| merge.next(check))),
        schema: schema.clone(),
        metrics,
        profile_kind: ProfileOperatorKind::AsofJoin,
        rf_meta: Default::default(),
        preserved_metrics: None,
        name: format!("AsofJoinExec ({join_type:?})"),
        children_profiles: vec![lp, rp],
    })
}

fn sort_order(keys: &[Expr], time: &Expr, op: AsofMatchOp) -> Vec<SortExpr> {
    keys.iter()
        .cloned()
        .map(|expr| SortExpr {
            expr,
            asc: true,
            nulls_first: false,
        })
        .chain(std::iter::once(SortExpr {
            expr: time.clone(),
            asc: op.is_backward(),
            nulls_first: false,
        }))
        .collect()
}

struct Key {
    group: Vec<ScalarValue>,
    time: ScalarValue,
}

impl Key {
    fn is_valid(&self) -> bool {
        self.group
            .iter()
            .chain(std::iter::once(&self.time))
            .all(|v| !v.is_null())
    }

    fn bytes(&self) -> usize {
        scalar_slice_bytes(&self.group)
            .saturating_add(scalar_slice_bytes(std::slice::from_ref(&self.time)))
    }
}

fn cmp_value(l: &ScalarValue, r: &ScalarValue) -> Option<Ordering> {
    match (l, r) {
        (ScalarValue::Int64(i), ScalarValue::Float64(f)) => cmp_i64_f64(*i, *f),
        (ScalarValue::Float64(f), ScalarValue::Int64(i)) => {
            cmp_i64_f64(*i, *f).map(Ordering::reverse)
        }
        _ => l.sql_partial_cmp(r),
    }
}

fn cmp_group(left: &[ScalarValue], right: &[ScalarValue]) -> exn::Result<Ordering, ExecError> {
    for (l, r) in left.iter().zip(right) {
        let order = cmp_value(l, r).ok_or_else(|| ExecError::internal("Incomparable ASOF keys"))?;
        if !order.is_eq() {
            return Ok(order);
        }
    }
    Ok(Ordering::Equal)
}

struct SortBatch {
    data: RowVector,
    group: Vec<Arc<Vector>>,
    time: Arc<Vector>,
    _charge: MemoryReservation,
}

struct Cursor {
    input: BatchStream,
    group_exprs: Vec<Expr>,
    time_expr: Expr,
    current: Option<SortBatch>,
    row: usize,
}

impl Cursor {
    fn new(input: BatchStream, group_exprs: Vec<Expr>, time_expr: Expr) -> Self {
        Self {
            input,
            group_exprs,
            time_expr,
            current: None,
            row: 0,
        }
    }

    fn ensure_batch(
        &mut self,
        pool: Option<Arc<MemoryPool>>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<bool, ExecError> {
        if self
            .current
            .as_ref()
            .is_some_and(|batch| self.row < batch.data.num_rows)
        {
            return Ok(true);
        }
        self.current = None;
        self.row = 0;
        while let Some((batch, mut charge)) =
            self.input.next_charged_batch(pool.clone(), MERGE_LABEL)?
        {
            check()?;
            if batch.num_rows == 0 {
                continue;
            }
            let group = self
                .group_exprs
                .iter()
                .map(|e| eval_expr(e, &batch))
                .collect::<exn::Result<Vec<_>, _>>()?;
            let time = eval_expr(&self.time_expr, &batch)?;
            let mut seen = goose_ir::hash::TableSet::default();
            batch.visit_allocations(|id, _| {
                seen.insert(id);
            });
            let mut bytes = group.capacity().saturating_mul(size_of::<Arc<Vector>>());
            for vec in group.iter().chain(std::iter::once(&time)) {
                vec.visit_allocations(&mut |id, len| {
                    if seen.insert(id) {
                        bytes = bytes.saturating_add(len);
                    }
                });
            }
            charge.try_grow(bytes)?;
            self.current = Some(SortBatch {
                data: batch,
                group,
                time,
                _charge: charge,
            });
            return Ok(true);
        }
        Ok(false)
    }

    fn key(&self) -> Key {
        let current = self
            .current
            .as_ref()
            .expect("ASOF cursor has a current batch");
        Key {
            group: current
                .group
                .iter()
                .map(|v| v.get_scalar(self.row))
                .collect(),
            time: current.time.get_scalar(self.row),
        }
    }
}

struct Best {
    key: Key,
    payload: Vec<ScalarValue>,
    _charge: MemoryReservation,
}

struct AsofMerge {
    left: Cursor,
    right: Cursor,
    best: Option<Best>,
    pool: Option<Arc<MemoryPool>>,
    batch_size: usize,
    output_schema: Arc<Schema>,
    left_columns: Vec<usize>,
    right_columns: Vec<usize>,
    right_types: Vec<DataType>,
    join_type: AsofJoinType,
    match_op: AsofMatchOp,
}

impl AsofMerge {
    fn match_left(
        &mut self,
        left: &Key,
        check: CheckCancelled<'_>,
    ) -> exn::Result<bool, ExecError> {
        if !left.is_valid() {
            return Ok(false);
        }
        if let Some(best) = &self.best {
            if !cmp_group(&left.group, &best.key.group)?.is_eq() {
                self.best = None;
            }
        }
        while self.right.ensure_batch(self.pool.clone(), check)? {
            check()?;
            let right = self.right.key();
            if !right.is_valid() {
                self.right.row += 1;
                continue;
            }
            match cmp_group(&right.group, &left.group)? {
                Ordering::Less => {
                    self.right.row += 1;
                    continue;
                }
                Ordering::Greater => break,
                Ordering::Equal => {}
            }
            let Some(order) = cmp_value(&left.time, &right.time) else {
                exn::bail!(ExecError::internal("Incomparable ASOF times"));
            };
            if !self.match_op.matches(order) {
                break;
            }
            // Repeated right times still yield one match per left row. Keep the first
            // candidate among equal times in the sorted input.
            if self
                .best
                .as_ref()
                .is_none_or(|best| cmp_value(&best.key.time, &right.time) != Some(Ordering::Equal))
            {
                self.best = None;
                let current = self.right.current.as_ref().expect("ASOF right batch");
                let payload = self
                    .right_columns
                    .iter()
                    .map(|&i| current.data.columns[i].get_scalar(self.right.row))
                    .collect::<Vec<_>>();
                let mut charge = MemoryReservation::new(self.pool.clone(), MERGE_LABEL);
                charge.try_grow(right.bytes().saturating_add(scalar_slice_bytes(&payload)))?;
                self.best = Some(Best {
                    key: right,
                    payload,
                    _charge: charge,
                });
            }
            self.right.row += 1;
        }
        Ok(self.best.is_some())
    }

    fn next(&mut self, check: CheckCancelled<'_>) -> exn::Result<Option<RowVector>, ExecError> {
        while self.left.ensure_batch(self.pool.clone(), check)? {
            let left = &self.left.current.as_ref().expect("ASOF left batch").data;
            let start = self.left.row;
            let remaining = (left.num_rows - start).min(self.batch_size);
            let mut charge = MemoryReservation::new(self.pool.clone(), MERGE_LABEL);
            charge.try_grow(
                remaining.saturating_mul(
                    size_of::<u32>().saturating_add(
                        self.right_types
                            .len()
                            .saturating_mul(size_of::<ScalarValue>()),
                    ),
                ),
            )?;
            let mut selected = Vec::with_capacity(remaining);
            let mut right_columns = self
                .right_types
                .iter()
                .map(|_| Vec::with_capacity(remaining))
                .collect::<Vec<_>>();
            let end = start + remaining;
            while self.left.row < end {
                check()?;
                let key = self.left.key();
                let matched = self.match_left(&key, check)?;
                if matched {
                    let best = self.best.as_ref().expect("ASOF matched payload");
                    charge.try_grow(scalar_slice_bytes(&best.payload).saturating_sub(
                        best.payload.len().saturating_mul(size_of::<ScalarValue>()),
                    ))?;
                    for (column, value) in right_columns.iter_mut().zip(&best.payload) {
                        column.push(value.clone());
                    }
                    selected.push(self.left.row as u32);
                } else if self.join_type == AsofJoinType::Left {
                    for (column, ty) in right_columns.iter_mut().zip(&self.right_types) {
                        column.push(ScalarValue::Null(ty.clone()));
                    }
                    selected.push(self.left.row as u32);
                }
                self.left.row += 1;
            }
            if selected.is_empty() {
                continue;
            }
            let left = &self.left.current.as_ref().expect("ASOF left batch").data;
            let mut columns = self
                .left_columns
                .iter()
                .map(|&i| {
                    let column = &left.columns[i];
                    if selected.len() == remaining {
                        Arc::new(column.slice(start, remaining))
                    } else {
                        Arc::new(column.take(&selected))
                    }
                })
                .collect::<Vec<_>>();
            for (ty, vals) in self.right_types.iter().zip(right_columns) {
                columns.push(Arc::new(
                    Vector::from_scalars(ty, &vals).map_err(ExecError::from_vector)?,
                ));
            }
            let batch =
                RowVector::new_with_rows(self.output_schema.clone(), columns, selected.len())
                    .map_err(ExecError::from_vector)?;
            let _output = charge_batch(&batch, self.pool.clone(), MERGE_LABEL, None)?;
            return Ok(Some(batch));
        }
        Ok(None)
    }
}
