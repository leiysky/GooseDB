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

//! Fuse a consumed, uncorrelated IN mark into a probe-side selection.
use goose_ir::UnaryOp;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;

use super::*;
use crate::error::ExecError;
use crate::operators::hash_join::lookup::KeyScratch;
use crate::operators::hash_join::lookup::Lookup;

pub(super) struct Spec<'a> {
    plan: &'a PhysicalPlan,
    pub(super) left: &'a PhysicalPlan,
    right: &'a PhysicalPlan,
    probe: usize,
    member: usize,
    schema: &'a Schema,
}

impl<'a> Spec<'a> {
    pub(super) fn new(plan: &'a PhysicalPlan) -> Option<Self> {
        let PhysicalPlan::Filter {
            input,
            predicate:
                Expr::UnaryExpr {
                    op: UnaryOp::Not,
                    expr,
                    ..
                },
        } = plan
        else {
            return None;
        };
        let PhysicalPlan::HashJoin {
            left,
            right,
            on,
            join_type: JoinType::LeftMarkIn,
            filter: None,
            null_equals_null,
            output_projection: None,
            schema,
            ..
        } = input.as_ref()
        else {
            return None;
        };
        let [(probe, member)] = on.as_slice() else {
            return None;
        };
        let ls = left.schema();
        let rs = right.schema();
        let marker = filter_lineage::column_index(expr, schema)?;
        if marker != ls.len()
            || schema.len() != marker + 1
            || null_equals_null.iter().any(|&flag| flag)
        {
            return None;
        }
        let probe = filter_lineage::column_index(probe, &ls)?;
        let member = filter_lineage::column_index(member, &rs)?;
        if ls.field(probe).data_type != rs.field(member).data_type {
            return None;
        }
        Some(Self {
            plan,
            left,
            right,
            probe,
            member,
            schema,
        })
    }

    pub(super) fn build(self, ctx: &ExecutionContext<'_>) -> exn::Result<Membership, ExecError> {
        let (stream, right_profile) = execute_node_stream(self.right, ctx, &mut None)?;
        let metrics = OperatorMetrics::new_join();
        ctx.register_flow_plan(self.plan, &metrics);
        let start = Instant::now();
        let (batch, _batch_charge) =
            collect_subquery_build(stream, Arc::new(self.right.schema()), &metrics, ctx)?;
        let state = if batch.num_rows == 0 {
            State::Empty
        } else {
            let column = batch.column(self.member);
            let mut decode = MemoryReservation::new(ctx.memory_pool.clone(), "NOT IN build keys");
            if !matches!(column.as_ref(), Vector::Flat(_)) {
                decode.try_grow(column.decoded_bytes())?;
            }
            let key = column.to_flat();
            if key.nulls().is_some_and(|valid| !valid.all_set())
                || key.data_type() == DataType::Null
            {
                State::ContainsNull
            } else {
                let (index, charge) = subquery_join::reserved_lookup(
                    vec![key],
                    batch.num_rows,
                    ctx.config.num_drivers,
                    ctx.memory_pool.clone(),
                    Some(&mut decode),
                )?;
                State::Keys(Box::new((index, charge)))
            }
        };
        metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        Ok(Membership {
            state,
            probe: self.probe,
            schema: Arc::new(self.schema.clone()),
            metrics,
            right_profile,
        })
    }
}

enum State {
    Empty,
    ContainsNull,
    Keys(Box<(Lookup, MemoryReservation)>),
}

pub(super) struct Membership {
    state: State,
    probe: usize,
    schema: Arc<Schema>,
    pub(super) metrics: Arc<OperatorMetrics>,
    right_profile: ExecutionProfileNode,
}

impl Membership {
    /// Input slot whose value is tested for membership.
    pub(super) fn probe_slot(&self) -> usize {
        self.probe
    }

    /// The input columns followed by the appended, always-false mark.
    pub(super) fn output_schema(&self) -> &Schema {
        &self.schema
    }

    pub(super) fn output_schema_mut(&mut self) -> &mut Arc<Schema> {
        &mut self.schema
    }

    pub(super) fn filter(
        &self,
        mut batch: RowVector,
        scratch: &mut MemoryReservation,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let start = Instant::now();
        self.metrics.add_batches_in(1);
        self.metrics.add_rows_in(batch.active_rows() as u64);
        let keep = match &self.state {
            State::Empty => true, // Even a NULL needle is absent from the empty set.
            State::ContainsNull => false, // A match is FALSE and every other answer UNKNOWN.
            State::Keys(lookup) => {
                let (index, _charge) = lookup.as_ref();
                let n = batch.num_rows;
                let column = batch.column(self.probe);
                let decode = if matches!(column.as_ref(), Vector::Flat(_)) {
                    0
                } else {
                    column.decoded_bytes()
                };
                // Lookup may pack one key into u64/u128 and construct a validity mask;
                // reserve both masks and the widest supported scratch before allocation.
                scratch.try_grow(
                    decode
                        .saturating_add(n.saturating_mul(size_of::<u128>()))
                        .saturating_add(n.div_ceil(64) * 16),
                )?;
                let keys = [column.to_flat()];
                let mut buffers = KeyScratch::default();
                let probe = index.probe(&keys, n, buffers.buffers());
                let mut mask = MutableBitmap::with_capacity(n);
                for row in 0..n {
                    mask.push(
                        batch.selection.as_ref().is_none_or(|s| s.is_selected(row))
                            && !keys[0].is_null(row)
                            && !probe.contains(row),
                    );
                }
                let sel = SelectivityVector::from_bitmap(mask.freeze());
                let keep = !sel.is_empty_selection();
                batch = batch.with_selection(sel);
                keep
            }
        };
        // Only the output mask can survive this call. Source and lookup
        // reservations retain their own backing buffers.
        if matches!(self.state, State::Keys(_)) {
            scratch.try_resize(
                batch
                    .selection
                    .as_ref()
                    .and_then(SelectivityVector::bitmap)
                    .map_or(0, |_| batch.num_rows.div_ceil(64) * size_of::<u64>()),
            )?;
        }
        self.metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        if !keep {
            return Ok(None);
        }
        self.metrics.add_batches_out(1);
        self.metrics.add_rows_out(batch.active_rows() as u64);
        batch.columns.push(Arc::new(Vector::new_constant(
            ScalarValue::Boolean(false),
            batch.num_rows,
        )));
        batch.schema = Arc::clone(&self.schema);
        Ok(Some(batch))
    }
    pub(super) fn profile(&self, child: ExecutionProfileNode) -> ExecutionProfileNode {
        ExecutionProfileNode {
            kind: Kind::HashJoin,
            operator: "HashJoinExec (NULL-aware anti membership)".into(),
            rf_meta: RfMeta {
                join_id: self.metrics.join_id,
                ..Default::default()
            },
            metrics: self.metrics.snapshot(),
            children: vec![child, self.right_profile.clone()],
        }
    }
}
