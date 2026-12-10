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

use std::collections::HashMap;
use std::sync::atomic::Ordering;

use goose_ir::JoinType;
use goose_ir::Partitioning;
use parking_lot::Mutex;

use super::stage_dag::PipelineEdge;
use super::Coordinator;
use super::FragmentSources;
use super::StageExchanges;
use super::TcpExecEnv;
use super::SHARED_EXCHANGE;
use crate::distributed::DistributedError;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::emits_build_after_probe;
use crate::planner::properties::distribution_from_children;
use crate::planner::properties::Distribution;
use crate::planner::properties::JoinAlignment;
use crate::planner::PhysicalPlan as P;

/// Layouts of the exchange outputs selected by this execution. An inlined
/// producer has no entry: its operators are visited in the consuming fragment.
pub(super) struct Layouts {
    sources: Mutex<HashMap<u64, Distribution>>,
    observer: Option<crate::config::DispatchObserver>,
    execution: u64,
    pub(super) reject: bool,
}

impl Layouts {
    pub(super) fn new(observer: Option<crate::config::DispatchObserver>, execution: u64) -> Self {
        Self {
            sources: Mutex::default(),
            observer,
            execution,
            reject: cfg!(any(test, debug_assertions)),
        }
    }

    pub(super) fn promoted(&self, id: u64) {
        self.sources.lock().insert(id, Distribution::Broadcast);
    }

    pub(super) fn publish(&self, id: u64, part: &Partitioning, plan: &P, input: Distribution) {
        let layout = if id & SHARED_EXCHANGE != 0 && matches!(input, Distribution::Hash(..)) {
            // Shared stage consumers read the bucket of the same producer shard.
            input
        } else {
            Distribution::from_partition(part, &plan.schema_ref())
        };
        self.sources.lock().insert(id, layout);
    }

    pub(super) fn check(
        &self,
        plan: &mut P,
        pipeline: &mut Option<PipelineEdge>,
        env: &TcpExecEnv<'_>,
    ) -> Result<Distribution, DistributedError> {
        self.check_fragment(plan, env.worker_addrs.len(), env.stages, &mut |input, id, partition| {
            let follows = pipeline.as_ref().is_some_and(|edge| {
                let mut found = false;
                input.visit(&mut |p| found |= matches!(p, P::ExchangeSource { exchange_id, .. } if *exchange_id == edge.exchange));
                found
            });
            let live = if follows { pipeline.take() } else { None };
            Coordinator::run_and_record_exchange(input, id, partition, &[], live, None, env)?;
            Ok(())
        })
    }

    pub(super) fn check_fragment(
        &self,
        plan: &mut P,
        workers: usize,
        state: &StageExchanges<'_>,
        run: &mut impl FnMut(&P, u64, Partitioning) -> Result<(), DistributedError>,
    ) -> Result<Distribution, DistributedError> {
        if workers == 1 || FragmentSources::inspect(plan, state).single {
            return Ok(Distribution::Single);
        }
        let mut repair = |input: &mut P, partition: Partitioning, operator, replicated| {
            if self.reject {
                return Err(DistributedError::internal(format!(
                    "{operator} requires an additional distributed exchange {partition:?}"
                )));
            }
            let id = state.next_exchange.fetch_add(1, Ordering::Relaxed);
            if let Some(observer) = self.observer {
                (observer.emit)(
                    observer.job,
                    self.execution,
                    crate::config::DispatchEvent::LayoutRepair {
                        exchange: id,
                        operator,
                        required: &partition,
                    },
                );
            }
            if matches!(partition, Partitioning::Single) {
                state.single.lock().insert(id);
            }
            // Reading a replicated source on every worker would duplicate its
            // rows during the corrective shuffle. One reader has the full input.
            if replicated {
                state.single_reader_outputs.lock().insert(id);
            }
            run(input, id, partition.clone())?;
            *input = state.source(id, input);
            self.publish(id, &partition, input, Distribution::Any);
            Ok(())
        };
        let layout = self.walk(plan, workers, &mut repair)?;
        if layout == Distribution::Broadcast {
            repair(
                plan,
                Partitioning::RoundRobin(workers),
                "Replicated fragment output",
                true,
            )?;
            return Ok(Distribution::Any);
        }
        Ok(layout)
    }

    #[stacksafe::stacksafe]
    fn walk(
        &self,
        plan: &mut P,
        workers: usize,
        repair: &mut impl FnMut(
            &mut P,
            Partitioning,
            &'static str,
            bool,
        ) -> Result<(), DistributedError>,
    ) -> Result<Distribution, DistributedError> {
        if let P::ExchangeSource { exchange_id, .. } = plan {
            return self
                .sources
                .lock()
                .get(exchange_id)
                .cloned()
                .ok_or_else(|| {
                    DistributedError::internal(format!("Missing exchange layout {exchange_id}"))
                });
        }
        if matches!(plan, P::OrderedProducer { .. }) {
            return Ok(Distribution::Single);
        }
        // Prefix-pruned partial rollup prunes levels `0..spec.complete_levels`
        // locally in-place, so its Expand input must be hash-partitioned by the
        // common key prefix shared by those complete levels.
        if let P::HashAgg {
            mode: HashAggMode::RollupPrunedPartial(spec),
            input,
            group_exprs,
            ..
        } = plan
        {
            if let P::Expand {
                input: expand_in,
                projections,
                ..
            } = input.as_mut()
            {
                let in_dist = self.walk(expand_in, workers, repair)?;
                let common: Vec<goose_ir::Expr> = (0..group_exprs.len())
                    .filter(|&i| {
                        spec.complete_levels > 0
                            && spec.complete_levels <= projections.len()
                            && projections.first().is_some_and(|first| {
                                matches!(first.get(i), Some(goose_ir::Expr::Column { .. }))
                                    && projections[..spec.complete_levels]
                                        .iter()
                                        .all(|s| s.get(i) == first.get(i))
                            })
                    })
                    .map(|i| projections[0][i].clone())
                    .collect();
                let req_part = if common.is_empty() {
                    Partitioning::Single
                } else {
                    Partitioning::Hash(common, workers)
                };
                if !in_dist.colocates(&expand_in.schema_ref(), &req_part, true) {
                    repair(
                        expand_in,
                        req_part,
                        "RollupPrunedPartial",
                        in_dist == Distribution::Broadcast,
                    )?;
                }
                return Ok(Distribution::Any);
            }
        }
        let mut children = Vec::new();
        let mut status = Ok(());
        plan.for_each_child_mut(|p| {
            if status.is_ok() {
                status = self.walk(p, workers, repair).map(|d| children.push(d));
            }
        });
        status?;
        let mut enforce = |children: &mut [Distribution],
                           idx: usize,
                           input: &mut P,
                           part: Partitioning,
                           operator| {
            repair(
                input,
                part.clone(),
                operator,
                children[idx] == Distribution::Broadcast,
            )?;
            children[idx] = Distribution::from_partition(&part, &input.schema_ref());
            Ok::<_, DistributedError>(())
        };
        // Distributed `Rollup` is sound when every Expand projection retains a
        // non-empty common key prefix and its input is hash-partitioned by that
        // prefix (or a subset). Full rollups containing grand-total rows require
        // `Single`; `RollupPartial` feeds an ordinary `Final`.
        let unary = match plan {
            P::HashAgg {
                mode: HashAggMode::Rollup,
                input,
                group_exprs,
                default_groups,
                ..
            } => {
                let part = if default_groups.is_empty() {
                    if let P::Expand { projections, .. } = input.as_ref() {
                        let common: Vec<goose_ir::Expr> = (0..group_exprs.len())
                            .filter(|&i| {
                                projections.first().is_some_and(|first| {
                                    matches!(first.get(i), Some(goose_ir::Expr::Column { .. }))
                                        && projections.iter().all(|s| s.get(i) == first.get(i))
                                })
                            })
                            .map(|i| group_exprs[i].clone())
                            .collect();
                        if common.is_empty() {
                            Partitioning::Single
                        } else {
                            Partitioning::Hash(common, workers)
                        }
                    } else {
                        Partitioning::Single
                    }
                } else {
                    Partitioning::Single
                };
                Some((part, default_groups.is_empty(), "Rollup"))
            }
            P::HashAgg {
                mode: HashAggMode::Final,
                group_exprs,
                default_groups,
                default_key_positions,
                ..
            } => Some((
                crate::planner::hash_or_single_partitioning(
                    group_exprs,
                    default_key_positions,
                    workers,
                ),
                default_groups.is_empty(),
                "Final aggregate",
            )),
            // The SQL binder groups windows with equal PARTITION BY and ORDER BY
            // into one stage. The physical planner preserves that expression list.
            // Pre-exchange local prefix pruning (`partial: true`) runs per-shard
            // before the shuffle and is followed by a global co-located Window.
            P::Window {
                window_exprs,
                partial: false,
                ..
            } => window_exprs.first().map(|w| {
                (
                    crate::planner::hash_or_single_partitioning(&w.partition_by, &[], workers),
                    true,
                    "Window",
                )
            }),
            P::Distinct {
                input,
                partial: false,
            } => Some((
                crate::planner::properties::row_partitioning(&input.schema_ref(), workers),
                true,
                "Distinct",
            )),
            _ => None,
        };
        if let Some((part, subset, operator)) = unary {
            let input = plan.unary_input_mut().expect("unary partition requirement");
            if !children[0].colocates(&input.schema_ref(), &part, subset) {
                enforce(&mut children, 0, input, part, operator)?;
            }
        } else {
            match &mut *plan {
                P::Filter { .. } | P::Project { .. } if children[0] == Distribution::Broadcast => {
                    return Ok(Distribution::Broadcast)
                }
                P::Union { inputs, .. } => {
                    for (i, input) in inputs.iter_mut().enumerate() {
                        if children[i] == Distribution::Broadcast {
                            enforce(
                                &mut children,
                                i,
                                input,
                                Partitioning::RoundRobin(workers),
                                "Union branch",
                            )?;
                        }
                    }
                }
                P::SetOperation { inputs, .. } => {
                    let requirements =
                        crate::planner::properties::set_partitions(inputs, &children, workers);
                    for (i, (input, part)) in inputs.iter_mut().zip(requirements).enumerate() {
                        if !children[i].satisfies(&input.schema_ref(), &part, false) {
                            enforce(&mut children, i, input, part, "Set operation")?;
                        }
                    }
                }
                P::HashJoin { .. } | P::AsofJoin { .. } => {
                    let (left, right, on, broadcast_right, broadcast_left) = match plan {
                        P::HashJoin {
                            left,
                            right,
                            on,
                            join_type,
                            ..
                        } => (
                            left,
                            right,
                            on,
                            !emits_build_after_probe(*join_type),
                            matches!(
                                join_type,
                                JoinType::Inner
                                    | JoinType::Right
                                    | JoinType::Cross
                                    | JoinType::RightSemi
                            ),
                        ),
                        P::AsofJoin {
                            left, right, on, ..
                        } => (left, right, on, true, false),
                        _ => unreachable!(),
                    };
                    let l = &children[0];
                    let r = &children[1];
                    let broadcast = (*r == Distribution::Broadcast
                        && *l != Distribution::Broadcast
                        && broadcast_right)
                        || (*l == Distribution::Broadcast
                            && *r != Distribution::Broadcast
                            && broadcast_left);
                    if !(broadcast || l == &Distribution::Single && r == &Distribution::Single) {
                        // Integer widths hash equal values to the same word. Decimal hashes
                        // normalize their scale before mixing. Other unequal types gather.
                        let compatible_types = |a: &goose_ir::DataType, b: &goose_ir::DataType| {
                            a == b
                                || a.is_integer() && b.is_integer()
                                || matches!(
                                    (a, b),
                                    (
                                        goose_ir::DataType::Decimal(..),
                                        goose_ir::DataType::Decimal(..)
                                    )
                                )
                        };
                        let compatible = on.iter().all(|(a, b)| {
                            a.data_type(&left.schema_ref())
                                .ok()
                                .zip(b.data_type(&right.schema_ref()).ok())
                                .is_some_and(|(a, b)| compatible_types(&a, &b))
                        });
                        let alignment = JoinAlignment::from_layouts(
                            (left, l.clone()),
                            (right, r.clone()),
                            if compatible { on } else { &[] },
                            workers,
                            true,
                            compatible_types,
                        );
                        for (idx, (input, keys)) in
                            [(left, alignment.left), (right, alignment.right)]
                                .into_iter()
                                .enumerate()
                        {
                            if let Some(keys) = keys {
                                let part = if keys.is_empty() {
                                    Partitioning::Single
                                } else {
                                    Partitioning::Hash(keys, workers)
                                };
                                enforce(&mut children, idx, input, part, "Join")?;
                            }
                        }
                    }
                }
                p if p.unary_input().is_some() && children[0] == Distribution::Broadcast => {
                    enforce(
                        &mut children,
                        0,
                        p.unary_input_mut().unwrap(),
                        Partitioning::RoundRobin(workers),
                        "Replicated operator input",
                    )?;
                }
                _ => {}
            }
        }
        Ok(distribution_from_children(plan, |i, _| children[i].clone()))
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::col;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;

    use super::*;

    #[test]
    fn window_distinct_and_set_require_colocated_rows() {
        use goose_ir::SetOp;
        use goose_ir::WindowExpr;
        use goose_ir::WindowFunc;
        let schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]);
        let source = P::ExchangeSource {
            exchange_id: 1,
            schema: schema.clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: None,
        };
        let window = P::Window {
            input: Box::new(source.clone()),
            partition_limit: None,
            partial: false,
            window_exprs: vec![WindowExpr {
                func: WindowFunc::RowNumber,
                args: vec![],
                partition_by: vec![col("k")],
                order_by: vec![],
                frame: None,
                filter: None,
                output_name: "rn".into(),
                data_type: DataType::Int64,
            }],
            schema: schema.clone(),
        };
        let distinct = P::Distinct {
            input: Box::new(source.clone()),
            partial: false,
        };
        let set = |op| P::SetOperation {
            inputs: vec![source.clone(), source.clone()],
            op,
            all: true,
            schema: schema.clone(),
        };
        for (mut plan, operator) in [
            (window, "Window"),
            (distinct, "Distinct"),
            (set(SetOp::Intersect), "Set operation"),
            (set(SetOp::Except), "Set operation"),
        ] {
            let layouts = Layouts::new(None, 0);
            let catalog = HashMap::new();
            let state = StageExchanges::new(&catalog, None);
            let mut run = |_: &P, _: u64, _: Partitioning| panic!("unexpected dispatch");
            layouts.publish(1, &Partitioning::RoundRobin(4), &source, Distribution::Any);
            let error = layouts
                .check_fragment(&mut plan, 4, &state, &mut run)
                .unwrap_err();
            assert!(error.message.starts_with(operator), "{}", error.message);
            layouts.publish(
                1,
                &Partitioning::Hash(vec![col("k")], 4),
                &source,
                Distribution::Any,
            );
            layouts
                .check_fragment(&mut plan, 4, &state, &mut run)
                .unwrap();
        }
    }

    #[test]
    fn missing_probe_exchange_needs_the_build_key_position() {
        let schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]);
        let source = |exchange_id| P::ExchangeSource {
            exchange_id,
            schema: schema.clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: None,
        };
        let mut join = P::HashJoin {
            left: Box::new(source(1)),
            right: Box::new(source(2)),
            on: vec![(col("k"), col("k"))],
            join_type: JoinType::Inner,
            null_equals_null: vec![],
            output_projection: None,
            filter: None,
            build_side: Default::default(),
            schema: schema.merge(&schema),
        };
        let layouts = Layouts::new(None, 0);
        let part = Partitioning::Hash(vec![col("k")], 4);
        layouts.publish(
            1,
            &Partitioning::RoundRobin(4),
            &source(1),
            Distribution::Any,
        );
        layouts.publish(2, &part, &source(2), Distribution::Any);
        let catalog = HashMap::new();
        let state = StageExchanges::new(&catalog, None);
        let mut run = |_: &P, _: u64, _: Partitioning| panic!("debug validation must not dispatch");
        let error = layouts
            .check_fragment(&mut join, 4, &state, &mut run)
            .unwrap_err();
        assert!(error
            .message
            .contains("Join requires an additional distributed exchange Hash"));
        layouts.publish(1, &part, &source(1), Distribution::Any);
        layouts
            .check_fragment(&mut join, 4, &state, &mut run)
            .unwrap();
        layouts.promoted(2);
        layouts
            .check_fragment(&mut join, 4, &state, &mut run)
            .unwrap();
    }

    #[test]
    fn partial_window_and_prefix_colocated_rollup_validate_soundly() {
        use goose_ir::AggFunc;
        use goose_ir::ScalarValue;
        use goose_ir::SortExpr;
        use goose_ir::WindowExpr;
        use goose_ir::WindowFunc;

        let schema = Schema::new(vec![
            Field::new("k0", DataType::Int64, true),
            Field::new("k1", DataType::Int64, true),
            Field::new("k2", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]);
        let source = P::ExchangeSource {
            exchange_id: 1,
            schema: schema.clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: None,
        };
        let layouts = Layouts::new(None, 0);
        let catalog = HashMap::new();
        let state = StageExchanges::new(&catalog, None);
        let mut run = |_: &P, _: u64, _: Partitioning| panic!("unexpected dispatch");

        // 1. Pre-exchange partial Window passes over unpartitioned RoundRobin input.
        layouts.publish(1, &Partitioning::RoundRobin(4), &source, Distribution::Any);
        let win_expr = WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![col("k0")],
            order_by: vec![SortExpr::new(col("v"), false, false)],
            frame: None,
            filter: None,
            output_name: "rk".into(),
            data_type: DataType::Int64,
        };
        let mut partial_win = P::Window {
            input: Box::new(source.clone()),
            window_exprs: vec![win_expr],
            partition_limit: Some(5),
            partial: true,
            schema: schema.merge(&Schema::new(vec![Field::new("rk", DataType::Int64, false)])),
        };
        layouts
            .check_fragment(&mut partial_win, 4, &state, &mut run)
            .unwrap();

        // 2. Prefix-colocated Rollup passes when Expand retains [k0, k1] and input is Hash([k0,
        //    k1]).
        let expand_schema = Schema::new(vec![
            Field::new("k0", DataType::Int64, true),
            Field::new("k1", DataType::Int64, true),
            Field::new("k2", DataType::Int64, true),
            Field::new("gid", DataType::Int64, false),
            Field::new("v", DataType::Int64, true),
        ]);
        let lower_expand = P::Expand {
            input: Box::new(source.clone()),
            projections: vec![
                vec![
                    col("k0"),
                    col("k1"),
                    col("k2"),
                    goose_ir::lit(0i64),
                    col("v"),
                ],
                vec![
                    col("k0"),
                    col("k1"),
                    goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                    goose_ir::lit(1i64),
                    col("v"),
                ],
            ],
            schema: expand_schema.clone(),
        };
        let agg_expr = goose_ir::Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        };
        let mut lower_rollup = P::HashAgg {
            input: Box::new(lower_expand),
            group_exprs: vec![col("k0"), col("k1"), col("k2"), col("gid")],
            aggr_exprs: vec![agg_expr.clone()],
            mode: HashAggMode::Rollup,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: expand_schema.clone(),
        };
        // RoundRobin fails; Hash([k0, k1], 4) passes.
        let err = layouts
            .check_fragment(&mut lower_rollup, 4, &state, &mut run)
            .unwrap_err();
        assert!(err.message.starts_with("Rollup"), "{}", err.message);
        layouts.publish(
            1,
            &Partitioning::Hash(vec![col("k0"), col("k1")], 4),
            &source,
            Distribution::Any,
        );
        layouts
            .check_fragment(&mut lower_rollup, 4, &state, &mut run)
            .unwrap();

        // 3. Full Rollup including grand-total row fails on Hash([k0, k1], 4) and requires Single.
        let full_expand = P::Expand {
            input: Box::new(source),
            projections: vec![
                vec![
                    col("k0"),
                    col("k1"),
                    col("k2"),
                    goose_ir::lit(0i64),
                    col("v"),
                ],
                vec![
                    goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                    goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                    goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                    goose_ir::lit(1i64),
                    col("v"),
                ],
            ],
            schema: expand_schema.clone(),
        };
        let mut full_rollup = P::HashAgg {
            input: Box::new(full_expand),
            group_exprs: vec![col("k0"), col("k1"), col("k2"), col("gid")],
            aggr_exprs: vec![agg_expr],
            mode: HashAggMode::Rollup,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: expand_schema.clone(),
        };
        let err = layouts
            .check_fragment(&mut full_rollup, 4, &state, &mut run)
            .unwrap_err();
        assert!(err.message.starts_with("Rollup"), "{}", err.message);

        // 4. RollupPrunedPartial requires prefix co-location only for `0..complete_levels`.
        let pruned_expand = P::Expand {
            input: Box::new(P::ExchangeSource {
                exchange_id: 1,
                schema: schema.clone(),
                has_filter_or_reduction: false,
                estimated_base_rows: None,
            }),
            projections: vec![
                vec![
                    col("k0"),
                    col("k1"),
                    col("k2"),
                    goose_ir::lit(0i64),
                    col("v"),
                ],
                vec![
                    col("k0"),
                    col("k1"),
                    goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                    goose_ir::lit(1i64),
                    col("v"),
                ],
                vec![
                    goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                    goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                    goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                    goose_ir::lit(2i64),
                    col("v"),
                ],
            ],
            schema: expand_schema.clone(),
        };
        let mut pruned_rollup = P::HashAgg {
            input: Box::new(pruned_expand),
            group_exprs: vec![col("k0"), col("k1"), col("k2"), col("gid")],
            aggr_exprs: vec![goose_ir::Expr::Aggregate {
                func: AggFunc::Sum,
                args: vec![col("v")],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
            }],
            mode: HashAggMode::RollupPrunedPartial(Box::new(
                crate::operators::hash_agg::RollupPruneSpec {
                    final_schema: expand_schema.clone(),
                    complete_levels: 2,
                    window_exprs: vec![WindowExpr {
                        func: WindowFunc::Rank,
                        args: vec![],
                        partition_by: vec![col("k0")],
                        order_by: vec![SortExpr::new(col("v"), false, false)],
                        frame: None,
                        filter: None,
                        output_name: "rk".into(),
                        data_type: DataType::Int64,
                    }],
                    partition_limit: 5,
                },
            )),
            default_groups: vec![],
            default_key_positions: vec![],
            schema: expand_schema,
        };
        // Still published as Hash([k0, k1], 4): passes because complete_levels=2 keeps [k0, k1].
        layouts
            .check_fragment(&mut pruned_rollup, 4, &state, &mut run)
            .unwrap();
        // RoundRobin fails.
        let rr_src = P::ExchangeSource {
            exchange_id: 1,
            schema,
            has_filter_or_reduction: false,
            estimated_base_rows: None,
        };
        layouts.publish(1, &Partitioning::RoundRobin(4), &rr_src, Distribution::Any);
        let err = layouts
            .check_fragment(&mut pruned_rollup, 4, &state, &mut run)
            .unwrap_err();
        assert!(err.message.starts_with("Rollup"), "{}", err.message);
    }
}

#[cfg(test)]
#[path = "stage_layout_properties.rs"]
mod algebra_tests;
