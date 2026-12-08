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

//! Aggregate and distinct lowering.

use goose_ir::AggFunc;

use super::*;

impl PhysicalPlanner<'_> {
    #[expect(
        clippy::too_many_arguments,
        reason = "Mirrors LogicalPlan::Aggregate fields alongside planner state"
    )]
    pub(super) fn plan_aggregate(
        &self,
        input: &LogicalPlan,
        group_exprs: &[Expr],
        aggr_exprs: &[Expr],
        default_groups: &[Vec<ScalarValue>],
        schema: &Schema,
        num_workers: usize,
        sizes: &mut size::PlanSizer,
        preferred: &[Expr],
    ) -> exn::Result<PhysicalPlan, ExecError> {
        let positions =
            sizes.preferred_positions(preferred, group_exprs, input, schema, num_workers);
        let child_pref: Vec<Expr> =
            if num_workers > 1 && default_groups.is_empty() && !group_exprs.is_empty() {
                if !positions.is_empty() {
                    positions.iter().map(|&i| group_exprs[i].clone()).collect()
                } else {
                    group_exprs.to_vec()
                }
            } else {
                Vec::new()
            };
        let inp = self.plan_with_preference(input, num_workers, sizes, &child_pref)?;
        goose_ir::plan::validate_default_groups(default_groups, group_exprs, &inp.schema(), schema)
            .map_err(ExecError::from)?;
        if default_groups.is_empty() && !group_exprs.is_empty() {
            if let Some(key) = distinct_count_key(aggr_exprs) {
                // The compact grouped set needs a single table locally. Pair
                // materialization pays for itself when it reduces network rows
                // or the estimated working set requires spillable deduplication.
                if num_workers > 1
                    || self
                        .config
                        .memory_limit_bytes
                        .is_some_and(|limit| sizes.size(input).est_bytes >= (limit / 2) as u64)
                {
                    return plan_pair_count(inp, group_exprs, key, schema, num_workers, &positions);
                }
            }
        }
        let requires_single_phase = aggr_exprs.iter().any(|aggregate| {
            let expression = match aggregate {
                Expr::Alias { expr, .. } => expr.as_ref(),
                expression => expression,
            };
            matches!(expression, Expr::Aggregate { func, distinct, .. }
                if *distinct || func.is_holistic())
        });
        let already_partitioned = num_workers > 1
            && default_groups.is_empty()
            && !group_exprs.is_empty()
            && !Required::partition(
                hash_or_single_partitioning(group_exprs, &positions, num_workers),
                num_workers,
                true,
            )
            .needs_exchange(&inp);
        let (input, mode) = if let Some(eager) = eager::plan(
            &inp,
            group_exprs,
            aggr_exprs,
            schema,
            num_workers,
            self.catalog,
            self.stats,
        )? {
            if num_workers > 1 && matches!(eager.1, HashAggMode::Final) {
                match try_split_distributed_rollup(
                    eager.0,
                    input,
                    group_exprs,
                    default_groups,
                    schema,
                    num_workers,
                    sizes,
                ) {
                    RollupSplit::Split(split_plan) => return Ok(split_plan),
                    RollupSplit::Unchanged(original) => (original, eager.1),
                }
            } else {
                eager
            }
        } else if num_workers == 1 || requires_single_phase || already_partitioned {
            (inp, HashAggMode::Single)
        } else {
            let (partial, _) = partial(inp, group_exprs.to_vec(), aggr_exprs, None)?;
            (partial, HashAggMode::Final)
        };
        let keys = if matches!(mode, HashAggMode::Single) {
            group_exprs.to_vec()
        } else {
            input.schema().fields[..group_exprs.len()]
                .iter()
                .map(col_ref)
                .collect()
        };
        let input = if num_workers > 1 {
            let partitioning = hash_or_single_partitioning(&keys, &positions, num_workers);
            Required::partition(partitioning, num_workers, default_groups.is_empty()).enforce(input)
        } else {
            input
        };
        Ok(PhysicalPlan::HashAgg {
            input: Box::new(input),
            group_exprs: keys,
            aggr_exprs: aggr_exprs.to_vec(),
            default_groups: default_groups.to_vec(),
            default_key_positions: default_key_positions(default_groups, &positions),
            mode,
            schema: schema.clone(),
        })
    }
}

// The inner grouping retains the NULL pair, so a group containing only NULL
// still reaches the outer COUNT with the correct result of zero.
fn distinct_count_key(aggregates: &[Expr]) -> Option<&Expr> {
    let [aggregate] = aggregates else {
        return None;
    };
    let agg = match aggregate {
        Expr::Alias { expr, .. } => expr.as_ref(),
        other => other,
    };
    let Expr::Aggregate {
        func: AggFunc::Count,
        args,
        distinct: true,
        filter: None,
        order_by,
        ..
    } = agg
    else {
        return None;
    };
    let [key @ Expr::Column { .. }] = args.as_slice() else {
        return None;
    };
    order_by.is_empty().then_some(key)
}

fn plan_pair_count(
    input: PhysicalPlan,
    groups: &[Expr],
    key: &Expr,
    output: &Schema,
    workers: usize,
    positions: &[usize],
) -> exn::Result<PhysicalPlan, ExecError> {
    let keys: Vec<_> = groups.iter().chain(std::iter::once(key)).cloned().collect();
    let input_schema = input.schema();
    let fields = keys
        .iter()
        .enumerate()
        .map(|(i, e)| {
            e.to_field(&input_schema).map(|f| {
                f.with_name(format!("__pair_key_{i}"))
                    .with_id(next_column_id())
            })
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(ExecError::from)?;
    let pair_schema = Schema::new(fields);
    let bound: Vec<_> = pair_schema.fields.iter().map(col_ref).collect();
    let aggregate = |input, keys| PhysicalPlan::HashAgg {
        input: Box::new(input),
        group_exprs: keys,
        aggr_exprs: vec![],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: pair_schema.clone(),
    };
    let mut pairs = aggregate(input, keys);
    if workers > 1 {
        // Partition by the outer groups. Both the final pair deduplication
        // and the subsequent count can then finish on the same worker.
        let dist = hash_or_single_partitioning(&bound[..groups.len()], positions, workers);
        let requirement = Required::partition(dist, workers, true);
        if requirement.needs_exchange(&pairs) {
            pairs = aggregate(requirement.enforce(pairs), bound.clone());
        }
    }
    Ok(PhysicalPlan::HashAgg {
        input: Box::new(pairs),
        group_exprs: bound[..groups.len()].to_vec(),
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Count,
            args: vec![bound[groups.len()].clone()],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
        }],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: output.clone(),
    })
}

pub(super) fn partial(
    input: PhysicalPlan,
    keys: Vec<Expr>,
    args: &[Expr],
    reserved: Option<&Schema>,
) -> exn::Result<(PhysicalPlan, Vec<Field>), ExecError> {
    let schema = input.schema();
    let mut fields = keys
        .iter()
        .map(|e| {
            let mut f = e.to_field(&schema)?;
            if !f.column_id().is_bound() {
                f = f.with_id(next_column_id());
            }
            Ok::<_, goose_ir::IrError>(f)
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(ExecError::from)?;
    let mut states = vec![];
    let mut suffix = 0;
    for (i, expr) in args.iter().enumerate() {
        for mut f in AggSpec::from_expr(expr, &schema)?.partial_fields(i) {
            if let Some(reserved) = reserved {
                loop {
                    f.name = format!("__partial_state_{suffix}");
                    suffix += 1;
                    if reserved.index_of(&f.name).is_none()
                        && !fields.iter().any(|k| k.name == f.name)
                    {
                        break;
                    }
                }
                f = f.with_id(next_column_id());
            }
            states.push(f);
        }
    }
    fields.extend_from_slice(&states);
    Ok((
        PhysicalPlan::HashAgg {
            input: Box::new(input),
            group_exprs: keys,
            aggr_exprs: args.to_vec(),
            mode: if reserved.is_some() && args.is_empty() {
                HashAggMode::Single
            } else {
                HashAggMode::Partial
            },
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(fields),
        },
        states,
    ))
}

pub(super) fn plan_distinct(input: PhysicalPlan, num_workers: usize) -> PhysicalPlan {
    Required::distinct(&input.schema(), num_workers).enforce(input)
}

/// Split a distributed prefix-chain `ROLLUP(k_0, ..., k_{m-1})` at a balanced
/// prefix `k_0..k_{p-1}` (`2 <= p < m`) so:
/// - the level-0 partial aggregate is shuffled ONCE by `Hash(k_0..k_{p-1})` instead of expanding
///   all rollup levels before the exchange;
/// - lower levels `0..=(m-p)` (which all retain `k_0..k_{p-1}`, typically >99% of output rows)
///   execute a direct co-located `HashAggMode::Rollup` with no redundant `RollupPartial` expansion
///   or `HashAgg(Final)` re-hashing;
/// - only the tiny upper levels `(m-p+1)..=m` run `RollupPartial -> Exchange -> Final` from the
///   same local shared CTE of the level-0 partial aggregate.
enum RollupSplit {
    Split(PhysicalPlan),
    Unchanged(PhysicalPlan),
}

fn try_split_distributed_rollup(
    stream: PhysicalPlan,
    logical_input: &LogicalPlan,
    logical_groups: &[Expr],
    default_groups: &[Vec<ScalarValue>],
    schema: &Schema,
    num_workers: usize,
    sizes: &size::PlanSizer,
) -> RollupSplit {
    let split_prefix_len = {
        let PhysicalPlan::HashAgg {
            input: expand_box,
            group_exprs: rollup_keys,
            mode: HashAggMode::RollupPartial(_),
            ..
        } = &stream
        else {
            return RollupSplit::Unchanged(stream);
        };
        let PhysicalPlan::Expand { projections, .. } = expand_box.as_ref() else {
            return RollupSplit::Unchanged(stream);
        };
        let key_len = rollup_keys.len();
        if projections.len() < 4 || logical_groups.len() != key_len {
            return RollupSplit::Unchanged(stream);
        }
        let positions: Vec<usize> = (0..key_len)
            .filter(|&i| matches!(projections[0].get(i), Some(Expr::Column { .. })))
            .collect();
        if positions.len() < 3 {
            return RollupSplit::Unchanged(stream);
        }
        let min_exact = (num_workers as u64).saturating_mul(16).max(128);
        let min_fallback = (num_workers as u64).saturating_mul(8).max(64);
        let mut chosen = None;
        for p in 2..positions.len() {
            let max_exact = positions[..p]
                .iter()
                .filter_map(|&pos| {
                    let mut d = sizes.ndv(logical_input, &logical_groups[pos])?;
                    if schema.field(pos).data_type == DataType::Boolean {
                        d = d.min(3);
                    }
                    Some(d)
                })
                .max()
                .unwrap_or(0);
            if max_exact >= min_exact {
                chosen = Some(p);
                break;
            }
        }
        if chosen.is_none() {
            let p = 3.min(positions.len() - 1);
            let max_fb = positions[..p]
                .iter()
                .filter_map(|&pos| {
                    sizes.preferred_key_domain(
                        logical_input,
                        &logical_groups[pos],
                        &schema.field(pos).data_type,
                    )
                })
                .max()
                .unwrap_or(0);
            if max_fb >= min_fallback {
                chosen = Some(p);
            }
        }
        let Some(p) = chosen else {
            return RollupSplit::Unchanged(stream);
        };
        // Every default group (empty-input grand total) must land in the upper branch.
        let defaults_in_upper = default_groups.iter().all(|row| {
            positions[..p]
                .iter()
                .any(|&pos| row.get(pos).is_some_and(ScalarValue::is_null))
        });
        if !defaults_in_upper {
            return RollupSplit::Unchanged(stream);
        }
        let split_at = projections
            .iter()
            .position(|set| {
                positions[..p]
                    .iter()
                    .any(|&pos| set.get(pos) != projections[0].get(pos))
            })
            .unwrap_or(projections.len());
        if split_at < 2 || projections.len().saturating_sub(split_at) < 2 {
            return RollupSplit::Unchanged(stream);
        }
        let lower_ok =
            crate::operators::hash_agg::rollup::prefix_chain(&projections[..split_at], key_len);
        let upper_ok =
            crate::operators::hash_agg::rollup::prefix_chain(&projections[split_at..], key_len);
        if !lower_ok || !upper_ok {
            return RollupSplit::Unchanged(stream);
        }
        (p, split_at, positions)
    };

    let (p, split_at, positions) = split_prefix_len;
    let PhysicalPlan::HashAgg {
        input: expand_box,
        group_exprs: rollup_keys,
        aggr_exprs: rollup_aggs,
        mode: HashAggMode::RollupPartial(result_types),
        schema: states_schema,
        ..
    } = stream
    else {
        unreachable!()
    };
    let PhysicalPlan::Expand {
        input: partial_level0,
        mut projections,
        schema: expand_schema,
    } = *expand_box
    else {
        unreachable!()
    };
    let prefix_exprs: Vec<Expr> = positions[..p]
        .iter()
        .map(|&pos| projections[0][pos].clone())
        .collect();
    let upper_sets = projections.split_off(split_at);
    let lower_sets = projections;
    let cte_schema = partial_level0.schema();
    let cte_id = 0u64;
    let cte_ref_lower = PhysicalPlan::CteRef {
        id: cte_id,
        schema: cte_schema.clone(),
        partitioning: None,
    };
    let cte_ref_upper = PhysicalPlan::CteRef {
        id: cte_id,
        schema: cte_schema,
        partitioning: None,
    };

    let lower_exchange = PhysicalPlan::Exchange {
        input: Box::new(cte_ref_lower),
        partitioning: Partitioning::Hash(prefix_exprs, num_workers),
    };
    let lower_expand = PhysicalPlan::Expand {
        input: Box::new(lower_exchange),
        projections: lower_sets,
        schema: expand_schema.clone(),
    };
    let lower_rollup = PhysicalPlan::HashAgg {
        input: Box::new(lower_expand),
        group_exprs: rollup_keys.clone(),
        aggr_exprs: rollup_aggs.clone(),
        mode: HashAggMode::Rollup,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: schema.clone(),
    };

    let upper_expand = PhysicalPlan::Expand {
        input: Box::new(cte_ref_upper),
        projections: upper_sets,
        schema: expand_schema,
    };
    let upper_partial = PhysicalPlan::HashAgg {
        input: Box::new(upper_expand),
        group_exprs: rollup_keys.clone(),
        aggr_exprs: rollup_aggs.clone(),
        mode: HashAggMode::RollupPartial(result_types),
        default_groups: vec![],
        default_key_positions: vec![],
        schema: states_schema,
    };
    let upper_exchange = PhysicalPlan::Exchange {
        input: Box::new(upper_partial),
        partitioning: Partitioning::Hash(rollup_keys.clone(), num_workers),
    };
    let upper_final = PhysicalPlan::HashAgg {
        input: Box::new(upper_exchange),
        group_exprs: rollup_keys,
        aggr_exprs: rollup_aggs,
        mode: HashAggMode::Final,
        default_groups: default_groups.to_vec(),
        default_key_positions: vec![],
        schema: schema.clone(),
    };

    RollupSplit::Split(PhysicalPlan::WithCtes {
        ctes: vec![PhysicalCteDef {
            id: cte_id,
            plan: *partial_level0,
        }],
        body: Box::new(PhysicalPlan::Union {
            inputs: vec![lower_rollup, upper_final],
            schema: schema.clone(),
        }),
    })
}
