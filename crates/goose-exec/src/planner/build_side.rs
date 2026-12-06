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

use goose_ir::properties::column_slot;
use goose_ir::BinaryOp;

use super::*;
use crate::engine::filter_lineage;

#[derive(Debug, Clone, Default)]
pub enum BuildSide {
    #[default]
    Right,
    Left(LeftBuild),
}

#[derive(Debug, Clone)]
pub enum LeftBuild {
    Witness(WitnessSpec),
    Membership {
        keys: Vec<(usize, String)>,
        base: u64,
        replay_bytes: usize,
    },
}

/// Adjacent existence filters preserve the same row (including duplicates). Before
/// pruning slots, place the more selective filter next to the candidate input.
#[stacksafe::stacksafe]
pub(super) fn order_witnesses(
    plan: &mut PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) {
    plan.for_each_child_mut(|child| order_witnesses(child, catalog));
    let PhysicalPlan::HashJoin { left, .. } = plan else {
        return;
    };
    let Some(inner) = witness_survival(left, catalog) else {
        return;
    };
    let Some(outer) = witness_survival(plan, catalog) else {
        return;
    };
    if outer >= inner {
        return;
    }
    let PhysicalPlan::HashJoin {
        left,
        right,
        build_side: outer_side,
        join_type,
        on,
        filter,
        null_equals_null,
        ..
    } = plan
    else {
        unreachable!()
    };
    let PhysicalPlan::HashJoin {
        build_side: inner_side,
        right: other,
        join_type: other_kind,
        on: other_keys,
        filter: other_filter,
        null_equals_null: other_nulls,
        ..
    } = left.as_mut()
    else {
        unreachable!()
    };
    // Witness slot mappings for this pair are selected after projection pruning.
    debug_assert!(matches!(inner_side, BuildSide::Right));
    debug_assert!(matches!(outer_side, BuildSide::Right));
    std::mem::swap(right, other);
    std::mem::swap(join_type, other_kind);
    std::mem::swap(on, other_keys);
    std::mem::swap(filter, other_filter);
    std::mem::swap(null_equals_null, other_nulls);
    order_witnesses(left, catalog);
}

fn witness_survival(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<f64> {
    use goose_ir::stats::estimate_join_cardinality_with_ndvs;
    use goose_ir::stats::CardinalityEstimate;
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        on,
        filter,
        schema,
        output_projection: None,
        ..
    } = plan
    else {
        return None;
    };
    // Restrict reordering to the validated integer comparison and infallible scan
    // expressions. Each predicate must bind to precisely the same candidate slots.
    let spec = WitnessSpec::plan(plan, catalog, Some(0.0))?;
    if !spec.can_filter_scan || *schema != left.schema() {
        return None;
    }
    let rows = |input: &PhysicalPlan| {
        Some(CardinalityEstimate {
            est_rows: super::cardinality::estimated_filter_rows(input, catalog)?,
            base_rows: super::cardinality::plan_base_rows(input, catalog)? as f64,
        })
    };
    let probe = rows(left)?;
    let ndv = |p, e| super::cardinality::key_ndv(p, super::cardinality::bare(e)?, catalog);
    let keys = [(ndv(left, &on[0].0), ndv(right, &on[0].1))];
    let result = estimate_join_cardinality_with_ndvs(
        probe,
        rows(right)?,
        *join_type,
        1,
        &keys,
        filter.as_ref(),
    );
    Some(result.est_rows / probe.est_rows.max(1.0))
}

pub(crate) fn prepare(plan: &mut PhysicalPlan, catalog: &HashMap<String, Arc<dyn TableSource>>) {
    select(plan, catalog, &HashMap::new());
}

#[stacksafe::stacksafe]
fn select(
    plan: &mut PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    ctes: &HashMap<u64, f64>,
) {
    if let PhysicalPlan::WithCtes {
        ctes: definitions,
        body,
    } = plan
    {
        let mut scoped = ctes.clone();
        for def in definitions {
            select(&mut def.plan, catalog, &scoped);
            if let Some(rows) = crate::engine::filter_rows(&def.plan, catalog, &scoped) {
                scoped.insert(def.id, rows);
            } else {
                scoped.remove(&def.id);
            }
        }
        select(body, catalog, &scoped);
        return;
    }
    plan.for_each_child_mut(|child| select(child, catalog, ctes));
    let PhysicalPlan::HashJoin {
        left,
        join_type: JoinType::LeftSemi | JoinType::LeftAnti | JoinType::Left,
        ..
    } = plan
    else {
        return;
    };
    let selected = crate::engine::filter_rows(left, catalog, ctes).and_then(|preserved| {
        WitnessSpec::plan(plan, catalog, Some(preserved))
            .map(LeftBuild::Witness)
            .or_else(|| membership(plan, catalog, preserved))
    });
    if let PhysicalPlan::HashJoin { build_side, .. } = plan {
        *build_side = selected.map_or(BuildSide::Right, BuildSide::Left);
    }
}

#[derive(Debug, Clone, Copy)]
pub struct WitnessSpec {
    pub(crate) left_key: usize,
    pub(crate) right_key: usize,
    pub(crate) left_value: usize,
    pub(crate) right_value: usize,
    pub(crate) comparison: BinaryOp,
    pub(crate) witness_rows: u64,
    pub(crate) candidate_rows: Option<usize>,
    pub(crate) candidate_width: usize,
    pub(crate) can_filter_scan: bool,
}

impl WitnessSpec {
    /// A two-column witness may be reduced on each shard before the existing
    /// hash exchange. The preserved owner still sees extrema from every shard.
    pub(crate) fn sharded(
        plan: &PhysicalPlan,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) -> Option<Self> {
        let spec = Self::plan(plan, catalog, None)?;
        (spec.can_filter_scan && spec.right_key != spec.right_value).then_some(spec)
    }

    pub(crate) fn summarize(&self, plan: PhysicalPlan) -> exn::Result<PhysicalPlan, ExecError> {
        let schema = plan.schema();
        let key = col_ref(schema.field(self.right_key));
        let value = col_ref(schema.field(self.right_value));
        let mut extrema = Vec::new();
        if matches!(
            self.comparison,
            BinaryOp::NotEq | BinaryOp::Gt | BinaryOp::GtEq
        ) {
            extrema.push(goose_ir::min(value.clone()));
        }
        if matches!(
            self.comparison,
            BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq
        ) {
            extrema.push(goose_ir::max(value));
        }
        let (mut partial, states) =
            super::aggregate::partial(plan, vec![key], &extrema, Some(&schema))?;
        // Every emitted group contains a row. With a required value, both
        // MIN and MAX are consequently required (the scalar aggregate admits
        // empty input, so its general state fields are conservatively nullable).
        if !schema.field(self.right_value).nullable {
            if let PhysicalPlan::HashAgg { schema, .. } = &mut partial {
                for state in &mut schema.fields[1..] {
                    state.nullable = false;
                }
            }
        }
        let key = col_ref(partial.schema().field(0));
        let mut projections: Vec<_> = states
            .iter()
            .map(|state| {
                let mut cols = vec![key.clone(), key.clone()];
                cols[self.right_value] = col_ref(state);
                cols
            })
            .collect();
        let input = Box::new(partial);
        Ok(if projections.len() == 1 {
            PhysicalPlan::Project {
                input,
                exprs: projections.pop().unwrap(),
                schema,
            }
        } else {
            PhysicalPlan::Expand {
                input,
                projections,
                schema,
            }
        })
    }

    fn plan(
        plan: &PhysicalPlan,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        preserved: Option<f64>,
    ) -> Option<Self> {
        let PhysicalPlan::HashJoin {
            left,
            right,
            on,
            filter:
                Some(Expr::BinaryExpr {
                    left: a,
                    op,
                    right: b,
                    ..
                }),
            join_type: JoinType::LeftSemi | JoinType::LeftAnti,
            null_equals_null,
            output_projection,
            ..
        } = plan
        else {
            return None;
        };
        let [(left_expr, right_expr)] = on.as_slice() else {
            return None;
        };
        if *op == BinaryOp::Eq
            || op.flip_comparison().is_none()
            || null_equals_null.iter().any(|&null_safe| null_safe)
            || output_projection
                .as_ref()
                .is_some_and(|(_, r)| !r.is_empty())
        {
            return None;
        }
        // TRY can contain arbitrary expressions, including sampling. Only prune through
        // projections and predicates whose evaluation cannot fail or observe the row set.
        let safe = |e: &Expr| e.is_infallible() && !e.any_expr(&mut |n| matches!(n, Expr::Try(_)));
        let mut can_filter_scan = true;
        let mut scan = if preserved.is_some() {
            right.as_ref()
        } else {
            let PhysicalPlan::Exchange {
                input,
                partitioning: Partitioning::Hash(_, _),
            } = right.as_ref()
            else {
                return None;
            };
            if input.schema().len() != 2 {
                return None;
            }
            input.as_ref()
        };
        loop {
            match scan {
                PhysicalPlan::Project { input, exprs, .. } => {
                    can_filter_scan &= exprs.iter().all(safe);
                    scan = input;
                }
                PhysicalPlan::Filter { input, predicate } => {
                    can_filter_scan &= safe(predicate);
                    scan = input;
                }
                _ => break,
            }
        }
        let PhysicalPlan::Scan { spec } = scan else {
            return None;
        };
        let witness_rows = super::cardinality::estimated_filter_rows(right, catalog)? as u64;
        if preserved.is_some_and(|n| !small_preserved(n, witness_rows as f64)) {
            return None;
        }
        let (l, r) = (left.schema(), right.schema());
        let left_key = column_slot(left_expr, &l)?;
        let right_key = column_slot(right_expr, &r)?;
        let joined = l.merge(&r);
        let (a, b) = (column_slot(a, &joined)?, column_slot(b, &joined)?);
        let (left_value, right_value, comparison) = if a < l.len() && b >= l.len() {
            (a, b - l.len(), *op)
        } else if b < l.len() && a >= l.len() {
            (b, a - l.len(), op.flip_comparison()?)
        } else {
            return None;
        };
        for (a, b) in [(left_key, right_key), (left_value, right_value)] {
            if l.field(a).data_type != r.field(b).data_type
                || !matches!(l.field(a).data_type, DataType::Int32 | DataType::Int64)
            {
                return None;
            }
        }
        Some(Self {
            left_key,
            right_key,
            left_value,
            right_value,
            comparison,
            witness_rows,
            candidate_rows: preserved.map(|rows| rows.ceil() as usize),
            candidate_width: l.nominal_row_bytes(),
            can_filter_scan: can_filter_scan
                && spec.limit.is_none()
                && spec.filters.iter().all(safe),
        })
    }
}

pub(crate) const FILTER_RATIO: u64 = 8;
pub(crate) fn selective(producer: f64, consumer: f64) -> bool {
    producer * (FILTER_RATIO as f64) < consumer
}

pub(crate) fn small_preserved(rows: f64, base: f64) -> bool {
    base >= 4096.0 && selective(rows, base)
}

pub(super) fn prepare_grouped_probe(
    plan: &mut PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    groups: f64,
) {
    if let Some(selected) = membership(plan, catalog, groups) {
        if let PhysicalPlan::HashJoin { build_side, .. } = plan {
            *build_side = BuildSide::Left(selected);
        }
    }
}

fn membership(
    p: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    preserved: f64,
) -> Option<LeftBuild> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        on,
        null_equals_null,
        ..
    } = p
    else {
        return None;
    };
    if null_equals_null.iter().any(|&flag| flag) {
        return None;
    }
    let base = crate::engine::plan_base_rows(right, catalog)?;
    let eligible = match join_type {
        JoinType::Inner => {
            matches!(
                left.as_ref(),
                PhysicalPlan::HashAgg {
                    mode: HashAggMode::Partial,
                    ..
                }
            ) && base >= 4096
                && super::cardinality::estimated_filter_rows(right, catalog)
                    .is_some_and(|rows| preserved < rows)
        }
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::Left => {
            small_preserved(preserved, base as f64)
        }
        _ => false,
    };
    if !eligible {
        return None;
    }
    let left_schema = left.schema();
    let right_schema = right.schema();
    if !on.iter().all(|(l, r)| {
        goose_function::expr_is_infallible(l, Some(&left_schema))
            && goose_function::expr_is_infallible(r, Some(&right_schema))
    }) {
        return None;
    }
    let keys: Vec<_> = on
        .iter()
        .enumerate()
        .filter_map(|(i, (probe, build))| {
            let dst = filter_lineage::column_index(build, &right_schema)?;
            let ty = &right_schema.field(dst).data_type;
            if probe.data_type(&left_schema).ok()? != *ty
                || !matches!(
                    ty,
                    DataType::Int32
                        | DataType::Date32
                        | DataType::Int64
                        | DataType::Utf8
                        | DataType::TimestampMicros
                        | DataType::Decimal(..)
                )
            {
                return None;
            }
            let name = filter_lineage::build_scan_column(right, dst)?;
            let left_domain = filter_lineage::column_index(probe, &left_schema)
                .and_then(|i| filter_lineage::origin(left, i))
                .and_then(|(p, name)| super::cardinality::key_ndv(p, &name, catalog));
            if let (Some(l), Some(r)) = (
                left_domain,
                filter_lineage::origin(right, dst)
                    .and_then(|(p, n)| super::cardinality::key_ndv(p, &n, catalog)),
            ) {
                // If the preserved keys cover nearly all of the build-side
                // domain, reversing pays to materialize them but saves few probes.
                let coverage = (preserved.min(l as f64) / (r.max(1) as f64)).min(1.0);
                if base as f64 * (1.0 - coverage) <= preserved {
                    return None;
                }
            }
            Some((i, name))
        })
        .collect();
    (!keys.is_empty()).then_some(LeftBuild::Membership {
        keys,
        base,
        replay_bytes: (preserved * left_schema.nominal_row_bytes() as f64) as usize,
    })
}

#[cfg(test)]
mod tests {
    use goose_ir::ScalarValue;

    use super::*;
    use crate::distributed::protocol::decode_physical_plan;
    use crate::distributed::protocol::encode_physical_plan;
    use crate::distributed::protocol::BufReader;
    use crate::distributed::protocol::BufWriter;
    use crate::Coordinator;
    use crate::ExecutionConfig;

    #[test]
    fn witness_extrema_merge_across_shards_and_preserve_duplicate_candidates() {
        let required = Field::new("k", DataType::Int32, false);
        for nullable in [true, false] {
            let schema = Schema::new(vec![
                required.clone(),
                Field::new("v", DataType::Int32, nullable),
            ]);
            let null = ScalarValue::Null(DataType::Int32);
            let row = |k, v: Option<i32>| {
                vec![
                    ScalarValue::Int32(k),
                    v.map_or_else(|| null.clone(), ScalarValue::Int32),
                ]
            };
            let mut shards = [
                vec![row(1, Some(7)), row(2, Some(5)), row(4, Some(6))],
                vec![row(1, Some(9)), row(2, Some(5)), row(4, Some(2))],
            ];
            if nullable {
                shards[0].extend([row(3, None), row(1, None)]);
            }
            for op in [
                BinaryOp::NotEq,
                BinaryOp::Lt,
                BinaryOp::LtEq,
                BinaryOp::Gt,
                BinaryOp::GtEq,
            ] {
                let spec = WitnessSpec {
                    left_key: 0,
                    right_key: 0,
                    left_value: 1,
                    right_value: 1,
                    comparison: op,
                    witness_rows: 0,
                    candidate_rows: None,
                    candidate_width: 0,
                    can_filter_scan: true,
                };
                let left = Schema::new(vec![
                    Field::new("p", DataType::Int32, true),
                    Field::new("x", DataType::Int32, true),
                ]);
                let candidates = PhysicalPlan::Values {
                    schema: left.clone(),
                    rows: vec![
                        row(1, Some(7)),
                        row(1, Some(7)),
                        row(2, Some(5)),
                        row(3, Some(1)),
                        row(4, None),
                        row(5, Some(3)),
                        vec![null.clone(), ScalarValue::Int32(7)],
                    ],
                };
                let plan = |summarize, join_type| PhysicalPlan::HashJoin {
                    left: Box::new(candidates.clone()),
                    right: Box::new(PhysicalPlan::Union {
                        schema: schema.clone(),
                        inputs: shards
                            .iter()
                            .map(|rows| {
                                let input = PhysicalPlan::Values {
                                    schema: schema.clone(),
                                    rows: rows.clone(),
                                };
                                if summarize {
                                    spec.summarize(input).unwrap()
                                } else {
                                    input
                                }
                            })
                            .collect(),
                    }),
                    join_type,
                    build_side: BuildSide::Right,
                    on: vec![(col("p"), col("k"))],
                    null_equals_null: vec![],
                    filter: Some(goose_ir::binary(col("x"), op, col("v"))),
                    schema: left.clone(),
                    output_projection: None,
                };
                let execute = |plan| {
                    let mut writer = BufWriter::new();
                    encode_physical_plan(&mut writer, &plan);
                    let decoded = decode_physical_plan(&mut BufReader::new(&writer.buf)).unwrap();
                    let (batches, _) = Coordinator::execute(
                        &decoded,
                        &ExecutionConfig::default(),
                        &HashMap::new(),
                    )
                    .unwrap();
                    let mut rows: Vec<_> = batches
                        .iter()
                        .flat_map(|batch| (0..batch.num_rows).map(|i| batch.get_row(i)))
                        .collect();
                    rows.sort_by_key(|row| format!("{row:?}"));
                    rows
                };
                for kind in [JoinType::LeftSemi, JoinType::LeftAnti] {
                    let expected = execute(plan(false, kind));
                    assert_eq!(execute(plan(true, kind)), expected);
                    if kind == JoinType::LeftSemi && op == BinaryOp::NotEq {
                        assert_eq!(expected, [row(1, Some(7)), row(1, Some(7))]);
                    }
                }
            }
        }
    }
}
