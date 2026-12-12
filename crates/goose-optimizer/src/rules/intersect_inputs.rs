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

//! Shrink highly repetitive inputs before materializing an INTERSECT DISTINCT.
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::SetOp;
use goose_ir::StatisticsProvider;
use goose_ir::Transformed;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::stats::cardinality::distinct_tuple_bound;
use goose_ir::stats::cardinality::estimate_cardinality;

use crate::OptimizerRule;

pub(crate) struct IntersectInputs;

impl OptimizerRule for IntersectInputs {
    fn name(&self) -> &'static str {
        "IntersectInputs"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), IrError> {
        Ok((plan, false))
    }

    fn optimize_with_stats(
        &self,
        plan: LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
    ) -> Result<(LogicalPlan, bool), IrError> {
        let Some(stats) = stats else {
            return Ok((plan, false));
        };
        let result = goose_ir::transform_plan_up(plan, &mut |mut node| {
            let LogicalPlan::SetOperation {
                op: SetOp::Intersect,
                all: false,
                inputs,
                ..
            } = &mut node
            else {
                return Ok(Transformed::no(node));
            };
            let mut changed = false;
            for input in inputs {
                if matches!(
                    input,
                    LogicalPlan::Distinct { .. } | LogicalPlan::SetOperation { all: false, .. }
                ) || !input
                    .schema_ref()
                    .fields
                    .iter()
                    .all(|f| is_substitutable_eq_type(&f.data_type))
                {
                    continue;
                }
                let Some(groups) = distinct_tuple_bound(input, stats) else {
                    continue;
                };
                // A separate hash pass must at least halve the rows retained and
                // rehashed by the binary set operator. Unknown domains keep the old plan.
                if estimate_cardinality(input, Some(stats)).est_rows > 2.0 * groups as f64 {
                    *input = LogicalPlan::Distinct {
                        input: Box::new(input.take()),
                    };
                    changed = true;
                }
            }
            Ok(Transformed {
                data: node,
                transformed: changed,
            })
        })?;
        Ok((result.data, result.transformed))
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::col;

    use super::*;
    use crate::test_utils::MockStats;
    use crate::test_utils::count_nodes;
    use crate::test_utils::inner_join;
    use crate::test_utils::project;
    use crate::test_utils::scan;

    #[test]
    fn unknown_tuple_domain_keeps_the_original_input() {
        // Catalog statistics exist for the fact but not the projected dimension.
        let stats = MockStats::rows([("sales", 40_000)]);
        let projected = project(
            inner_join(
                scan("sales", &["sku"]),
                scan("items", &["id", "tag"]),
                vec![(col("sku"), col("id"))],
            ),
            vec![col("tag")],
        );
        let plan = LogicalPlan::SetOperation {
            op: SetOp::Intersect,
            all: false,
            schema: projected.schema(),
            inputs: vec![projected.clone(), projected],
        };
        let (optimized, changed) = IntersectInputs
            .optimize_with_stats(plan.clone(), Some(&stats))
            .unwrap();
        assert!(!changed);
        assert_eq!(optimized, plan);
    }

    #[test]
    fn only_shrinks_repetitive_inputs_of_distinct_intersections() {
        let stats = MockStats::rows([("sales", 40_000), ("items", 100)])
            .with_ndvs([("sales", "sku", 100), ("items", "id", 100)]);
        let sale_tags = project(
            inner_join(
                scan("sales", &["sku"]),
                scan("items", &["id", "tag"]),
                vec![(col("sku"), col("id"))],
            ),
            vec![col("tag")],
        );
        let domain = scan("items", &["tag"]);
        for (op, all, expected) in [
            (SetOp::Intersect, false, 1),
            (SetOp::Intersect, true, 0),
            (SetOp::Except, false, 0),
            (SetOp::Except, true, 0),
        ] {
            let plan = LogicalPlan::SetOperation {
                op,
                all,
                inputs: vec![sale_tags.clone(), domain.clone()],
                schema: domain.schema(),
            };
            assert_eq!(
                IntersectInputs
                    .optimize_with_stats(plan.clone(), None)
                    .unwrap()
                    .0,
                plan
            );
            let (plan, _) = IntersectInputs
                .optimize_with_stats(plan, Some(&stats))
                .unwrap();
            assert_eq!(
                count_nodes(&plan, |p| matches!(p, LogicalPlan::Distinct { .. })),
                expected
            );
            assert!(
                !IntersectInputs
                    .optimize_with_stats(plan, Some(&stats))
                    .unwrap()
                    .1
            );
        }
    }
}
