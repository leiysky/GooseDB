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

use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Transformed;
use goose_ir::transform_plan_up;

use crate::OptimizerRule;

/// Combines adjacent `Filter` nodes and removes tautological (`true`) filters.
pub struct FilterMerge;

impl OptimizerRule for FilterMerge {
    fn name(&self) -> &'static str {
        "FilterMerge"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let res = transform_plan_up(plan, &mut |mut node| match &mut node {
            LogicalPlan::Filter { input, predicate } => {
                if matches!(
                    predicate,
                    goose_ir::Expr::Literal(ScalarValue::Boolean(true))
                ) {
                    return Ok(Transformed::yes(input.take()));
                }
                if matches!(
                    predicate,
                    goose_ir::Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_))
                ) {
                    let schema = input.schema();
                    return Ok(Transformed::yes(LogicalPlan::EmptyRelation {
                        produce_one_row: false,
                        schema,
                    }));
                }
                if let LogicalPlan::Filter {
                    input: inner_input,
                    predicate: inner_pred,
                } = input.as_mut()
                {
                    let inner_in = inner_input.take();
                    let merged_pred = inner_pred.take().and(predicate.take());
                    return Ok(Transformed::yes(LogicalPlan::Filter {
                        input: Box::new(inner_in),
                        predicate: merged_pred,
                    }));
                }
                Ok(Transformed::no(node))
            }
            _ => Ok(Transformed::no(node)),
        })?;
        Ok((res.data, res.transformed))
    }
}
