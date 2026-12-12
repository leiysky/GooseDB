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

use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Transformed;
use goose_ir::transform_plan_up;

use crate::OptimizerRule;

/// Bounds ordered input before dropping helper columns, and propagates plain limits to scans.
pub struct LimitPushdown;

impl OptimizerRule for LimitPushdown {
    fn name(&self) -> &'static str {
        "LimitPushdown"
    }

    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let res = transform_plan_up(plan, &mut |mut node| {
            let LogicalPlan::Limit {
                input,
                skip,
                fetch: Some(fetch),
            } = &mut node
            else {
                return Ok(Transformed::no(node));
            };
            if let LogicalPlan::TableScan(spec) = input.as_mut() {
                let next_limit = Some(spec.limit.map_or(*fetch, |prev| prev.min(*fetch)));
                if *skip == 0 && spec.limit != next_limit {
                    spec.limit = next_limit;
                    return Ok(Transformed::yes(node));
                }
                return Ok(Transformed::no(node));
            }
            // Column selection preserves row count and cannot introduce evaluation errors.
            // Keep the projection in place so the sort still sees its original input schema.
            let mut ordered = input.as_mut();
            while let LogicalPlan::Project {
                exprs,
                input: child,
                ..
            } = ordered
            {
                if !exprs.iter().all(|expr| matches!(expr, Expr::Column { .. })) {
                    return Ok(Transformed::no(node));
                }
                ordered = child.as_mut();
            }
            if let LogicalPlan::Sort {
                input: child,
                exprs,
            } = ordered
                && let Some(bound) = skip.checked_add(*fetch)
            {
                *ordered = LogicalPlan::TopN {
                    input: Box::new(child.take()),
                    exprs: std::mem::take(exprs),
                    fetch: bound,
                };
                return Ok(Transformed::yes(if *skip == 0 {
                    input.take()
                } else {
                    node
                }));
            }
            Ok(Transformed::no(node))
        })?;
        Ok((res.data, res.transformed))
    }
}
