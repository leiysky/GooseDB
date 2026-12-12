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

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;
use goose_ir::properties::NumericBound;
use goose_ir::properties::expr_numeric_bound;
use goose_ir::stats::cardinality::estimate_with_evidence;

use super::JoinColumns;
use super::JoinSide;

pub(super) fn safe_equality(
    predicate: &Expr,
    left: &LogicalPlan,
    right: &LogicalPlan,
    columns: &JoinColumns,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
) -> bool {
    let Expr::BinaryExpr {
        left: a,
        op: BinaryOp::Eq,
        right: b,
        ..
    } = predicate
    else {
        return false;
    };
    if a.get_type() != b.get_type() || !a.get_type().is_integer() {
        return false;
    }
    [a, b].into_iter().all(|expr| {
        let input = match columns.side(expr) {
            JoinSide::Left => left,
            JoinSide::Right => right,
            _ => return false,
        };
        matches!(expr.as_ref(), Expr::Column { .. })
            || bounds(expr, input, definitions, stats).is_some()
    })
}

fn bounds(
    expr: &Expr,
    input: &LogicalPlan,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
) -> Option<(i128, i128)> {
    match expr_numeric_bound(expr, &input.schema_ref(), false, &|slot| {
        column_bounds(input, slot, definitions, stats).map(|(lo, hi)| NumericBound::Integer(lo, hi))
    })? {
        NumericBound::Integer(lo, hi) => Some((lo, hi)),
        NumericBound::Decimal(..) => None,
    }
}

#[stacksafe::stacksafe]
fn column_bounds(
    plan: &LogicalPlan,
    index: usize,
    definitions: &HashMap<u64, &LogicalPlan>,
    stats: Option<&dyn StatisticsProvider>,
) -> Option<(i128, i128)> {
    match plan {
        LogicalPlan::TableScan(spec) => {
            let schema = spec.projected_schema();
            stats?.integer_bounds(&spec.table_name, &schema.fields.get(index)?.name)
        }
        LogicalPlan::Window {
            input,
            window_exprs,
            ..
        } => {
            let inputs = input.schema_ref().len();
            if index < inputs {
                return column_bounds(input, index, definitions, stats);
            }
            if !window_exprs.get(index - inputs)?.func.is_rank() {
                return None;
            }
            let rows = estimate_with_evidence(input, stats, &HashMap::new(), |_| None);
            let limit = rows.output.upper_bound()?;
            // Only use exactly representable integer bounds.
            (limit >= 0.0 && limit < (1_u64 << 53) as f64).then_some((1, limit.ceil() as i128))
        }
        LogicalPlan::Project { input, exprs, .. } => {
            bounds(exprs.get(index)?, input, definitions, stats)
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            default_groups,
            ..
        } if default_groups.is_empty() => {
            bounds(group_exprs.get(index)?, input, definitions, stats)
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::SubqueryAlias { input, .. }
        | LogicalPlan::Limit { input, .. } => column_bounds(input, index, definitions, stats),
        LogicalPlan::Join {
            left,
            right,
            join_type: JoinType::Inner | JoinType::Cross,
            ..
        } => {
            let left_len = left.schema_ref().len();
            if index < left_len {
                column_bounds(left, index, definitions, stats)
            } else {
                column_bounds(right, index - left_len, definitions, stats)
            }
        }
        LogicalPlan::CteRef { id, .. } => {
            let mut scope = definitions.clone();
            let definition = scope.remove(id)?;
            column_bounds(definition, index, &scope, stats)
        }
        _ => None,
    }
}
