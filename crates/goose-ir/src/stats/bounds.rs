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

use std::collections::BTreeMap;

use stacksafe::stacksafe;

use crate::split_conjunction;
use crate::BinaryOp;
use crate::DataType;
use crate::Expr;
use crate::ScalarValue;
use crate::Schema;

#[stacksafe]
fn arms<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr {
        left,
        op: BinaryOp::Or,
        right,
        ..
    } = expr
    {
        arms(left, out);
        arms(right, out);
    } else {
        out.push(expr);
    }
}

pub fn disjunction_arms(expr: &Expr) -> Vec<&Expr> {
    let mut out = Vec::new();
    arms(expr, &mut out);
    out
}
pub fn column_literal<'a>(a: &'a Expr, b: &'a Expr) -> Option<(&'a Expr, &'a ScalarValue)> {
    match (a, b) {
        (c @ Expr::Column { .. }, Expr::Literal(v)) => Some((c, v)),
        _ => None,
    }
}

// Only compare literals in the column's own SQL domain. Inclusive bounds
// deliberately overapproximate strict inequalities.
#[derive(Default)]
struct Range {
    low: Option<ScalarValue>,
    high: Option<ScalarValue>,
}

fn bound_literal(val: &ScalarValue, target: &DataType) -> Option<ScalarValue> {
    let from = val.data_type();
    if val.is_null()
        || matches!(val, ScalarValue::Float32(x) if !x.is_finite())
        || matches!(val, ScalarValue::Float64(x) if !x.is_finite())
    {
        return None;
    }
    if &from == target {
        return Some(val.clone());
    }
    // Compare in an exact domain: an integer-to-float comparison itself can round.
    let exact = |dt: &DataType| dt.is_integer() || matches!(dt, DataType::Decimal(..));
    if !exact(&from) || !exact(target) {
        return None;
    }
    let cast = val.cast_to(target).ok()?;
    cast.sql_partial_cmp(val)
        .is_some_and(|ord| ord.is_eq())
        .then_some(cast)
}

/// Inclusive per-column bounds implied by all arms of a disjunction or an IN list.
pub fn scan_bounds(expr: &Expr, schema: &Schema) -> Vec<Expr> {
    if !matches!(
        expr,
        Expr::BinaryExpr {
            op: BinaryOp::Or,
            ..
        } | Expr::InList { negated: false, .. }
    ) {
        return Vec::new();
    }
    let branches = disjunction_arms(expr);
    let mut common: Option<BTreeMap<usize, Range>> = None;
    for arm in branches {
        let mut ranges: BTreeMap<usize, Range> = BTreeMap::new();
        let field_idx = |col: &Expr| {
            let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = col
            else {
                return None;
            };
            schema.resolve_column(*id, qualifier.as_deref(), name)
        };
        let mut add = |col: &Expr, val: &ScalarValue, lower: bool, upper: bool| {
            let Some(idx) = field_idx(col) else { return };
            let field = &schema.fields[idx];
            let Some(val) = bound_literal(val, &field.data_type) else {
                return;
            };
            let range = ranges.entry(idx).or_default();
            if lower && range.low.as_ref().is_none_or(|v| &val > v) {
                range.low = Some(val.clone());
            }
            if upper && range.high.as_ref().is_none_or(|v| &val < v) {
                range.high = Some(val);
            }
        };
        for term in split_conjunction(arm.clone()) {
            match &term {
                Expr::BinaryExpr {
                    left, op, right, ..
                } => {
                    let lower = matches!(op, BinaryOp::Eq | BinaryOp::Gt | BinaryOp::GtEq);
                    let upper = matches!(op, BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq);
                    if let Some((c, v)) = column_literal(left, right) {
                        add(c, v, lower, upper);
                    } else if let Some((c, v)) = column_literal(right, left) {
                        add(c, v, upper, lower);
                    }
                }
                Expr::Between {
                    expr,
                    low,
                    high,
                    negated: false,
                } => {
                    if let Expr::Literal(v) = low.as_ref() {
                        add(expr, v, true, false);
                    }
                    if let Expr::Literal(v) = high.as_ref() {
                        add(expr, v, false, true);
                    }
                }
                Expr::InList {
                    expr,
                    list,
                    negated: false,
                } => {
                    let Some(idx) = field_idx(expr) else {
                        continue;
                    };
                    let field = &schema.fields[idx];
                    let mut values = Vec::new();
                    let bounded = list.iter().all(|item| {
                        let Expr::Literal(v) = item else { return false };
                        if v.is_null() {
                            return true;
                        }
                        if let Some(v) = bound_literal(v, &field.data_type) {
                            values.push(v);
                            true
                        } else {
                            false
                        }
                    });
                    if bounded {
                        if let (Some(low), Some(high)) = (values.iter().min(), values.iter().max())
                        {
                            add(expr, low, true, false);
                            add(expr, high, false, true);
                        }
                    }
                }
                _ => {}
            }
        }
        if let Some(shared) = &mut common {
            shared.retain(|key, a| {
                let Some(b) = ranges.remove(key) else {
                    return false;
                };
                a.low = a.low.take().zip(b.low).map(|(x, y)| x.min(y));
                a.high = a.high.take().zip(b.high).map(|(x, y)| x.max(y));
                a.low.is_some() || a.high.is_some()
            });
        } else {
            common = Some(ranges);
        }
    }
    let mut out = Vec::new();
    for (idx, range) in common.unwrap_or_default() {
        let col = crate::col_ref(&schema.fields[idx]);
        if let Some(v) = range.low {
            out.push(col.clone().gte(Expr::Literal(v)));
        }
        if let Some(v) = range.high {
            out.push(col.lte(Expr::Literal(v)));
        }
    }
    out
}
