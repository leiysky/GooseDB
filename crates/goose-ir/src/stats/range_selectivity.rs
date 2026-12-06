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
use std::collections::BTreeMap;
use std::collections::HashSet;

use stacksafe::stacksafe;

use super::ColumnStatistics;
use crate::BinaryOp;
use crate::DataType;
use crate::Expr;
use crate::Field;
use crate::ScalarValue;
use crate::Schema;
use crate::UnaryOp;

/// Estimates conjunctions using column statistics and a fallback for terms without usable
/// statistics. Returns `None` when the caller can use its existing estimate for all terms.
pub fn estimate_filter_selectivity(
    filters: &[Expr],
    schema: &Schema,
    column_stats: impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    fallback: impl Fn(&Expr) -> f64,
) -> Option<f64> {
    with_frequency(filters, schema, column_stats, |_, _| None, fallback)
}

pub(super) fn with_frequency(
    filters: &[Expr],
    schema: &Schema,
    column_stats: impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    frequency: impl Fn(&Field, &ScalarValue) -> Option<f64>,
    fallback: impl Fn(&Expr) -> f64,
) -> Option<f64> {
    conjunction_fraction(filters, schema, &column_stats, &frequency, fallback)
}

/// Add branch estimates only when a common column equals a different non-NULL
/// literal in every arm. Disjointness is proven; selectivity inside each arm
/// still uses the existing estimates for conjunctions.
fn disjoint_branch_fraction(
    term: &Expr,
    schema: &Schema,
    column_stats: &impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    frequency: &impl Fn(&Field, &ScalarValue) -> Option<f64>,
) -> Option<f64> {
    let arms = super::bounds::disjunction_arms(term);
    if arms.len() < 2 {
        return None;
    }
    let mut discriminators = BTreeMap::<usize, HashSet<ScalarValue>>::new();
    for (i, arm) in arms.iter().enumerate() {
        let mut points = BTreeMap::new();
        for term in crate::split_conjunction((*arm).clone()) {
            let mut index = None;
            let Some(cond) = parse_condition(&term, schema, &mut index) else {
                continue;
            };
            if let Some((col_idx, value)) = index
                .filter(|&c| !schema.field(c).data_type.is_float())
                .zip(cond.exact_point())
            {
                points.insert(col_idx, value.clone());
            }
        }
        if i == 0 {
            discriminators.extend(points.into_iter().map(|(k, v)| (k, HashSet::from([v]))));
        } else {
            discriminators.retain(|k, values| points.remove(k).is_some_and(|v| values.insert(v)));
        }
        if discriminators.is_empty() {
            return None;
        }
    }
    let mut sum = 0.0;
    for arm in arms {
        let mut missing = false;
        sum += conjunction_fraction(
            std::slice::from_ref(arm),
            schema,
            column_stats,
            frequency,
            |_| {
                missing = true;
                1.0
            },
        )?;
        if missing {
            return None;
        }
    }
    Some(sum.min(1.0))
}

fn conjunction_fraction(
    filters: &[Expr],
    schema: &Schema,
    column_stats: &impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    frequency: &impl Fn(&Field, &ScalarValue) -> Option<f64>,
    mut fallback: impl FnMut(&Expr) -> f64,
) -> Option<f64> {
    let mut seen = HashSet::new();
    let mut columns = BTreeMap::<usize, (ColumnDistribution, Condition)>::new();
    let mut remaining = Vec::new();
    for term in filters.iter().cloned().flat_map(crate::split_conjunction) {
        if !seen.insert(term.clone()) {
            continue;
        }
        let mut column = None;
        let parsed = parse_condition(&term, schema, &mut column);
        let estimated = parsed.zip(column).and_then(|(condition, index)| {
            if let Some((dist, previous)) = columns.get_mut(&index) {
                if condition.uses_bounds() && dist.bounds.is_none() {
                    return None;
                }
                *previous = previous.and(&condition);
            } else {
                let field = schema.field(index);
                let (stats, rows) = column_stats(field)?;
                let dist = ColumnDistribution::new(stats, rows, field);
                if condition.uses_bounds() && dist.bounds.is_none() {
                    return None;
                }
                columns.insert(index, (dist, condition));
            }
            Some(())
        });
        if estimated.is_none() {
            remaining.push(term);
        }
    }
    let mut covered: HashSet<_> = columns.keys().map(|&idx| schema.field(idx).key()).collect();
    let mut used_stats = !columns.is_empty();
    let mut other = 1.0;
    for term in &remaining {
        let mut refs = HashSet::new();
        term.referenced_keys_in(schema, &mut refs);
        if let Some(fraction) = refs
            .is_disjoint(&covered)
            .then(|| disjoint_branch_fraction(term, schema, column_stats, frequency))
            .flatten()
        {
            covered.extend(refs);
            other *= fraction;
            used_stats = true;
        } else {
            other *= fallback(term);
        }
    }
    if !used_stats {
        return None;
    }
    Some(
        columns
            .into_iter()
            .fold(other, |selectivity, (index, (dist, condition))| {
                selectivity
                    * dist.selectivity(&condition, |value| frequency(schema.field(index), value))
            })
            .clamp(0.0, 1.0),
    )
}

#[derive(Clone, Debug)]
enum Cut {
    Start,
    Before(ScalarValue),
    After(ScalarValue),
    End,
}

impl Cut {
    fn cmp(&self, other: &Self) -> Ordering {
        use Cut::*;
        match (self, other) {
            (Start, Start) | (End, End) => Ordering::Equal,
            (Start, _) | (_, End) => Ordering::Less,
            (End, _) | (_, Start) => Ordering::Greater,
            (Before(a) | After(a), Before(b) | After(b)) => {
                // The parser has restricted each range to one SQL comparison domain.
                a.sql_partial_cmp(b)
                    .unwrap_or_else(|| a.cmp(b))
                    .then_with(|| matches!(self, After(_)).cmp(&matches!(other, After(_))))
            }
        }
    }
}

type Ranges = Vec<(Cut, Cut)>;

fn range(start: Cut, end: Cut) -> Ranges {
    vec![(start, end)]
}

fn intersection(a: &Ranges, b: &Ranges) -> Ranges {
    let (mut i, mut j) = (0, 0);
    let mut out = Vec::new();
    while let (Some((start_a, end_a)), Some((start_b, end_b))) = (a.get(i), b.get(j)) {
        let start = std::cmp::max_by(start_a, start_b, |a, b| a.cmp(b));
        let end = std::cmp::min_by(end_a, end_b, |a, b| a.cmp(b));
        if start.cmp(end).is_lt() {
            out.push((start.clone(), end.clone()));
        }
        match end_a.cmp(end_b) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => {
                i += 1;
                j += 1;
            }
        }
    }
    out
}

fn complement(ranges: &Ranges) -> Ranges {
    let mut out = Vec::new();
    let mut previous = &Cut::Start;
    for (start, end) in ranges {
        if previous.cmp(start).is_lt() {
            out.push((previous.clone(), start.clone()));
        }
        previous = end;
    }
    if previous.cmp(&Cut::End).is_lt() {
        out.push((previous.clone(), Cut::End));
    }
    out
}

fn union(a: &Ranges, b: &Ranges) -> Ranges {
    complement(&intersection(&complement(a), &complement(b)))
}

/// SQL conditions carry a separate false domain because an unknown remains unknown under NOT.
struct Condition {
    yes: Ranges,
    no: Ranges,
    null: Option<bool>,
}

impl Condition {
    fn and(&self, other: &Self) -> Self {
        let null = match (self.null, other.null) {
            (Some(false), _) | (_, Some(false)) => Some(false),
            (Some(true), Some(true)) => Some(true),
            _ => None,
        };
        Self {
            yes: intersection(&self.yes, &other.yes),
            no: union(&self.no, &other.no),
            null,
        }
    }

    fn not(self) -> Self {
        Self {
            yes: self.no,
            no: self.yes,
            null: self.null.map(|b| !b),
        }
    }

    fn is_null() -> Self {
        Self {
            yes: Vec::new(),
            no: range(Cut::Start, Cut::End),
            null: Some(true),
        }
    }

    fn uses_bounds(&self) -> bool {
        self.yes
            .iter()
            .chain(&self.no)
            .any(|(start, end)| !matches!((start, end), (Cut::Start, Cut::End)))
    }

    fn exact_point(&self) -> Option<&ScalarValue> {
        match (self.null, self.yes.as_slice()) {
            (Some(true), _) => None,
            (_, [(Cut::Before(a), Cut::After(b))]) if a == b => Some(a),
            _ => None,
        }
    }
}

fn column_field<'a>(
    expr: &Expr,
    schema: &'a Schema,
    column: &mut Option<usize>,
) -> Option<&'a Field> {
    let Expr::Column {
        id,
        qualifier,
        name,
        ..
    } = expr
    else {
        return None;
    };
    let index = schema.resolve_column(*id, qualifier.as_deref(), name)?;
    if column.is_some_and(|previous| previous != index) {
        return None;
    }
    *column = Some(index);
    Some(schema.field(index))
}

fn comparison_literal(value: &ScalarValue, target: &DataType) -> Option<ScalarValue> {
    let cast = value.cast_to(target).ok()?;
    cast.sql_partial_cmp(value)
        .is_some_and(Ordering::is_eq)
        .then_some(cast)
}

fn compare(op: BinaryOp, value: &Expr, target: &DataType) -> Option<Condition> {
    let Expr::Literal(value) = value else {
        return None;
    };
    if !matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
    ) {
        return None;
    }
    if value.is_null() {
        return Some(Condition {
            yes: Vec::new(),
            no: Vec::new(),
            null: None,
        });
    }
    let cast = comparison_literal(value, target)?;
    let yes = match op {
        BinaryOp::Eq | BinaryOp::NotEq => range(Cut::Before(cast.clone()), Cut::After(cast)),
        BinaryOp::Lt => range(Cut::Start, Cut::Before(cast)),
        BinaryOp::LtEq => range(Cut::Start, Cut::After(cast)),
        BinaryOp::Gt => range(Cut::After(cast), Cut::End),
        BinaryOp::GtEq => range(Cut::Before(cast), Cut::End),
        _ => return None,
    };
    let no = complement(&yes);
    let condition = Condition {
        yes,
        no,
        null: None,
    };
    Some(if op == BinaryOp::NotEq {
        condition.not()
    } else {
        condition
    })
}

#[stacksafe]
fn parse_condition(term: &Expr, schema: &Schema, column: &mut Option<usize>) -> Option<Condition> {
    match term {
        Expr::Alias { expr, .. } => parse_condition(expr, schema, column),
        Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            column_field(expr, schema, column)?;
            let condition = Condition::is_null();
            Some(if matches!(term, Expr::IsNotNull(_)) {
                condition.not()
            } else {
                condition
            })
        }
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            ..
        } => Some(parse_condition(expr, schema, column)?.not()),
        Expr::BinaryExpr {
            left, op, right, ..
        } => {
            if matches!(op, BinaryOp::And | BinaryOp::Or) {
                let a = parse_condition(left, schema, column)?;
                let b = parse_condition(right, schema, column)?;
                return Some(if *op == BinaryOp::And {
                    a.and(&b)
                } else {
                    a.not().and(&b.not()).not()
                });
            }
            if let Some(field) = column_field(left, schema, column) {
                compare(*op, right, &field.data_type)
            } else {
                let field = column_field(right, schema, column)?;
                let flipped = match op {
                    BinaryOp::Lt => BinaryOp::Gt,
                    BinaryOp::LtEq => BinaryOp::GtEq,
                    BinaryOp::Gt => BinaryOp::Lt,
                    BinaryOp::GtEq => BinaryOp::LtEq,
                    op => *op,
                };
                compare(flipped, left, &field.data_type)
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } if !list.is_empty() => {
            let field = column_field(expr, schema, column)?;
            if field.data_type.is_float() {
                return None;
            }
            let mut values = std::collections::BTreeSet::new();
            let mut has_null = false;
            for item in list {
                let Expr::Literal(value) = item else {
                    return None;
                };
                if value.is_null() {
                    has_null = true;
                } else {
                    values.insert(comparison_literal(value, &field.data_type)?);
                }
            }
            let yes = values
                .into_iter()
                .map(|v| (Cut::Before(v.clone()), Cut::After(v)))
                .collect();
            let no = if has_null {
                Vec::new()
            } else {
                complement(&yes)
            };
            let condition = Condition {
                yes,
                no,
                null: None,
            };
            Some(if *negated { condition.not() } else { condition })
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let field = column_field(expr, schema, column)?;
            let lo = compare(BinaryOp::GtEq, low, &field.data_type)?;
            let hi = compare(BinaryOp::LtEq, high, &field.data_type)?;
            let condition = lo.and(&hi);
            Some(if *negated { condition.not() } else { condition })
        }
        _ => None,
    }
}

/// Fold a union of two overlapping closed numeric intervals using the same
/// lossless endpoint conversion and three-valued calculus as selectivity.
pub fn merge_closed_ranges(left: &Expr, right: &Expr, schema: &Schema) -> Option<Expr> {
    fn exact_number(dt: &DataType) -> bool {
        dt.is_integer() || matches!(dt, DataType::Decimal(..))
    }
    let mut index = None;
    let mut arm = |expr: &Expr| {
        let comparison = |e: &Expr| matches!(e, Expr::BinaryExpr { op, .. } if op.is_comparison());
        match expr {
            Expr::Between { negated: false, .. } => {}
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } if comparison(left) && comparison(right) => {}
            _ => return None,
        }
        let domain = parse_condition(expr, schema, &mut index)?;
        // A successful parse here proves that every operand is a column or literal.
        // Non-null exact numbers make the predicate two-valued away from a null key.
        let mut unsupported = |e: &Expr| matches!(e, Expr::Literal(v) if v.is_null() || !exact_number(&v.data_type()));
        (!expr.any_expr(&mut unsupported)).then_some(domain.yes)
    };
    let (a, b) = (arm(left)?, arm(right)?);
    let field = schema.field(index?);
    if !exact_number(&field.data_type) {
        return None;
    }
    let ranges = union(&a, &b);
    let [(Cut::Before(lo), Cut::After(hi))] = ranges.as_slice() else {
        return None;
    };
    Some(Expr::Between {
        expr: Box::new(crate::col_with_id(
            field.column_id(),
            field.qualifier.clone(),
            field.name.clone(),
            field.data_type.clone(),
        )),
        low: Box::new(Expr::Literal(lo.clone())),
        high: Box::new(Expr::Literal(hi.clone())),
        negated: false,
    })
}

struct ColumnDistribution {
    bounds: Option<(ScalarValue, ScalarValue)>,
    distinct: Option<u64>,
    null_fraction: f64,
}

impl ColumnDistribution {
    fn new(stats: ColumnStatistics, rows: f64, field: &Field) -> Self {
        let bounds = stats.min_value.zip(stats.max_value).filter(|(lo, hi)| {
            lo.data_type() == field.data_type
                && hi.data_type() == field.data_type
                && lo
                    .sql_partial_cmp(hi)
                    .is_some_and(|ordering| !ordering.is_gt())
                && position(lo, lo, hi).is_some()
        });
        let null_fraction = if field.nullable {
            stats
                .null_count
                .filter(|_| rows.is_finite() && rows > 0.0)
                .map_or(0.05, |nulls| (nulls as f64 / rows).clamp(0.0, 1.0))
        } else {
            0.0
        };
        Self {
            bounds,
            distinct: stats.distinct_count.map(super::Estimate::costing_value),
            null_fraction,
        }
    }

    fn point_mass(&self, lo: &ScalarValue, hi: &ScalarValue) -> f64 {
        if lo.sql_partial_cmp(hi).is_some_and(Ordering::is_eq) {
            return 1.0;
        }
        self.distinct.map_or(0.05, |n| 1.0 / n.max(2) as f64)
    }

    fn range_mass(&self, start: &Cut, end: &Cut) -> f64 {
        if matches!((start, end), (Cut::Start, Cut::End)) {
            return 1.0;
        }
        let Some((lo, hi)) = &self.bounds else {
            return 0.0;
        };
        // Count discrete spans in their integer domain to retain the mass of
        // a few values even near the end of a very wide domain.
        if let Some((min, max)) = discrete(lo).zip(discrete(hi)) {
            let first = match start {
                Cut::Start => Some(min),
                Cut::Before(v) => discrete(v),
                Cut::After(v) => discrete(v).and_then(|n| n.checked_add(1)),
                Cut::End => None,
            };
            let last = match end {
                Cut::End => Some(max),
                Cut::After(v) => discrete(v),
                Cut::Before(v) => discrete(v).and_then(|n| n.checked_sub(1)),
                Cut::Start => None,
            };
            return match first.zip(last) {
                Some((first, last)) if first.max(min) <= last.min(max) => {
                    let distance = first.max(min).abs_diff(last.min(max));
                    (distance as f64 + 1.0) / (min.abs_diff(max) as f64 + 1.0)
                }
                _ => 0.0,
            };
        }
        let first = Cut::Before(lo.clone());
        let last = Cut::After(hi.clone());
        let start = std::cmp::max_by(start, &first, |a, b| a.cmp(b));
        let end = std::cmp::min_by(end, &last, |a, b| a.cmp(b));
        if !start.cmp(end).is_lt() {
            return 0.0;
        }
        let (Cut::Before(start) | Cut::After(start), Cut::Before(end) | Cut::After(end)) =
            (start, end)
        else {
            return 0.0;
        };
        if start.sql_partial_cmp(end).is_some_and(Ordering::is_eq) {
            return self.point_mass(lo, hi);
        }

        // A point has its own estimate. Adding that mass at every inclusive cut
        // would make the interpolation non-monotonic across nearby values.
        let ratio = |value: &ScalarValue| {
            if value.sql_partial_cmp(lo).is_some_and(Ordering::is_eq) {
                0.0
            } else if value.sql_partial_cmp(hi).is_some_and(Ordering::is_eq) {
                1.0
            } else {
                position(value, lo, hi).unwrap_or_default().clamp(0.0, 1.0)
            }
        };
        (ratio(end) - ratio(start)).max(f64::MIN_POSITIVE)
    }

    fn selectivity(
        &self,
        condition: &Condition,
        frequency: impl Fn(&ScalarValue) -> Option<f64>,
    ) -> f64 {
        let nulls = if condition.null == Some(true) {
            self.null_fraction
        } else {
            0.0
        };
        // Conditions are disjoint intervals after AND/OR/NOT and coercion. A
        // singleton can use the source frequency including its NULL denominator.
        if !condition.yes.is_empty() {
            let points = condition
                .yes
                .iter()
                .try_fold(0.0, |sum, (lo, hi)| match (lo, hi) {
                    (Cut::Before(a), Cut::After(b)) if a == b => Some(sum + frequency(a)?),
                    _ => None,
                });
            if let Some(points) = points {
                return (points.min(1.0 - self.null_fraction) + nulls).clamp(0.0, 1.0);
            }
        }
        let nonnull = condition
            .yes
            .iter()
            .map(|(lo, hi)| self.range_mass(lo, hi))
            .sum::<f64>()
            .min(1.0);
        nonnull * (1.0 - self.null_fraction) + nulls
    }
}

fn discrete(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Decimal128(n, ..) => Some(*n),
        ScalarValue::Date32(n) => Some(i128::from(*n)),
        ScalarValue::TimestampMicros(n) => Some(i128::from(*n)),
        n => n.as_integer(),
    }
}

fn position(value: &ScalarValue, lo: &ScalarValue, hi: &ScalarValue) -> Option<f64> {
    if let (Some(x), Some(lo), Some(hi)) = (discrete(value), discrete(lo), discrete(hi)) {
        let span = lo.abs_diff(hi).max(1);
        return Some(lo.abs_diff(x) as f64 / span as f64);
    }
    match (value, lo, hi) {
        (ScalarValue::Float32(x), ScalarValue::Float32(lo), ScalarValue::Float32(hi)) => Some(
            float_fraction(f64::from(*x), f64::from(*lo), f64::from(*hi)),
        ),
        (ScalarValue::Float64(x), ScalarValue::Float64(lo), ScalarValue::Float64(hi)) => {
            Some(float_fraction(*x, *lo, *hi))
        }
        (ScalarValue::Utf8(x), ScalarValue::Utf8(lo), ScalarValue::Utf8(hi)) => {
            let common = lo
                .bytes()
                .zip(hi.bytes())
                .take_while(|(a, b)| a == b)
                .count();
            let prefix_value = |s: &str| {
                let mut bytes = [0; 8];
                for (slot, byte) in bytes.iter_mut().zip(s.bytes().skip(common)) {
                    *slot = byte;
                }
                u64::from_be_bytes(bytes)
            };
            let (x, low, high) = (prefix_value(x), prefix_value(lo), prefix_value(hi));
            Some(x.saturating_sub(low) as f64 / high.saturating_sub(low).max(1) as f64)
        }
        _ => None,
    }
}

fn float_fraction(value: f64, lo: f64, hi: f64) -> f64 {
    let finite = |n: f64| n.clamp(-f64::MAX, f64::MAX);
    let (value, lo, hi) = (finite(value), finite(lo), finite(hi));
    let span = hi - lo;
    if span.is_infinite() {
        (value * 0.5 - lo * 0.5) / (hi * 0.5 - lo * 0.5)
    } else if span > 0.0 {
        (value - lo) / span
    } else if value == hi {
        1.0
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binary;
    use crate::col_ref;

    fn estimate(
        filters: &[Expr],
        field: &Field,
        lo: ScalarValue,
        hi: ScalarValue,
        null_count: u64,
    ) -> f64 {
        estimate_filter_selectivity(
            filters,
            &Schema::new(vec![field.clone()]),
            |_| {
                Some((
                    ColumnStatistics {
                        min_value: Some(lo.clone()),
                        max_value: Some(hi.clone()),
                        null_count: Some(null_count),
                        distinct_count: Some(crate::stats::Estimate::Exact {
                            value: 100,
                            source: crate::stats::Provenance::Catalog,
                        }),
                    },
                    100.0,
                ))
            },
            |_| 0.5,
        )
        .unwrap()
    }

    #[test]
    fn mixed_disjunctions_require_disjoint_arms_and_statistics() {
        let a = Field::new("a", DataType::Int64, true);
        let b = Field::new("b", DataType::Int64, true);
        let schema = Schema::new(vec![a.clone(), b.clone()]);
        let eq = |f, v: i64| binary(col_ref(f), BinaryOp::Eq, crate::lit(v));
        let arm = |key| binary(eq(&a, key), BinaryOp::And, eq(&b, 1));
        let expr = |key| binary(eq(&a, 1), BinaryOp::Or, arm(key));
        let column = |_: &Field| {
            Some((
                ColumnStatistics {
                    min_value: Some(ScalarValue::Int64(1)),
                    max_value: Some(ScalarValue::Int64(10)),
                    distinct_count: None,
                    null_count: Some(0),
                },
                100.0,
            ))
        };
        let frequencies = |_: &Field, _: &ScalarValue| Some(0.1);
        let fraction = disjoint_branch_fraction(&expr(2), &schema, &column, &frequencies).unwrap();
        assert!((fraction - 0.11).abs() < 1e-12);
        assert_eq!(
            disjoint_branch_fraction(&expr(1), &schema, &column, &frequencies),
            None
        );
        assert_eq!(
            disjoint_branch_fraction(
                &expr(2),
                &schema,
                &|f| (f.name == "a").then(|| column(f).unwrap()),
                &frequencies
            ),
            None
        );
        // Works inside a multi-conjunct filter when other conjuncts touch disjoint columns.
        let c = Field::new("c", DataType::Int64, true);
        let wide_schema = Schema::new(vec![a.clone(), b.clone(), c.clone()]);
        let combined = with_frequency(
            &[eq(&c, 5), expr(2)],
            &wide_schema,
            column,
            frequencies,
            |_| 0.5,
        )
        .unwrap();
        assert!((combined - 0.011).abs() < 1e-12);
        // Overlapping outer column does not double-count via disjoint_branch_fraction.
        let overlapping = with_frequency(
            &[eq(&a, 1), expr(2)],
            &wide_schema,
            column,
            frequencies,
            |_| 0.5,
        )
        .unwrap();
        assert!((overlapping - 0.05).abs() < 1e-12);
        // Two disjoint OR terms sharing a column do not multiply both via
        // disjoint_branch_fraction; the second falls back to avoid double-counting `a`.
        let second_or = binary(
            eq(&a, 1),
            BinaryOp::Or,
            binary(eq(&a, 2), BinaryOp::And, eq(&c, 5)),
        );
        let shared_ors = with_frequency(
            &[expr(2), second_or],
            &wide_schema,
            column,
            frequencies,
            |_| 0.5,
        )
        .unwrap();
        assert!((shared_ors - 0.055).abs() < 1e-12);
        // Nullable OR arm (a = 1 OR a IS NULL) cannot prove disjointness.
        let nullable_arm = binary(eq(&a, 1), BinaryOp::Or, Expr::IsNull(Box::new(col_ref(&a))));
        let with_nullable = binary(nullable_arm, BinaryOp::Or, arm(2));
        assert_eq!(
            disjoint_branch_fraction(&with_nullable, &schema, &column, &frequencies),
            None
        );
    }

    #[test]
    fn source_frequencies_cover_distinct_in_list_members_and_null_truth() {
        let field = Field::new("k", DataType::Int64, true);
        let schema = Schema::new(vec![field.clone()]);
        let filter = |negated| Expr::InList {
            expr: Box::new(col_ref(&field)),
            list: vec![
                crate::lit(2_i64),
                crate::lit(7_i64),
                crate::lit(2_i64),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
            ],
            negated,
        };
        let estimate = |expr| {
            with_frequency(
                &[expr],
                &schema,
                |_| {
                    Some((
                        ColumnStatistics {
                            min_value: Some(ScalarValue::Int64(1)),
                            max_value: Some(ScalarValue::Int64(9)),
                            distinct_count: None,
                            null_count: Some(20),
                        },
                        100.0,
                    ))
                },
                |_, v| match v {
                    ScalarValue::Int64(2) => Some(0.50),
                    ScalarValue::Int64(7) => Some(0.125),
                    _ => None,
                },
                |_| panic!("unhandled literal list"),
            )
            .unwrap()
        };
        assert_eq!(estimate(filter(false)), 0.625);
        assert_eq!(estimate(filter(true)), 0.0);
        assert_eq!(
            estimate(binary(
                filter(false),
                BinaryOp::Or,
                crate::is_null(col_ref(&field))
            )),
            0.825
        );
    }

    #[test]
    fn overlapping_closed_ranges_preserve_exact_endpoints_and_column_identity() {
        let field = Field::new("k", DataType::Decimal(16, 2), true);
        let schema = Schema::new(vec![field.clone(), Field::new("x", DataType::Int64, true)]);
        let k = col_ref(&field);
        let between = |key: &Expr, lo, hi| Expr::Between {
            expr: Box::new(key.clone()),
            low: Box::new(Expr::Literal(lo)),
            high: Box::new(Expr::Literal(hi)),
            negated: false,
        };
        let dec = |x| ScalarValue::Decimal128(x, 16, 2);
        let a = between(&k, dec(100), dec(1100));
        let b = binary(k.clone(), BinaryOp::GtEq, crate::lit(10_i64)).and(binary(
            k.clone(),
            BinaryOp::LtEq,
            crate::lit(20_i64),
        ));
        assert_eq!(
            merge_closed_ranges(&a, &b, &schema),
            Some(between(&k, dec(100), dec(2000)))
        );
        for (lo, hi) in [
            (dec(1101), dec(1200)),
            (ScalarValue::Null(DataType::Int64), dec(1500)),
            (ScalarValue::Float64(8.0), ScalarValue::Float64(12.0)),
            (ScalarValue::Decimal128(10999, 16, 3), dec(1500)),
        ] {
            assert!(merge_closed_ranges(&a, &between(&k, lo, hi), &schema).is_none());
        }
        let other = between(
            &col_ref(schema.field(1)),
            ScalarValue::Int64(10),
            ScalarValue::Int64(20),
        );
        assert!(merge_closed_ranges(&a, &other, &schema).is_none());
    }

    #[test]
    fn intersects_stacked_bounds_and_unions_disjoint_ranges_with_nulls() {
        let field = Field::new("k", DataType::Int64, true);
        let col = col_ref(&field);
        let formats = |n| Expr::Literal(ScalarValue::Int64(n));
        let est = |filters: &[Expr]| {
            estimate(
                filters,
                &field,
                ScalarValue::Int64(0),
                ScalarValue::Int64(9),
                20,
            )
        };
        let bound = col.clone().gte(formats(3));
        assert!((est(&[bound.clone(), col.clone().lte(formats(5)), bound]) - 0.24).abs() < 1e-12);
        assert_eq!(
            est(&[col.clone().gte(formats(5)), col.clone().lt(formats(5))]),
            0.0
        );
        let union = binary(
            col.clone().lt(formats(2)),
            BinaryOp::Or,
            col.clone().gte(formats(8)),
        );
        assert!((est(&[union]) - 0.32).abs() < 1e-12);
        let null_or_high = binary(
            Expr::IsNull(Box::new(col.clone())),
            BinaryOp::Or,
            col.clone().gte(formats(8)),
        );
        assert!((est(&[null_or_high]) - 0.36).abs() < 1e-12);
        let not_between = Expr::Between {
            expr: Box::new(col.clone()),
            negated: true,
            low: Box::new(formats(2)),
            high: Box::new(Expr::Literal(ScalarValue::Null(DataType::Int64))),
        };
        assert!((est(&[not_between]) - 0.16).abs() < 1e-12);
        assert_eq!(est(&[Expr::IsNull(Box::new(col))]), 0.2);
    }

    #[test]
    fn retains_discrete_point_mass_at_uint64_limit() {
        let field = Field::new("k", DataType::UInt64, false);
        let col = col_ref(&field);
        let lit = |n| Expr::Literal(ScalarValue::UInt64(n));
        let pred = [col.clone().gt(lit(u64::MAX - 1)), col.lte(lit(u64::MAX))];
        let sel = estimate(
            &pred,
            &field,
            ScalarValue::UInt64(0),
            ScalarValue::UInt64(u64::MAX),
            0,
        );
        assert!(sel > 0.0 && sel == 1.0 / (u64::MAX as f64 + 1.0));
    }

    #[test]
    fn float_extrema_and_long_string_prefixes_are_bounded() {
        let floating = Field::new("f", DataType::Float64, false);
        let filters = [col_ref(&floating).lt(Expr::Literal(ScalarValue::Float64(0.0)))];
        for (lo, hi) in [(-f64::MAX, f64::MAX), (f64::NEG_INFINITY, f64::INFINITY)] {
            let est = estimate(
                &filters,
                &floating,
                ScalarValue::Float64(lo),
                ScalarValue::Float64(hi),
                0,
            );
            assert!((est - 0.5).abs() < 1e-12);
        }
        let text = Field::new("s", DataType::Utf8, false);
        let val = |tail| ScalarValue::Utf8(format!("prefix-shared-by-every-key-{tail}"));
        let filter = col_ref(&text).lt(Expr::Literal(val("m")));
        let est = estimate(&[filter], &text, val("a"), val("z"), 0);
        assert!((est - 0.48).abs() < 1e-12);
    }

    #[test]
    fn open_continuous_intervals_keep_their_mass_at_any_point_estimate() {
        let number = ScalarValue::Float64;
        let text = |value: &str| ScalarValue::Utf8(value.to_owned());
        for (lo, hi, a, b) in [
            (number(0.0), number(1000.0), number(100.0), number(150.0)),
            (text("a"), text("z"), text("m"), text("n")),
        ] {
            for distinct in [None, Some(2)] {
                let distribution = ColumnDistribution {
                    bounds: Some((lo.clone(), hi.clone())),
                    distinct,
                    null_fraction: 0.0,
                };
                let a_before = Cut::Before(a.clone());
                let a_after = Cut::After(a.clone());
                let b_before = Cut::Before(b.clone());
                let mass = distribution.range_mass(&a_after, &b_before);
                assert!(mass > 0.0);
                assert!(mass <= distribution.range_mass(&Cut::Start, &b_before));
                assert!(
                    distribution.range_mass(&Cut::Start, &a_after)
                        <= distribution.range_mass(&Cut::Start, &b_before)
                );
                assert_eq!(
                    distribution.range_mass(&a_before, &a_after),
                    distinct.map_or(0.05, |n| 1.0 / n as f64)
                );
            }
        }
    }

    #[test]
    fn full_string_range_has_unit_mass_when_endpoint_keys_share_interpolation_bytes() {
        let lo = ScalarValue::Utf8("a".into());
        let hi = ScalarValue::Utf8("a\0".into());
        let distribution = ColumnDistribution {
            bounds: Some((lo.clone(), hi.clone())),
            distinct: Some(2),
            null_fraction: 0.0,
        };
        assert_eq!(
            distribution.range_mass(&Cut::Before(lo), &Cut::After(hi)),
            1.0
        );
    }
}
