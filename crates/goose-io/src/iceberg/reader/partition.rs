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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::types::days_from_civil_wide;
use goose_vector::DataRange;

use crate::iceberg::manifest::PartitionFieldSummary;
use crate::iceberg::manifest::decode_iceberg_bound;

const MICROS_PER_DAY: i64 = 86_400_000_000;
const MICROS_PER_HOUR: i64 = 3_600_000_000;

#[derive(Clone, Copy)]
pub(super) enum Transform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket(u32),
    Truncate(u32),
}

impl Transform {
    pub(super) fn parse(name: &str) -> Option<Self> {
        let name = name.to_ascii_lowercase();
        Some(match name.as_str() {
            "identity" => Self::Identity,
            "year" => Self::Year,
            "month" => Self::Month,
            "day" => Self::Day,
            "hour" => Self::Hour,
            _ => {
                let (kind, argument) = name.strip_suffix(']')?.split_once('[')?;
                let width: u32 = argument.parse().ok()?;
                if width == 0 || width > i32::MAX as u32 {
                    return None;
                }
                match kind {
                    "bucket" => Self::Bucket(width),
                    "truncate" => Self::Truncate(width),
                    _ => return None,
                }
            }
        })
    }

    fn partition_type(self, source: &DataType) -> &DataType {
        match self {
            Self::Identity | Self::Truncate(_) => source,
            _ => &DataType::Int32,
        }
    }

    fn source_bounds(
        self,
        min: &ScalarValue,
        max: &ScalarValue,
        source: &DataType,
    ) -> Option<(ScalarValue, ScalarValue)> {
        match self {
            Self::Identity => Some((min.cast_to(source).ok()?, max.cast_to(source).ok()?)),
            Self::Year | Self::Month | Self::Day | Self::Hour => {
                let partition_index = |value: &ScalarValue| match value {
                    ScalarValue::Int32(index) | ScalarValue::Date32(index) => Some(*index),
                    _ => None,
                };
                let min = partition_index(min)?;
                let max = partition_index(max)?;
                if matches!(self, Self::Hour) {
                    if *source != DataType::TimestampMicros {
                        return None;
                    }
                    let start = i64::from(min) * MICROS_PER_HOUR;
                    let end = (i64::from(max) + 1) * MICROS_PER_HOUR - 1;
                    return Some((
                        ScalarValue::TimestampMicros(start),
                        ScalarValue::TimestampMicros(end),
                    ));
                }
                let lo = self.partition_day(min, false)?;
                let hi = self.partition_day(max, true)? - 1;
                match source {
                    DataType::Date32 => Some((
                        ScalarValue::Date32(i32::try_from(lo).ok()?),
                        ScalarValue::Date32(i32::try_from(hi).ok()?),
                    )),
                    DataType::TimestampMicros => Some((
                        ScalarValue::TimestampMicros(lo.checked_mul(MICROS_PER_DAY)?),
                        ScalarValue::TimestampMicros(
                            (hi + 1).checked_mul(MICROS_PER_DAY)?.checked_sub(1)?,
                        ),
                    )),
                    _ => None,
                }
            }
            Self::Truncate(width) => Some((min.clone(), truncate_upper(max, width)?)),
            Self::Bucket(_) => None,
        }
    }

    fn partition_day(self, index: i32, next: bool) -> Option<i64> {
        let after = i32::from(next);
        match self {
            Self::Year if index < 1000 => {
                // Early writers recorded calendar years in place of offsets. Ambiguous
                // calendar-year bounds cannot safely constrain the source date.
                let year = 1970i32.checked_add(index)?.checked_add(after)?;
                Some(days_from_civil_wide(year, 1, 1))
            }
            Self::Month => {
                let index = index.checked_add(after)?;
                let year = 1970 + index.div_euclid(12);
                let month = index.rem_euclid(12) as u32 + 1;
                Some(days_from_civil_wide(year, month, 1))
            }
            Self::Day => Some(i64::from(index) + i64::from(after)),
            _ => None,
        }
    }
}

fn truncate_upper(value: &ScalarValue, width: u32) -> Option<ScalarValue> {
    let after = width - 1;
    Some(match value {
        // A producer using fixed-width subtraction can wrap a bucket at the
        // signed minimum. Values close to the maximum are then ambiguous.
        ScalarValue::Int32(n) if width <= i32::MAX as u32 / 2 => {
            ScalarValue::Int32(n.checked_add(after as i32)?)
        }
        ScalarValue::Int64(n) => ScalarValue::Int64(n.checked_add(i64::from(after))?),
        ScalarValue::Decimal128(n, precision, scale) => {
            let high = n.checked_add(i128::from(after))?;
            goose_ir::decimal::checked(high, *precision, *scale).ok()?
        }
        ScalarValue::Utf8(s) if s.chars().count() < width as usize => value.clone(),
        ScalarValue::Binary(b) if b.len() < width as usize => value.clone(),
        // A full prefix includes descendants with additional suffix bytes. The successor
        // provides a conservative range bound, with exclusive checks in project_filter.
        ScalarValue::Utf8(s) => {
            let (index, next) = s.char_indices().rev().find_map(|(index, ch)| {
                let code = u32::from(ch) + 1;
                let code = if code == 0xd800 { 0xe000 } else { code };
                char::from_u32(code).map(|next| (index, next))
            })?;
            let mut upper = s[..index].to_owned();
            upper.push(next);
            ScalarValue::Utf8(upper)
        }
        ScalarValue::Binary(b) => {
            let (index, next) = b
                .iter()
                .enumerate()
                .rev()
                .find_map(|(i, b)| b.checked_add(1).map(|next| (i, next)))?;
            let mut upper = b[..index].to_vec();
            upper.push(next);
            ScalarValue::Binary(upper)
        }
        _ => return None,
    })
}

struct ProjectedBounds {
    column: usize,
    transform: Transform,
    min: ScalarValue,
    max: ScalarValue,
    contains_null: bool,
}

pub(super) struct PartitionPruner<'a> {
    schema: &'a Schema,
    ranges: Vec<Option<DataRange>>,
    projected: Vec<ProjectedBounds>,
}

impl<'a> PartitionPruner<'a> {
    pub(super) fn new(schema: &'a Schema) -> Self {
        Self {
            schema,
            ranges: vec![None; schema.len()],
            projected: Vec::new(),
        }
    }

    pub(super) fn add_summary(
        &mut self,
        column: usize,
        transform: Transform,
        summary: &PartitionFieldSummary,
    ) {
        let source = &self.schema.field(column).data_type;
        let dt = transform.partition_type(source);
        if matches!(source, DataType::Float32 | DataType::Float64)
            && summary.contains_nan != Some(false)
        {
            return;
        }
        if let (Some(min), Some(max)) = (&summary.lower_bound, &summary.upper_bound)
            && let (Some(min), Some(max)) =
                (decode_iceberg_bound(min, dt), decode_iceberg_bound(max, dt))
        {
            self.add_bounds(column, transform, min, max, summary.contains_null);
        }
    }

    pub(super) fn add_file(
        &mut self,
        column: usize,
        transform: Transform,
        value: Option<&ScalarValue>,
    ) {
        match value {
            Some(value) if !value.is_null() => {
                self.add_bounds(column, transform, value.clone(), value.clone(), false)
            }
            _ => {
                self.ranges[column] =
                    Some(DataRange::all_null(&self.schema.field(column).data_type))
            }
        }
    }

    fn add_bounds(
        &mut self,
        column: usize,
        transform: Transform,
        min: ScalarValue,
        max: ScalarValue,
        contains_null: bool,
    ) {
        if !matches!(
            min.sql_partial_cmp(&max),
            Some(Ordering::Less | Ordering::Equal)
        ) {
            return;
        }
        let dt = &self.schema.field(column).data_type;
        if let Some((mut lo, mut hi)) = transform.source_bounds(&min, &max, dt) {
            let mut contains_null = contains_null;
            if let Some(range) = &self.ranges[column] {
                let (existing_lo, existing_hi, existing_null) = range.to_min_max();
                let (Some(existing_lo), Some(existing_hi)) = (existing_lo, existing_hi) else {
                    return;
                };
                if existing_lo.sql_partial_cmp(&lo) == Some(Ordering::Greater) {
                    lo = existing_lo;
                }
                if existing_hi.sql_partial_cmp(&hi) == Some(Ordering::Less) {
                    hi = existing_hi;
                }
                contains_null &= existing_null;
            }
            if lo.sql_partial_cmp(&hi) != Some(Ordering::Greater) {
                self.ranges[column] =
                    DataRange::from_min_max(dt, Some(&lo), Some(&hi), contains_null);
            }
        }
        let needs_projection = match transform {
            Transform::Bucket(width) => matches!(
                (&min, &max),
                (ScalarValue::Int32(lo), ScalarValue::Int32(hi))
                    if *lo >= 0 && *hi < width as i32
            ),
            Transform::Truncate(_) => matches!(dt, DataType::Utf8 | DataType::Binary),
            _ => false,
        };
        if needs_projection {
            self.projected.push(ProjectedBounds {
                column,
                transform,
                min,
                max,
                contains_null,
            });
        }
    }

    pub(super) fn can_prune(&self, filters: &[Expr]) -> bool {
        filters.iter().any(|filter| self.prunes_filter(filter, 64))
    }

    // A compound predicate can be decided by different transforms of the same field.
    fn prunes_filter(&self, filter: &Expr, remaining: usize) -> bool {
        if remaining == 0 {
            return false;
        }
        if goose_function::eval_expr_range(filter, self.schema, &self.ranges)
            .is_some_and(|range| range.is_always_false_or_null())
        {
            return true;
        }
        match filter {
            Expr::Alias { expr, .. } => self.prunes_filter(expr, remaining - 1),
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } => {
                self.prunes_filter(left, remaining - 1) || self.prunes_filter(right, remaining - 1)
            }
            Expr::BinaryExpr {
                left,
                op: BinaryOp::Or,
                right,
                ..
            } => {
                self.prunes_filter(left, remaining - 1) && self.prunes_filter(right, remaining - 1)
            }
            _ => self
                .projected
                .iter()
                .any(|bounds| bounds.prunes(filter, self.schema)),
        }
    }
}

impl ProjectedBounds {
    fn prunes(&self, filter: &Expr, schema: &Schema) -> bool {
        let column = |expr: &Expr| match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => schema.resolve_column(*id, qualifier.as_deref(), name) == Some(self.column),
            _ => false,
        };
        let dt = &schema.field(self.column).data_type;
        match filter {
            Expr::IsNull(inner) if column(inner) => !self.contains_null,
            Expr::BinaryExpr {
                left, op, right, ..
            } if column(left) => self.project_filter(*op, right, dt),
            Expr::BinaryExpr {
                left, op, right, ..
            } if column(right) => op
                .flip_comparison()
                .is_some_and(|op| self.project_filter(op, left, dt)),
            Expr::Between {
                expr,
                negated: false,
                low,
                high,
            } if column(expr) => {
                self.project_filter(BinaryOp::GtEq, low, dt)
                    || self.project_filter(BinaryOp::LtEq, high, dt)
            }
            Expr::InList {
                expr,
                list,
                negated: false,
            } if column(expr) => list
                .iter()
                .all(|item| self.project_filter(BinaryOp::Eq, item, dt)),
            _ => false,
        }
    }

    fn project_filter(&self, op: BinaryOp, literal: &Expr, source: &DataType) -> bool {
        let Expr::Literal(literal) = literal else {
            return false;
        };
        if literal.is_null() {
            return op.is_comparison();
        }
        // A canonical rendering or a rounded float comparison can match several source values.
        // Their bucket and truncate transforms need not agree with that of the cast literal.
        match (source, literal) {
            (DataType::Utf8, value) if !matches!(value, ScalarValue::Utf8(_)) => return false,
            (DataType::Binary, value) if !matches!(value, ScalarValue::Binary(_)) => return false,
            (DataType::Decimal(..), ScalarValue::Float32(_) | ScalarValue::Float64(_)) => {
                return false;
            }
            _ => {}
        }
        let Ok(value) = literal.cast_to(source) else {
            return false;
        };
        if value.sql_partial_cmp(literal) != Some(Ordering::Equal) {
            return false;
        }
        let projected = match (self.transform, &value) {
            (Transform::Bucket(count), value) if op == BinaryOp::Eq => {
                let Some(hash) = partition_hash(value) else {
                    return false;
                };
                ScalarValue::Int32(((hash & 0x7fff_ffff) % count) as i32)
            }
            (Transform::Truncate(width), ScalarValue::Utf8(s)) => {
                ScalarValue::Utf8(s.chars().take(width as usize).collect())
            }
            (Transform::Truncate(width), ScalarValue::Binary(b)) => {
                ScalarValue::Binary(b[..b.len().min(width as usize)].to_vec())
            }
            _ => return false,
        };
        let below = projected.sql_partial_cmp(&self.min);
        let above = projected.sql_partial_cmp(&self.max);
        match op {
            BinaryOp::Eq => below == Some(Ordering::Less) || above == Some(Ordering::Greater),
            BinaryOp::Lt => {
                below == Some(Ordering::Less)
                    || (below == Some(Ordering::Equal) && projected == value)
            }
            BinaryOp::LtEq => below == Some(Ordering::Less),
            BinaryOp::Gt | BinaryOp::GtEq => above == Some(Ordering::Greater),
            _ => false,
        }
    }
}

fn partition_hash(value: &ScalarValue) -> Option<u32> {
    let hash = match value {
        ScalarValue::Int32(value) | ScalarValue::Date32(value) => {
            murmur3(&i64::from(*value).to_le_bytes())
        }
        ScalarValue::Int64(value) | ScalarValue::TimestampMicros(value) => {
            murmur3(&value.to_le_bytes())
        }
        ScalarValue::Decimal128(value, _, _) => {
            murmur3(&goose_ir::decimal::minimal_be_bytes(*value))
        }
        ScalarValue::Utf8(value) => murmur3(value.as_bytes()),
        ScalarValue::Binary(value) => murmur3(value),
        _ => return None,
    };
    Some(hash)
}

fn murmur3(input: &[u8]) -> u32 {
    fn mix(value: u32) -> u32 {
        value
            .wrapping_mul(0xcc9e_2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b87_3593)
    }
    let (words, tail) = input.as_chunks::<4>();
    let mut hash = 0u32;
    for word in words {
        hash ^= mix(u32::from_le_bytes(*word));
        hash = hash
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xe654_6b64);
    }
    let mut rest = [0; 4];
    rest[..tail.len()].copy_from_slice(tail);
    hash ^= mix(u32::from_le_bytes(rest));
    hash ^= input.len() as u32;
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85eb_ca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2_ae35);
    hash ^ (hash >> 16)
}

#[cfg(test)]
mod tests {
    use goose_ir::parse_date32;
    use goose_ir::types::parse_iso_timestamp_micros;

    use super::*;

    #[test]
    fn temporal_bounds_prune_manifest_summaries_and_file_partitions() {
        let schema = Schema::new(vec![
            goose_ir::Field::new("event_day", DataType::Date32, true),
            goose_ir::Field::new("event_time", DataType::TimestampMicros, true),
        ]);
        let late_1969 = ScalarValue::Date32(parse_date32("1969-12-31").unwrap());
        let first_1970 = ScalarValue::Date32(0);
        let first_hour = ScalarValue::TimestampMicros(0);
        let last_hour = ScalarValue::TimestampMicros(-1);

        let mut pruner = PartitionPruner::new(&schema);
        pruner.add_summary(
            0,
            Transform::Month,
            &PartitionFieldSummary {
                contains_null: false,
                contains_nan: None,
                lower_bound: Some((-1i32).to_le_bytes().to_vec()),
                upper_bound: Some((-1i32).to_le_bytes().to_vec()),
            },
        );
        pruner.add_file(0, Transform::Day, Some(&late_1969));
        pruner.add_file(1, Transform::Hour, Some(&ScalarValue::Int32(-1)));
        for (column, same, excluded) in [
            ("event_day", late_1969, first_1970),
            ("event_time", last_hour, first_hour),
        ] {
            assert!(!pruner.can_prune(&[goose_ir::col(column).eq(goose_ir::lit(same))]));
            assert!(pruner.can_prune(&[goose_ir::col(column).eq(goose_ir::lit(excluded))]));
        }
    }

    #[test]
    fn absent_partition_bounds_do_not_prove_all_values_are_null() {
        let schema = Schema::new(vec![goose_ir::Field::new("n", DataType::Int64, true)]);
        let mut pruner = PartitionPruner::new(&schema);
        pruner.add_summary(
            0,
            Transform::Identity,
            &PartitionFieldSummary {
                contains_null: true,
                contains_nan: None,
                lower_bound: None,
                upper_bound: None,
            },
        );
        assert!(!pruner.can_prune(&[Expr::IsNotNull(Box::new(goose_ir::col("n")))]));
    }

    #[test]
    fn bucket_and_prefix_projections_keep_compatible_values_and_sql_nulls() {
        let schema = Schema::new(vec![
            goose_ir::Field::new("id", DataType::Int64, true),
            goose_ir::Field::new("prefix", DataType::Utf8, true),
            goose_ir::Field::new("binary", DataType::Binary, true),
        ]);
        let mut pruner = PartitionPruner::new(&schema);
        let bucket = (partition_hash(&ScalarValue::Int64(34)).unwrap() & 0x7fff_ffff) % 31;
        let outsider = (0..34)
            .find(|value| {
                (partition_hash(&ScalarValue::Int64(*value)).unwrap() & 0x7fff_ffff) % 31 != bucket
            })
            .unwrap();
        pruner.add_file(
            0,
            Transform::Bucket(31),
            Some(&ScalarValue::Int32(bucket as i32)),
        );
        pruner.add_file(
            1,
            Transform::Truncate(3),
            Some(&ScalarValue::Utf8("ice".into())),
        );
        pruner.add_file(2, Transform::Identity, None);
        assert!(
            !pruner.can_prune(&[goose_ir::col("id").eq(goose_ir::lit(ScalarValue::Int64(34)))])
        );
        assert!(
            pruner
                .can_prune(&[goose_ir::col("id").eq(goose_ir::lit(ScalarValue::Int64(outsider)))])
        );
        assert!(pruner.can_prune(&[Expr::IsNull(Box::new(goose_ir::col("id")))]));
        assert!(pruner.can_prune(&[Expr::IsNotNull(Box::new(goose_ir::col("binary")))]));
        assert!(!pruner.can_prune(&[
            goose_ir::col("prefix").eq(goose_ir::lit(ScalarValue::Utf8("iceberg".into())))
        ]));
        assert!(pruner.can_prune(&[
            goose_ir::col("prefix").eq(goose_ir::lit(ScalarValue::Utf8("icf".into())))
        ]));
    }

    #[test]
    fn projected_bounds_keep_rows_matching_cross_type_comparisons() {
        let schema = Schema::new(vec![
            goose_ir::Field::new("amount", DataType::Decimal(38, 0), true),
            goose_ir::Field::new("text_date", DataType::Utf8, true),
        ]);
        let coefficient = 1_i128 << 53;
        let stored_decimal = ScalarValue::Decimal128(coefficient + 1, 38, 0);
        let rounded_decimal = ScalarValue::Decimal128(coefficient, 38, 0);
        let date_text = ScalarValue::Utf8(" 2020-01-01".into());
        let rendered_date = ScalarValue::Utf8("2020-01-01".into());
        let date = ScalarValue::Date32(parse_date32("2020-01-01").unwrap());
        let slot = |value| ScalarValue::Int32((partition_hash(value).unwrap() & 15) as i32);
        assert_ne!(slot(&stored_decimal), slot(&rounded_decimal));
        assert_ne!(slot(&date_text), slot(&rendered_date));

        let mut bucket = PartitionPruner::new(&schema);
        bucket.add_file(0, Transform::Bucket(16), Some(&slot(&stored_decimal)));
        bucket.add_file(1, Transform::Bucket(16), Some(&slot(&date_text)));
        let decimal_filter = goose_ir::col("amount").eq(goose_ir::lit(coefficient as f64));
        let date_filter = goose_ir::col("text_date").eq(goose_ir::lit(date.clone()));
        assert!(!bucket.can_prune(&[decimal_filter]));
        assert!(!bucket.can_prune(std::slice::from_ref(&date_filter)));
        assert!(bucket.can_prune(&[goose_ir::col("amount").eq(goose_ir::lit(rounded_decimal))]));
        assert!(bucket.can_prune(&[goose_ir::col("text_date").eq(goose_ir::lit(rendered_date))]));

        let mut truncate = PartitionPruner::new(&schema);
        truncate.add_file(
            1,
            Transform::Truncate(4),
            Some(&ScalarValue::Utf8(" 202".into())),
        );
        assert!(!truncate.can_prune(&[date_filter]));
    }

    #[test]
    fn numeric_truncate_bounds_cannot_assume_wrapped_keys_are_positive() {
        assert!(truncate_upper(&ScalarValue::Int32(2_147_483_646), 10).is_none());
        assert!(truncate_upper(&ScalarValue::Int64(i64::MAX - 2), 10).is_none());
        assert_eq!(
            truncate_upper(&ScalarValue::Int32(-10), 10),
            Some(ScalarValue::Int32(-1))
        );
    }

    #[test]
    fn partition_hash_uses_canonical_bytes() {
        let day = parse_date32("2017-11-16").unwrap();
        let time = parse_iso_timestamp_micros("2017-11-16T22:31:08").unwrap();
        for (value, expected) in [
            (ScalarValue::Int32(34), 2_017_239_379),
            (ScalarValue::Int64(34), 2_017_239_379),
            (ScalarValue::Decimal128(1420, 4, 2), -500_754_589),
            (ScalarValue::Date32(day), -653_330_422),
            (ScalarValue::TimestampMicros(time), -2_047_944_441),
            (ScalarValue::Utf8("iceberg".into()), 1_210_000_089),
            (ScalarValue::Binary(vec![0, 1, 2, 3]), -188_683_207),
        ] {
            assert_eq!(partition_hash(&value), Some(expected as u32), "{value:?}");
        }
    }
}
