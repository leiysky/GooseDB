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

use goose_function::eval_expr_range_with;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::DataRange;

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStats {
    pub min: Option<ScalarValue>,
    pub max: Option<ScalarValue>,
    pub null_count: Option<u64>,
}

impl ColumnStats {
    pub fn exact(val: ScalarValue) -> Self {
        Self {
            min: Some(val.clone()),
            max: Some(val),
            null_count: Some(0),
        }
    }

    pub fn merge(&self, other: &Self) -> Self {
        let min = match (&self.min, &other.min) {
            (Some(a), Some(b)) => Some(if a <= b { a.clone() } else { b.clone() }),
            (Some(a), None) | (None, Some(a)) => Some(a.clone()),
            (None, None) => None,
        };
        let max = match (&self.max, &other.max) {
            (Some(a), Some(b)) => Some(if a >= b { a.clone() } else { b.clone() }),
            (Some(a), None) | (None, Some(a)) => Some(a.clone()),
            (None, None) => None,
        };
        let null_count = match (self.null_count, other.null_count) {
            (Some(a), Some(b)) => Some(a + b),
            _ => None,
        };
        Self {
            min,
            max,
            null_count,
        }
    }

    /// Converts column min/max/null statistics into a [`DataRange`] for unified `eval_range`
    /// pruning through `goose-function`.
    pub fn to_data_range(&self, data_type: &DataType) -> Option<DataRange> {
        let contains_null = self.null_count.is_none_or(|c| c > 0);
        if self.min.is_none() && self.max.is_none() {
            return None;
        }
        DataRange::from_min_max(
            data_type,
            self.min.as_ref(),
            self.max.as_ref(),
            contains_null,
        )
    }
}

/// Inclusive width of two physical integer endpoints. A full-width domain may span
/// 2^64 values; the observed row count still fits in u64.
pub(crate) fn integer_domain_span(lo: i128, hi: i128) -> Option<u64> {
    let width = hi.checked_sub(lo)?.checked_add(1)?;
    u64::try_from(width.min(i128::from(u64::MAX)))
        .ok()
        .filter(|n| *n > 0)
}

/// Combines complete per-unit bounds for planning. An all-NULL unit contributes to
/// null counts but cannot widen the value range. Any missing non-null bounds keep
/// the range unknown, so a partial cache can never look like a whole-table statistic.
pub(crate) fn planning_stats(
    units: impl Iterator<Item = Option<(u64, ColumnStats)>>,
) -> Option<goose_ir::ColumnStatistics> {
    let mut rows = 0u64;
    let mut nulls = Some(0u64);
    let mut bounds: Option<(ScalarValue, ScalarValue)> = None;
    let mut complete = true;
    for unit in units {
        let (count, stats) = unit?;
        rows = rows.checked_add(count)?;
        nulls = nulls
            .zip(stats.null_count)
            .and_then(|(a, b)| a.checked_add(b));
        if count == 0 || stats.null_count == Some(count) {
            continue;
        }
        match stats.min.zip(stats.max) {
            Some((lo, hi)) if complete => {
                bounds = Some(match bounds {
                    Some((old_lo, old_hi)) => (old_lo.min(lo), old_hi.max(hi)),
                    None => (lo, hi),
                });
            }
            _ => complete = false,
        }
    }
    let (min_value, max_value) = if complete {
        bounds.unzip()
    } else {
        (None, None)
    };
    let distinct_count = match min_value.as_ref().zip(max_value.as_ref()) {
        Some((lo, hi)) if lo == hi && !lo.data_type().is_float() => Some(1),
        Some((lo, hi)) => lo
            .as_integer()
            .zip(hi.as_integer())
            .and_then(|(a, b)| integer_domain_span(a, b)),
        None if nulls == Some(rows) => Some(0),
        _ => None,
    }
    .map(|n| n.saturating_add(u64::from(nulls != Some(0))).min(rows));
    Some(goose_ir::ColumnStatistics {
        min_value,
        max_value,
        null_count: nulls,
        distinct_count: distinct_count.map(|limit| goose_ir::stats::Estimate::Upper {
            limit,
            source: goose_ir::stats::Provenance::ColumnRange,
        }),
    })
}

/// Conservative zone-map pruning backed by `goose-function`'s co-located `eval_range`:
/// returns `true` ONLY when `filters` mathematically guarantee that zero rows in a chunk
/// with `col_stats` can match.
pub fn can_prune_with_filters(
    filters: &[Expr],
    schema: &Schema,
    col_stats: &[Option<ColumnStats>],
) -> bool {
    let range = |index: usize| {
        col_stats
            .get(index)?
            .as_ref()?
            .to_data_range(&schema.fields.get(index)?.data_type)
    };
    filters.iter().any(|f| {
        eval_expr_range_with(f, schema, &range).is_some_and(|r| r.is_always_false_or_null())
    })
}
