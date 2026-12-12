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

//! Join filters shared by in-memory probes and storage scans.
mod bloom;
mod exact_bitset;

use std::sync::Arc;

pub use bloom::BloomFilter;
pub use bloom::RangeBlock;
pub use bloom::probe_mask_for_hash;
pub use exact_bitset::CompressedBitsetPlan;
pub use exact_bitset::EXACT_BITSET_MAX_SPAN;
pub use exact_bitset::ExactBitset;
pub use exact_bitset::exact_bitset_allowed_with_budget;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::hash::hash_bytes;
use goose_ir::lit;

use crate::Bitmap;
use crate::FlatVector;
use crate::MutableBuffer;
use crate::SelectivityVector;
use crate::Vector;

// Exact keys improve pruning, but their total budget is bounded relative to a Bloom-only filter.
const EXACT_FILTER_BUDGET_MULTIPLIER: usize = 4;

#[derive(Debug, Clone, PartialEq)]
pub enum RuntimeFilterKind {
    Empty,
    Int32 {
        min: i32,
        max: i32,
        exact_bitset: Option<Arc<ExactBitset>>,
        bloom: Option<Arc<BloomFilter>>,
    },
    Int64 {
        min: i64,
        max: i64,
        exact_bitset: Option<Arc<ExactBitset>>,
        bloom: Option<Arc<BloomFilter>>,
    },
    Range {
        min: ScalarValue,
        max: ScalarValue,
    },
    Utf8 {
        min: String,
        max: String,
        bloom: Arc<BloomFilter>,
    },
}

#[derive(Debug, Clone)]
pub struct RuntimeFilter {
    pub producer_join_id: Option<u64>,
    pub column_name: String,
    pub kind: RuntimeFilterKind,
    pub estimated_selectivity: f64,
    pub(crate) logical_type: Option<DataType>,
    pub(crate) advisory: bool,
}

impl RuntimeFilter {
    pub fn with_producer_join_id(mut self, id: u64) -> Self {
        self.producer_join_id = Some(id);
        self
    }

    pub fn allocated_bytes(&self) -> usize {
        match &self.kind {
            RuntimeFilterKind::Int32 {
                exact_bitset,
                bloom,
                ..
            }
            | RuntimeFilterKind::Int64 {
                exact_bitset,
                bloom,
                ..
            } => {
                exact_bitset.as_ref().map_or(0, |b| b.allocated_bytes())
                    + bloom.as_ref().map_or(0, |b| b.allocated_bytes())
            }
            RuntimeFilterKind::Utf8 {
                min, max, bloom, ..
            } => min.capacity() + max.capacity() + bloom.allocated_bytes(),
            RuntimeFilterKind::Range { min, max } => {
                let bytes = |v: &ScalarValue| match v {
                    ScalarValue::Binary(b) => b.capacity(),
                    _ => 0,
                };
                bytes(min).saturating_add(bytes(max))
            }
            RuntimeFilterKind::Empty => 0,
        }
    }

    /// Fill a previously bounded dense integer domain. Reject an incomplete
    /// range or an insufficient reservation before publishing an exact filter.
    pub fn with_integer_bitset(
        mut self,
        keys: impl Iterator<Item = i64>,
        reserved_bytes: usize,
    ) -> Option<Self> {
        let (lo, hi, dest) = match &mut self.kind {
            RuntimeFilterKind::Int32 {
                min,
                max,
                exact_bitset,
                bloom: None,
            } => (i64::from(*min), i64::from(*max), exact_bitset),
            RuntimeFilterKind::Int64 {
                min,
                max,
                exact_bitset,
                bloom: None,
            } => (*min, *max, exact_bitset),
            _ => return None,
        };
        let words = usize::try_from(hi.abs_diff(lo) / 64 + 1).ok()?;
        if hi < lo || words > reserved_bytes / 8 {
            return None;
        }
        let mut bits = vec![0u64; words];
        for key in keys {
            let offset = (key as u64).wrapping_sub(lo as u64);
            if offset > hi.abs_diff(lo) {
                return None;
            }
            bits[(offset / 64) as usize] |= 1 << (offset % 64);
        }
        *dest = Some(Arc::new(bits.into()));
        Some(self)
    }

    pub fn with_integer_bloom(
        self,
        keys: impl Iterator<Item = i64>,
        distinct: usize,
    ) -> Option<Self> {
        self.with_integer_bloom_budget(keys, distinct, 0)
    }

    pub fn with_bloom(mut self, filter: BloomFilter) -> Option<Self> {
        let (RuntimeFilterKind::Int32 { bloom, .. } | RuntimeFilterKind::Int64 { bloom, .. }) =
            &mut self.kind
        else {
            return None;
        };
        *bloom = Some(Arc::new(filter));
        Some(self)
    }

    pub fn with_integer_bloom_budget(
        mut self,
        keys: impl Iterator<Item = i64>,
        distinct: usize,
        sparse_bytes: usize,
    ) -> Option<Self> {
        let (RuntimeFilterKind::Int32 { bloom, .. } | RuntimeFilterKind::Int64 { bloom, .. }) =
            &mut self.kind
        else {
            return None;
        };
        *bloom = Some(Arc::new(BloomFilter::from_integer_keys(
            keys,
            distinct,
            sparse_bytes,
        )));
        Some(self)
    }

    /// A complete, sorted set in the same unit as the signed integer scan column.
    pub fn sorted_integer_keys(&self, data_type: &DataType) -> Option<&[i64]> {
        if !matches!(data_type, DataType::Int32 | DataType::Int64)
            || self.logical_type.as_ref().is_some_and(|ty| ty != data_type)
        {
            return None;
        }
        match &self.kind {
            RuntimeFilterKind::Int32 { bloom: Some(b), .. }
            | RuntimeFilterKind::Int64 { bloom: Some(b), .. }
                if !b.sorted_keys().is_empty() =>
            {
                Some(b.sorted_keys())
            }
            _ => None,
        }
    }

    pub fn logical_type(&self) -> Option<&DataType> {
        self.logical_type.as_ref()
    }

    pub fn is_advisory(&self) -> bool {
        self.advisory
    }
    pub fn empty(column_name: impl Into<String>) -> Self {
        Self {
            producer_join_id: None,
            column_name: column_name.into(),
            kind: RuntimeFilterKind::Empty,
            estimated_selectivity: 0.0,
            logical_type: None,
            advisory: false,
        }
    }

    fn target_logical_type(target: &DataType) -> Option<DataType> {
        match target {
            DataType::Date32 | DataType::TimestampMicros | DataType::Decimal(..) => {
                Some(target.clone())
            }
            _ => None,
        }
    }

    pub fn empty_for_type(column_name: impl Into<String>, target: &DataType) -> Self {
        let mut rf = Self::empty(column_name);
        rf.logical_type = Self::target_logical_type(target);
        rf
    }

    /// Membership will be checked again by a downstream join.
    pub fn advisory(mut self) -> Self {
        self.advisory = true;
        self
    }

    pub fn with_selectivity(mut self, sel: f64) -> Self {
        self.estimated_selectivity = sel.clamp(0.0, 1.0);
        self
    }

    /// Marks an `Int32` runtime filter as targeting a `Date32` column so zone-map
    /// pruning emits `ScalarValue::Date32` bounds directly.
    pub fn with_date32(mut self) -> Self {
        self.logical_type = Some(DataType::Date32);
        self
    }

    /// Attaches a logical type (e.g. `Date32`, `TimestampMicros`) for typed zone-map bounds.
    pub fn with_logical_type(mut self, dt: DataType) -> Self {
        self.logical_type = Some(dt);
        self
    }

    pub fn is_date32(&self) -> bool {
        self.logical_type == Some(DataType::Date32)
    }

    /// Constructs a range or exact-bitset integer runtime filter for `target`,
    /// attaching `logical_type` for `Date32`, `TimestampMicros`, and `Decimal`.
    pub fn from_int_domain(
        column_name: impl Into<String>,
        target: &DataType,
        min: i64,
        max: i64,
        exact_bitset: Option<ExactBitset>,
        estimated_selectivity: f64,
    ) -> Option<Self> {
        let exact_bitset = exact_bitset.map(Arc::new);
        let kind = match target {
            DataType::Int32 | DataType::Date32 => RuntimeFilterKind::Int32 {
                min: i32::try_from(min).ok()?,
                max: i32::try_from(max).ok()?,
                exact_bitset,
                bloom: None,
            },
            DataType::Int64 | DataType::TimestampMicros | DataType::Decimal(..) => {
                RuntimeFilterKind::Int64 {
                    min,
                    max,
                    exact_bitset,
                    bloom: None,
                }
            }
            _ => return None,
        };
        Some(Self {
            producer_join_id: None,
            column_name: column_name.into(),
            kind,
            estimated_selectivity: estimated_selectivity.clamp(0.0, 1.0),
            logical_type: Self::target_logical_type(target),
            advisory: false,
        })
    }

    /// Constructs a min/max range-only Int32/Date32 runtime filter (no Bloom/bitset allocation).
    pub fn from_i32_range(col: impl Into<String>, min: i32, max: i32, sel: f64) -> Self {
        Self::from_int_domain(col, &DataType::Int32, min.into(), max.into(), None, sel)
            .expect("i32 bounds fit Int32 domain")
    }

    /// Constructs a min/max range-only Int64/TimestampMicros runtime filter.
    pub fn from_i64_range(col: impl Into<String>, min: i64, max: i64, sel: f64) -> Self {
        Self::from_int_domain(col, &DataType::Int64, min, max, None, sel)
            .expect("i64 bounds fit Int64 domain")
    }

    pub fn from_date32_keys(column_name: impl Into<String>, keys: &[i32]) -> Self {
        Self::from_i32_keys(column_name, keys).with_date32()
    }

    /// Returns true if this filter has zero false positives and zero false negatives
    /// (i.e. `Empty` or a complete bitset over `[min..=max]` with NULL rejection).
    #[inline]
    pub fn is_exact(&self) -> bool {
        match &self.kind {
            RuntimeFilterKind::Empty => true,
            RuntimeFilterKind::Int32 {
                min,
                max,
                exact_bitset: Some(words),
                ..
            } => bitset_covers_range(*min as i64, *max as i64, words),
            RuntimeFilterKind::Int64 {
                min,
                max,
                exact_bitset: Some(words),
                ..
            } => bitset_covers_range(*min, *max, words),
            _ => false,
        }
    }

    /// Narrow exchange summaries encode exact offsets. Bloom summaries, explicit or
    /// wider than their ring, store a fixed-size blocked Bloom in the same words,
    /// shared across scan readers.
    pub fn from_exchange_keys(field: &goose_ir::Field, set: &goose_ir::ScanKeySet) -> Self {
        let span = set.max.abs_diff(set.base);
        let capacity = set.words.len() as u64 * 64;
        let is_bloom = set.is_bloom || span >= capacity;
        let occupied: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
        let domain = if is_bloom {
            capacity
        } else {
            span.saturating_add(1).min(capacity)
        };
        let density = occupied as f64 / domain.max(1) as f64;
        let ty = if field.data_type == DataType::Int32 {
            &DataType::Int32
        } else {
            &DataType::Int64
        };
        let (bitset, sel) = if is_bloom {
            (None, density.powi(3))
        } else {
            (Some(set.words.clone().into()), density)
        };
        let mut rf = Self::from_int_domain(&field.name, ty, set.base, set.max, bitset, sel)
            .expect("exchange key bounds fit target width");
        if is_bloom
            && let RuntimeFilterKind::Int32 { bloom, .. } | RuntimeFilterKind::Int64 { bloom, .. } =
                &mut rf.kind
        {
            *bloom = Some(Arc::new(BloomFilter::from_blocks(set.words.clone())));
        }
        rf
    }

    /// Constructs an exact Int32/Date32 bitset runtime filter from precomputed bounds & bitset.
    pub fn from_exact_i32_bitset(
        col: impl Into<String>,
        min: i32,
        max: i32,
        bitset: impl Into<ExactBitset>,
        sel: f64,
    ) -> Self {
        Self::from_int_domain(
            col,
            &DataType::Int32,
            min.into(),
            max.into(),
            Some(bitset.into()),
            sel,
        )
        .expect("i32 bounds fit Int32 domain")
    }

    /// Constructs an exact Int64 bitset runtime filter from precomputed bounds & bitset.
    pub fn from_exact_i64_bitset(
        col: impl Into<String>,
        min: i64,
        max: i64,
        bitset: impl Into<ExactBitset>,
        sel: f64,
    ) -> Self {
        Self::from_int_domain(col, &DataType::Int64, min, max, Some(bitset.into()), sel)
            .expect("i64 bounds fit Int64 domain")
    }

    pub fn from_i32_keys(column_name: impl Into<String>, keys: &[i32]) -> Self {
        Self::from_integer_keys(
            column_name.into(),
            keys,
            true,
            ((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8),
        )
    }

    pub fn from_i64_keys(column_name: impl Into<String>, keys: &[i64]) -> Self {
        Self::from_integer_keys(
            column_name.into(),
            keys,
            false,
            ((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8),
        )
    }

    fn from_integer_keys<T: Copy + Into<i64>>(
        column_name: String,
        keys: &[T],
        narrow: bool,
        max_exact_bytes: usize,
    ) -> Self {
        let Some(first) = keys.first().copied().map(Into::into) else {
            return Self::empty(column_name);
        };
        let values = || keys.iter().copied().map(Into::into);
        let (min, max) = values().fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));
        let span = i128::from(max) - i128::from(min);
        let sel = (keys.len() as f64 / (span + 1) as f64).clamp(1e-5, 1.0);
        let ty = if narrow {
            &DataType::Int32
        } else {
            &DataType::Int64
        };
        let range = Self::from_int_domain(column_name, ty, min, max, None, sel)
            .expect("integer keys fit target width");
        let exact_cap = max_exact_bytes.min(((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8));
        if exact_bitset_allowed_with_budget(span, keys.len(), exact_cap)
            && let Some(exact) = range.clone().with_integer_bitset(values(), exact_cap)
        {
            return exact;
        }
        range
            .with_integer_bloom_budget(
                values(),
                keys.len(),
                BloomFilter::sparse_key_bytes(keys.len()),
            )
            .expect("integer range accepts integer Bloom")
    }

    pub fn from_str_keys<'a>(
        column_name: impl Into<String>,
        keys: impl ExactSizeIterator<Item = &'a str> + Clone,
    ) -> Self {
        let count = keys.len();
        Self::from_str_keys_with_distinct(column_name, keys, count)
    }

    pub fn from_str_keys_with_distinct<'a>(
        column_name: impl Into<String>,
        keys: impl Iterator<Item = &'a str>,
        distinct: usize,
    ) -> Self {
        let column_name = column_name.into();
        if distinct == 0 {
            return Self::empty(column_name);
        }
        let mut bloom = BloomFilter::with_expected_keys(distinct);
        let mut min: Option<&str> = None;
        let mut max: Option<&str> = None;
        for s in keys {
            bloom.insert_hash(hash_bytes(s.as_bytes()));
            min = Some(min.map_or(s, |v| v.min(s)));
            max = Some(max.map_or(s, |v| v.max(s)));
        }
        Self {
            producer_join_id: None,
            column_name,
            kind: RuntimeFilterKind::Utf8 {
                min: min.unwrap_or_default().to_owned(),
                max: max.unwrap_or_default().to_owned(),
                bloom: Arc::new(bloom),
            },
            estimated_selectivity: 0.25,
            logical_type: None,
            advisory: false,
        }
    }

    /// Zone-map filter expression pushed into Parquet/Iceberg metadata pruning.
    pub fn to_zone_map_expr(&self) -> Expr {
        self.build_zone_map_expr(self.logical_type.as_ref())
    }

    pub fn to_zone_map_expr_for_schema(&self, schema: &Schema) -> Expr {
        let dt = schema
            .field_by_name(&self.column_name)
            .map(|f| &f.data_type);
        if self
            .logical_type
            .as_ref()
            .is_some_and(|tag| dt.is_some_and(|dt| dt != tag))
        {
            return lit(true);
        }
        self.build_zone_map_expr(self.logical_type.as_ref().or(dt))
    }

    fn build_zone_map_expr(&self, ty: Option<&DataType>) -> Expr {
        let bound = |v: i64, narrow: bool| match ty {
            Some(DataType::Decimal(p, s)) if self.logical_type.is_some() => {
                ScalarValue::Decimal128(v.into(), *p, *s)
            }
            Some(DataType::Date32) if narrow => ScalarValue::Date32(v as i32),
            Some(DataType::TimestampMicros) => ScalarValue::TimestampMicros(v),
            _ if narrow => ScalarValue::Int32(v as i32),
            _ => ScalarValue::Int64(v),
        };
        let sparse = match &self.kind {
            RuntimeFilterKind::Int32 { bloom: Some(b), .. } => Some((b.sorted_keys(), true)),
            RuntimeFilterKind::Int64 { bloom: Some(b), .. } => Some((b.sorted_keys(), false)),
            _ => None,
        };
        if let Some((keys, narrow)) =
            sparse.filter(|(keys, _)| BloomFilter::sparse_key_bytes(keys.len()) != 0)
        {
            return Expr::InList {
                expr: Box::new(col(&self.column_name)),
                list: keys.iter().map(|&v| lit(bound(v, narrow))).collect(),
                negated: false,
            };
        }
        let (lo, hi) = match &self.kind {
            RuntimeFilterKind::Empty => return lit(false),
            RuntimeFilterKind::Int32 { min, max, .. } => {
                (bound((*min).into(), true), bound((*max).into(), true))
            }
            RuntimeFilterKind::Int64 { min, max, .. } => (bound(*min, false), bound(*max, false)),
            RuntimeFilterKind::Range { min, max } => (min.clone(), max.clone()),
            RuntimeFilterKind::Utf8 { min, max, .. } => (
                ScalarValue::Utf8(min.clone()),
                ScalarValue::Utf8(max.clone()),
            ),
        };
        if lo == hi {
            col(&self.column_name).eq(lit(lo))
        } else {
            Expr::Between {
                expr: Box::new(col(&self.column_name)),
                negated: false,
                low: Box::new(lit(lo)),
                high: Box::new(lit(hi)),
            }
        }
    }

    /// Build one necessary membership predicate from compact, typed batches.
    /// Decimal coefficients use the probe's scale and must fit the integer filter.
    pub fn from_key_vectors(name: &str, target: &DataType, inputs: &[FlatVector]) -> Option<Self> {
        Self::from_key_vectors_with_budget(
            name,
            target,
            inputs,
            ((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8),
        )
    }

    /// Build one necessary membership predicate while bounding any exact bitset to
    /// `max_exact_bytes`.
    pub fn from_key_vectors_with_budget(
        name: &str,
        target: &DataType,
        inputs: &[FlatVector],
        max_exact_bytes: usize,
    ) -> Option<Self> {
        if matches!(
            target,
            DataType::Binary
                | DataType::Int8
                | DataType::Int16
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        ) && inputs.iter().all(|input| {
            let source = input.data_type();
            source == *target
                || (source.is_integer()
                    && target.is_integer()
                    && source.is_signed_integer() == target.is_signed_integer()
                    && source.nominal_byte_width() >= target.nominal_byte_width())
        }) {
            let mut min: Option<ScalarValue> = None;
            let mut max: Option<ScalarValue> = None;
            for input in inputs {
                for row in 0..input.len() {
                    if input.is_null(row) {
                        continue;
                    }
                    let mut value = input.get_scalar(row);
                    if value.data_type() != *target {
                        let Ok(converted) = value.cast_to(target) else {
                            continue;
                        };
                        value = converted;
                    }
                    if min
                        .as_ref()
                        .is_none_or(|m| value.sql_partial_cmp(m).is_some_and(|o| o.is_lt()))
                    {
                        min = Some(value.clone());
                    }
                    if max
                        .as_ref()
                        .is_none_or(|m| value.sql_partial_cmp(m).is_some_and(|o| o.is_gt()))
                    {
                        max = Some(value);
                    }
                }
            }
            return Some(match (min, max) {
                (Some(min), Some(max)) => Self {
                    producer_join_id: None,
                    column_name: name.to_owned(),
                    kind: RuntimeFilterKind::Range { min, max },
                    estimated_selectivity: 0.5,
                    logical_type: Some(target.clone()),
                    advisory: false,
                },
                _ => Self::empty(name),
            });
        }
        let mut i32s = Vec::new();
        let mut i64s = Vec::new();
        let mut strings = Vec::new();
        for input in inputs {
            let valid = input.nulls();
            let rows = (0..input.len()).filter(|&r| valid.is_none_or(|v| v.is_set(r)));
            match (target, input) {
                (DataType::Int32, FlatVector::Int32 { values, .. })
                | (DataType::Date32, FlatVector::Date32 { values, .. }) => {
                    i32s.extend(rows.map(|r| values[r]))
                }
                (DataType::Int64, FlatVector::Int64 { values, .. })
                | (DataType::TimestampMicros, FlatVector::TimestampMicros { values, .. }) => {
                    i64s.extend(rows.map(|r| values[r]))
                }
                (DataType::Int32, FlatVector::Int64 { values, .. }) => {
                    i32s.extend(rows.filter_map(|r| i32::try_from(values[r]).ok()))
                }
                (DataType::Int64, FlatVector::Int32 { values, .. }) => {
                    i64s.extend(rows.map(|r| i64::from(values[r])))
                }
                (
                    DataType::Decimal(p, s),
                    FlatVector::Decimal128 {
                        values,
                        precision,
                        scale,
                        ..
                    },
                ) if s == scale => {
                    let limit = (p < precision).then(|| 10u128.pow((*p).into()));
                    for r in rows {
                        if limit.is_none_or(|bound| values[r].unsigned_abs() < bound) {
                            i64s.push(i64::try_from(values[r]).ok()?);
                        }
                    }
                }
                (DataType::Utf8, FlatVector::Utf8 { views, buffers, .. }) => {
                    strings.extend(rows.map(|r| views[r].as_str(buffers)))
                }
                _ => return None,
            }
        }
        let mut filter = match target {
            DataType::Int32 | DataType::Date32 => {
                Self::from_integer_keys(name.to_owned(), &i32s, true, max_exact_bytes)
            }
            DataType::TimestampMicros | DataType::Int64 | DataType::Decimal(..) => {
                Self::from_integer_keys(name.to_owned(), &i64s, false, max_exact_bytes)
            }
            DataType::Utf8 => Self::from_str_keys(name, strings.into_iter()),
            _ => return None,
        };
        if matches!(
            target,
            DataType::Date32 | DataType::TimestampMicros | DataType::Decimal(..)
        ) {
            filter.logical_type = Some(target.clone());
        }
        Some(filter)
    }

    /// Vectorized runtime filter evaluation yielding matching active row mask.
    pub fn eval_on_vector(
        &self,
        vec: &Vector,
        active: Option<&SelectivityVector>,
    ) -> SelectivityVector {
        let len = vec.len();
        if len == 0 {
            return SelectivityVector::all(0);
        }
        if let Some(a) = active
            && a.active_count() == 0
        {
            return SelectivityVector::empty(len);
        }
        if matches!(self.kind, RuntimeFilterKind::Empty) {
            return SelectivityVector::empty(len);
        }

        let active_bm = active.and_then(|s| s.as_bitmap());
        let flat_holder;
        let flat = match vec {
            Vector::Flat(f) => f,
            Vector::Constant(c) => {
                let pass = self.scalar_might_match(&c.value);
                return if !pass {
                    SelectivityVector::empty(len)
                } else if let Some(a) = active {
                    a.clone()
                } else {
                    SelectivityVector::all(len)
                };
            }
            Vector::Dictionary(_) => {
                flat_holder = vec.to_flat();
                &flat_holder
            }
        };

        match (&self.kind, flat) {
            (
                RuntimeFilterKind::Int32 {
                    min,
                    max,
                    exact_bitset,
                    bloom,
                },
                FlatVector::Int32 { values, nulls },
            )
            | (
                RuntimeFilterKind::Int32 {
                    min,
                    max,
                    exact_bitset,
                    bloom,
                },
                FlatVector::Date32 { values, nulls },
            ) => {
                let slice = values.as_slice();
                let lo = *min;
                let hi = *max;
                let bm = if let Some(bs) = exact_bitset {
                    eval_words_with_masks(len, active_bm, nulls.as_ref(), |i| {
                        let v = slice[i];
                        if v < lo || v > hi {
                            return false;
                        }
                        let off = (v as i64 - lo as i64) as u64;
                        bs.might_contain_offset(off)
                    })
                } else if let Some(bf) = bloom {
                    eval_words_with_masks(len, active_bm, nulls.as_ref(), |i| {
                        let v = slice[i];
                        v >= lo && v <= hi && bf.might_contain_i64(i64::from(v))
                    })
                } else {
                    eval_words_with_masks(len, active_bm, nulls.as_ref(), |i| {
                        let v = slice[i];
                        v >= lo && v <= hi
                    })
                };
                SelectivityVector::from_bitmap(bm)
            }
            (
                kind @ RuntimeFilterKind::Int64 { .. },
                FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls },
            ) => eval_i64(kind, len, active_bm, nulls.as_ref(), |r| Some(values[r])),
            (
                kind @ RuntimeFilterKind::Int64 { .. },
                FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls },
            ) => eval_i64(kind, len, active_bm, nulls.as_ref(), |r| {
                Some(i64::from(values[r]))
            }),
            (
                kind @ RuntimeFilterKind::Int64 { .. },
                FlatVector::Decimal128 {
                    values,
                    nulls,
                    scale,
                    ..
                },
            ) if matches!(self.logical_type,Some(DataType::Decimal(_,s)) if s==*scale) => {
                eval_i64(kind, len, active_bm, nulls.as_ref(), |r| {
                    i64::try_from(values[r]).ok()
                })
            }
            (
                RuntimeFilterKind::Utf8 { min, max, bloom },
                FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                },
            ) => {
                let v_slice = views.as_slice();
                let bm = eval_words_with_masks(len, active_bm, nulls.as_ref(), |i| {
                    let s = v_slice[i].as_str(buffers);
                    if s < min.as_str() || s > max.as_str() {
                        return false;
                    }
                    bloom.might_contain_hash(hash_bytes(s.as_bytes()))
                });
                SelectivityVector::from_bitmap(bm)
            }
            _ => {
                // Safe scalar fallback if types differ (e.g. Int32 vs Int64 join key)
                let bm = eval_words_with_masks(len, active_bm, None, |i| {
                    self.scalar_might_match(&vec.get_scalar(i))
                });
                SelectivityVector::from_bitmap(bm)
            }
        }
    }

    #[inline]
    fn scalar_might_match(&self, sv: &ScalarValue) -> bool {
        if sv.is_null() {
            return false;
        }
        match (&self.kind, sv) {
            (RuntimeFilterKind::Range { min, max }, value) => {
                value.sql_partial_cmp(min).is_none_or(|ord| ord.is_ge())
                    && value.sql_partial_cmp(max).is_none_or(|ord| ord.is_le())
            }
            (RuntimeFilterKind::Empty, _) => false,
            (RuntimeFilterKind::Int64 { .. }, ScalarValue::Decimal128(v, _, scale)) if matches!(self.logical_type,Some(DataType::Decimal(_,s)) if s==*scale) => {
                i64::try_from(*v).is_ok_and(|x| self.scalar_might_match(&ScalarValue::Int64(x)))
            }
            (RuntimeFilterKind::Int32 { .. }, ScalarValue::Int64(v)) => {
                i32::try_from(*v).is_ok_and(|v| self.scalar_might_match(&ScalarValue::Int32(v)))
            }
            (
                RuntimeFilterKind::Int32 {
                    min,
                    max,
                    exact_bitset,
                    bloom,
                },
                ScalarValue::Int32(v) | ScalarValue::Date32(v),
            ) => {
                if *v < *min || *v > *max {
                    return false;
                }
                if let Some(bs) = exact_bitset {
                    let off = (*v as i64 - *min as i64) as u64;
                    return bs.might_contain_offset(off);
                }
                if let Some(bf) = bloom {
                    return bf.might_contain_i64(i64::from(*v));
                }
                true
            }
            (
                RuntimeFilterKind::Int64 {
                    min,
                    max,
                    exact_bitset,
                    bloom,
                },
                ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v),
            ) => {
                if *v < *min || *v > *max {
                    return false;
                }
                if let Some(bs) = exact_bitset {
                    let off = (*v as u64).wrapping_sub(*min as u64);
                    return bs.might_contain_offset(off);
                }
                if let Some(bf) = bloom {
                    return bf.might_contain_i64(*v);
                }
                true
            }
            (
                RuntimeFilterKind::Int64 {
                    min,
                    max,
                    exact_bitset,
                    bloom,
                },
                ScalarValue::Int32(v) | ScalarValue::Date32(v),
            ) => {
                let v64 = *v as i64;
                if v64 < *min || v64 > *max {
                    return false;
                }
                if let Some(bs) = exact_bitset {
                    let off = (v64 as u64).wrapping_sub(*min as u64);
                    return bs.might_contain_offset(off);
                }
                if let Some(bf) = bloom {
                    return bf.might_contain_i64(v64);
                }
                true
            }
            (RuntimeFilterKind::Utf8 { min, max, bloom }, ScalarValue::Utf8(s)) => {
                if s.as_str() < min.as_str() || s.as_str() > max.as_str() {
                    return false;
                }
                bloom.might_contain_hash(hash_bytes(s.as_bytes()))
            }
            _ => true,
        }
    }
}

fn eval_i64(
    kind: &RuntimeFilterKind,
    len: usize,
    active: Option<&Bitmap>,
    valid: Option<&Bitmap>,
    at: impl Fn(usize) -> Option<i64>,
) -> SelectivityVector {
    let RuntimeFilterKind::Int64 {
        min,
        max,
        exact_bitset,
        bloom,
    } = kind
    else {
        unreachable!()
    };
    let checked = |r| at(r).filter(|v| v >= min && v <= max);
    let mask = if let Some(bits) = exact_bitset {
        eval_words_with_masks(len, active, valid, |r| {
            checked(r)
                .is_some_and(|v| bits.might_contain_offset((v as u64).wrapping_sub(*min as u64)))
        })
    } else if let Some(bloom) = bloom {
        eval_words_with_masks(len, active, valid, |r| {
            checked(r).is_some_and(|v| bloom.might_contain_i64(v))
        })
    } else {
        eval_words_with_masks(len, active, valid, |r| checked(r).is_some())
    };
    SelectivityVector::from_bitmap(mask)
}

fn bitset_covers_range(min: i64, max: i64, words: &ExactBitset) -> bool {
    min <= max && words.covers_offset((max as u64).wrapping_sub(min as u64))
}

#[inline]
fn eval_words_with_masks(
    len: usize,
    active_bm: Option<&Bitmap>,
    nulls_bm: Option<&Bitmap>,
    mut pred: impl FnMut(usize) -> bool,
) -> Bitmap {
    let nw = len.div_ceil(64);
    let mut words = MutableBuffer::<u64>::with_capacity(nw);
    let full_chunks = len / 64;

    for w_idx in 0..full_chunks {
        let base_mask = match (active_bm, nulls_bm) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => u64::MAX,
        };
        if base_mask == 0 {
            words.push(0);
            continue;
        }
        let base = w_idx * 64;
        let mut word = 0u64;
        if active_bm.is_none() && nulls_bm.is_none() {
            for bit in 0..64 {
                word |= u64::from(pred(base + bit)) << bit;
            }
        } else {
            let mut rem = base_mask;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                word |= u64::from(pred(base + bit)) << bit;
            }
        }
        words.push(word);
    }

    let tail = len % 64;
    if tail != 0 {
        let w_idx = full_chunks;
        let base_mask = match (active_bm, nulls_bm) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => (1u64 << tail) - 1,
        };
        if base_mask == 0 {
            words.push(0);
        } else {
            let base = full_chunks * 64;
            let mut word = 0u64;
            let mut rem = base_mask;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                word |= u64::from(pred(base + bit)) << bit;
            }
            words.push(word);
        }
    }

    Bitmap::from_raw_words(words.freeze(), len)
}

#[cfg(test)]
mod domain_tests {
    use super::*;

    #[test]
    fn int_domain_maps_widths_logical_types_and_rejects_overflow() {
        let i32_rf = RuntimeFilter::from_int_domain("a", &DataType::Int32, -5, 10, None, 0.25)
            .expect("i32 fits");
        assert!(matches!(
            i32_rf.kind,
            RuntimeFilterKind::Int32 {
                min: -5,
                max: 10,
                exact_bitset: None,
                bloom: None
            }
        ));
        assert_eq!(i32_rf.logical_type(), None);

        let date_rf = RuntimeFilter::from_int_domain(
            "d",
            &DataType::Date32,
            100,
            102,
            Some(vec![0b101u64].into()),
            0.5,
        )
        .expect("date32 fits");
        assert!(date_rf.is_date32());
        assert!(date_rf.is_exact());

        let ts_rf =
            RuntimeFilter::from_int_domain("ts", &DataType::TimestampMicros, 1, 2, None, 0.1)
                .expect("ts fits");
        assert_eq!(ts_rf.logical_type(), Some(&DataType::TimestampMicros));

        let dec = DataType::Decimal(15, 2);
        let dec_rf =
            RuntimeFilter::from_int_domain("dec", &dec, -100, 100, None, 0.2).expect("dec fits");
        assert_eq!(dec_rf.logical_type(), Some(&dec));

        assert!(
            RuntimeFilter::from_int_domain(
                "overflow",
                &DataType::Int32,
                0,
                i64::from(i32::MAX) + 1,
                None,
                0.5
            )
            .is_none()
        );
        assert!(RuntimeFilter::from_int_domain("s", &DataType::Utf8, 0, 1, None, 0.5).is_none());
        assert_eq!(
            RuntimeFilter::empty_for_type("d", &DataType::Date32).logical_type(),
            Some(&DataType::Date32)
        );
        assert_eq!(
            RuntimeFilter::empty_for_type("ts", &DataType::TimestampMicros).logical_type(),
            Some(&DataType::TimestampMicros)
        );
        assert_eq!(
            RuntimeFilter::empty_for_type("dec", &dec).logical_type(),
            Some(&dec)
        );
        assert_eq!(
            RuntimeFilter::empty_for_type("i", &DataType::Int64).logical_type(),
            None
        );
    }
}
