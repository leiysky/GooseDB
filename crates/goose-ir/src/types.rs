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
use std::collections::HashSet;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;

use crate::error::IrError;

/// Logical data types supported by the Goose IR and execution engine.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum DataType {
    Boolean,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal(u8, i8),
    Utf8,
    /// Days since Unix epoch (1970-01-01).
    Date32,
    /// Microseconds since Unix epoch (1970-01-01T00:00:00Z).
    TimestampMicros,
    /// Self-contained binary semi-structured value (trailer-rooted layout).
    Variant,
    Null,
    Int8,
    Int16,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Binary,
}

impl DataType {
    /// Cold planning estimate for one decoded value.
    pub fn nominal_byte_width(&self) -> usize {
        match self {
            Self::Boolean | Self::Null | Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 | Self::Date32 => 4,
            Self::Int64 | Self::UInt64 | Self::Float64 | Self::TimestampMicros => 8,
            Self::Decimal(..) => 16,
            Self::Utf8 | Self::Binary => 24,
            Self::Variant => 32,
        }
    }

    pub fn is_variable_width(&self) -> bool {
        matches!(self, Self::Utf8 | Self::Binary | Self::Variant)
    }

    pub fn is_signed_integer(&self) -> bool {
        matches!(self, Self::Int8 | Self::Int16 | Self::Int32 | Self::Int64)
    }

    pub fn is_unsigned_integer(&self) -> bool {
        matches!(
            self,
            Self::UInt8 | Self::UInt16 | Self::UInt32 | Self::UInt64
        )
    }

    pub fn is_integer(&self) -> bool {
        self.is_signed_integer() || self.is_unsigned_integer()
    }

    pub fn integer_bits(&self) -> Option<u32> {
        Some(match self {
            Self::Int8 | Self::UInt8 => 8,
            Self::Int16 | Self::UInt16 => 16,
            Self::Int32 | Self::UInt32 => 32,
            Self::Int64 | Self::UInt64 => 64,
            _ => return None,
        })
    }

    /// Every value of this type is exactly representable in the destination.
    pub fn widens_to(&self, dest: &Self) -> bool {
        if self == dest {
            return true;
        }
        match (self, dest) {
            (Self::Float32, Self::Float64) => true,
            (src, Self::Decimal(q, t)) => crate::decimal::parts(src).is_some_and(|(p, s)| {
                *t >= s && i16::from(*q) - i16::from(*t) >= i16::from(p) - i16::from(s)
            }),
            _ => match (self.integer_bits(), dest.integer_bits()) {
                (Some(a), Some(b)) if self.is_signed_integer() == dest.is_signed_integer() => {
                    a <= b
                }
                (Some(a), Some(b)) => self.is_unsigned_integer() && a < b,
                _ => false,
            },
        }
    }

    fn integer_super_type(lhs: &Self, rhs: &Self) -> Option<Self> {
        let l = lhs.integer_bits()?;
        let r = rhs.integer_bits()?;
        let signed = lhs.is_signed_integer() || rhs.is_signed_integer();
        let bits = if lhs.is_signed_integer() != rhs.is_signed_integer() {
            let (s, u) = if lhs.is_signed_integer() {
                (l, r)
            } else {
                (r, l)
            };
            if u >= s {
                u * 2
            } else {
                s
            }
        } else {
            l.max(r)
        };
        Some(match (signed, bits) {
            (true, 8) => Self::Int8,
            (true, 16) => Self::Int16,
            (true, 32) => Self::Int32,
            (true, 64) => Self::Int64,
            (true, 128) => Self::Decimal(20, 0),
            (false, 8) => Self::UInt8,
            (false, 16) => Self::UInt16,
            (false, 32) => Self::UInt32,
            (false, 64) => Self::UInt64,
            _ => unreachable!("invalid integer width"),
        })
    }

    pub fn is_float(&self) -> bool {
        matches!(self, DataType::Float32 | DataType::Float64)
    }

    pub fn is_numeric(&self) -> bool {
        self.is_integer() || self.is_float() || matches!(self, Self::Decimal(..))
    }

    /// Computes the canonical common super-type for two data types across binary operations,
    /// comparisons, CASE branches, COALESCE, IN lists, and set operations.
    pub fn super_type(lhs: &DataType, rhs: &DataType) -> Option<DataType> {
        if lhs == rhs {
            return Some(lhs.clone());
        }
        match (lhs, rhs) {
            (DataType::Decimal(..), other) | (other, DataType::Decimal(..))
                if other.is_numeric() =>
            {
                if other.is_float() {
                    return Some(DataType::Float64);
                }
                let (p, s) = crate::decimal::parts(lhs)?;
                let (q, t) = crate::decimal::parts(rhs)?;
                Some(DataType::Decimal(
                    ((p - s as u8).max(q - t as u8) + s.max(t) as u8).min(38),
                    s.max(t),
                ))
            }
            (DataType::Null, other) | (other, DataType::Null) => Some(other.clone()),
            (a, b) if a.is_integer() && b.is_integer() => Self::integer_super_type(a, b),
            (a, b)
                if (a.is_float() && (b.is_float() || b.is_integer()))
                    || (a.is_integer() && b.is_float()) =>
            {
                Some(Self::Float64)
            }
            (DataType::Date32, DataType::TimestampMicros)
            | (DataType::TimestampMicros, DataType::Date32) => Some(DataType::TimestampMicros),
            (DataType::Date32, DataType::Utf8) | (DataType::Utf8, DataType::Date32) => {
                Some(DataType::Date32)
            }
            (DataType::Variant, _) | (_, DataType::Variant) => Some(DataType::Variant),
            _ => None,
        }
    }

    /// Coerce two data types for binary operations or comparisons.
    pub fn coerce(lhs: &DataType, rhs: &DataType) -> Option<DataType> {
        Self::super_type(lhs, rhs)
    }
}

/// Unique logical column identifier scoped within a bound query plan.
///
/// `ColumnId::UNBOUND` (`ColumnId(0)`) denotes an unbound / hand-constructed expression or field
/// that falls back to `(qualifier, name)` lookup. Bound columns minted by `SqlBinder`,
/// `DataFrame`, and optimizer rules always carry non-zero `ColumnId`s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct ColumnId(pub u32);

impl ColumnId {
    pub const UNBOUND: Self = Self(0);

    #[inline]
    pub const fn is_bound(self) -> bool {
        self.0 != 0
    }
}

impl fmt::Display for ColumnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{}", self.0)
    }
}

/// Monotonic generator for globally unique [`ColumnId`]s.
///
/// Backed by an atomic counter so independently constructed subqueries, CTEs, DataFrames, and
/// optimizer rewrites never allocate colliding `ColumnId`s.
#[derive(Debug)]
pub struct ColumnIdGenerator {
    next: std::sync::atomic::AtomicU32,
}

impl ColumnIdGenerator {
    pub const fn new() -> Self {
        Self::with_start(1)
    }

    pub const fn with_start(start: u32) -> Self {
        Self {
            next: std::sync::atomic::AtomicU32::new(if start == 0 { 1 } else { start }),
        }
    }

    #[inline]
    pub fn next_id(&self) -> ColumnId {
        let id = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        ColumnId(if id == 0 {
            self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        } else {
            id
        })
    }
}

impl Default for ColumnIdGenerator {
    fn default() -> Self {
        Self::new()
    }
}

static GLOBAL_COLUMN_ID_GEN: ColumnIdGenerator = ColumnIdGenerator::new();

/// Allocates a globally unique non-zero [`ColumnId`].
#[inline]
pub fn next_column_id() -> ColumnId {
    GLOBAL_COLUMN_ID_GEN.next_id()
}

/// Authoritative column identity key used across optimizer and planner maps/sets.
///
/// Bound columns carry [`ColumnKey::Id`], eliminating display-name collisions across self-joins,
/// duplicate aliases, and aggregate outputs; unbound test-constructed columns fall back to
/// [`ColumnKey::Name`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ColumnKey {
    Id(ColumnId),
    Name(String),
}

impl ColumnKey {
    pub fn from_field(field: &Field) -> Self {
        match field.id {
            Some(id) if id.is_bound() => Self::Id(id),
            _ => Self::Name(field.name.clone()),
        }
    }

    pub fn from_column(id: ColumnId, name: &str) -> Self {
        if id.is_bound() {
            Self::Id(id)
        } else {
            Self::Name(name.to_owned())
        }
    }
}

/// A column field inside a `Schema`.
#[derive(Debug, Clone)]
pub struct Field {
    pub id: Option<ColumnId>,
    pub qualifier: Option<String>,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

impl PartialEq for Field {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.name == other.name
            && self.data_type == other.data_type
            && self.nullable == other.nullable
    }
}

impl Eq for Field {}

impl Hash for Field {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.id.hash(state);
        self.name.hash(state);
        self.data_type.hash(state);
        self.nullable.hash(state);
    }
}

impl Field {
    pub fn new(name: impl Into<String>, data_type: DataType, nullable: bool) -> Self {
        Self {
            id: None,
            qualifier: None,
            name: name.into(),
            data_type,
            nullable,
        }
    }

    pub fn with_id(mut self, id: ColumnId) -> Self {
        self.id = if id.is_bound() { Some(id) } else { None };
        self
    }

    pub fn with_id_opt(mut self, id: Option<ColumnId>) -> Self {
        self.id = id.filter(|id| id.is_bound());
        self
    }

    #[inline]
    pub fn column_id(&self) -> ColumnId {
        self.id.unwrap_or(ColumnId::UNBOUND)
    }

    #[inline]
    pub fn key(&self) -> ColumnKey {
        ColumnKey::from_field(self)
    }

    pub fn with_qualifier(mut self, qualifier: impl Into<String>) -> Self {
        self.qualifier = Some(qualifier.into());
        self
    }

    pub fn with_nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }
}

/// Ordered collection of column fields describing a relation's rows.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct Schema {
    pub fields: Vec<Field>,
}

impl Schema {
    pub fn nominal_row_bytes(&self) -> usize {
        self.fields
            .iter()
            .map(|f| f.data_type.nominal_byte_width())
            .sum::<usize>()
            .max(1)
    }

    /// Physical positions of the requested columns in schema order.
    pub fn required_indices(&self, required: &HashSet<ColumnKey>) -> Vec<usize> {
        self.fields
            .iter()
            .enumerate()
            .filter_map(|(index, field)| required.contains(&field.key()).then_some(index))
            .collect()
    }

    pub fn projected_nominal_row_bytes(&self, projection: Option<&[usize]>) -> usize {
        projection.map_or_else(
            || self.nominal_row_bytes(),
            |indices| {
                indices
                    .iter()
                    .filter_map(|&i| self.fields.get(i))
                    .map(|f| f.data_type.nominal_byte_width())
                    .sum::<usize>()
                    .max(1)
            },
        )
    }

    pub fn has_variable_width_fields(&self) -> bool {
        self.fields.iter().any(|f| f.data_type.is_variable_width())
    }

    pub fn empty() -> Self {
        Self { fields: Vec::new() }
    }

    pub fn new(fields: Vec<Field>) -> Self {
        Self { fields }
    }

    pub fn len(&self) -> usize {
        self.fields.len()
    }

    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    pub fn fields(&self) -> &[Field] {
        &self.fields
    }

    pub fn field(&self, index: usize) -> &Field {
        &self.fields[index]
    }

    /// Returns true when both schemas have identical field names, data types, and nullability
    /// (ignoring logical `ColumnId` and `qualifier` display metadata).
    pub fn same_layout(&self, other: &Schema) -> bool {
        self.fields.len() == other.fields.len()
            && self.fields.iter().zip(&other.fields).all(|(a, b)| {
                a.name == b.name && a.data_type == b.data_type && a.nullable == b.nullable
            })
    }

    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }

    pub fn index_of_id(&self, id: ColumnId) -> Option<usize> {
        if !id.is_bound() {
            return None;
        }
        self.fields.iter().position(|f| f.id == Some(id))
    }

    pub fn index_of_key(&self, key: &ColumnKey) -> Option<usize> {
        match key {
            ColumnKey::Id(id) => self.index_of_id(*id),
            ColumnKey::Name(name) => self.index_of(name),
        }
    }

    /// Resolves a bound reference by [`ColumnId`]. Fields supplied by Arrow and other
    /// physical sources can have no planner ID. Resolve those fields, and unbound
    /// references, by qualifier and name.
    pub fn resolve_column(
        &self,
        id: ColumnId,
        qualifier: Option<&str>,
        name: &str,
    ) -> Option<usize> {
        if id.is_bound() {
            if let Some(idx) = self.index_of_id(id) {
                return Some(idx);
            }
            return self
                .index_of_column(qualifier, name)
                .filter(|&idx| self.fields[idx].id.is_none());
        }
        self.index_of_column(qualifier, name)
    }

    pub fn index_of_column(&self, qualifier: Option<&str>, name: &str) -> Option<usize> {
        if let Some(q) = qualifier {
            return self.fields.iter().position(|f| {
                (f.qualifier.as_deref() == Some(q) && f.name == name)
                    || f.name
                        .strip_prefix(q)
                        .and_then(|rest| rest.strip_prefix('.'))
                        == Some(name)
            });
        }
        self.index_of(name)
    }

    /// Returns a copy of this schema where every field is stamped with a fresh [`ColumnId`] from
    /// `gen`.
    pub fn with_fresh_ids(&self, gen: &ColumnIdGenerator) -> Self {
        Self::new(
            self.fields
                .iter()
                .map(|f| f.clone().with_id(gen.next_id()))
                .collect(),
        )
    }

    /// Returns a copy of this schema where every field is stamped with a globally unique
    /// [`ColumnId`].
    pub fn with_global_ids(&self) -> Self {
        Self::new(
            self.fields
                .iter()
                .map(|f| f.clone().with_id(next_column_id()))
                .collect(),
        )
    }

    pub fn field_by_name(&self, name: &str) -> Option<&Field> {
        self.index_of(name).map(|i| &self.fields[i])
    }

    pub fn project(&self, indices: &[usize]) -> Result<Schema, IrError> {
        let mut projected = Vec::with_capacity(indices.len());
        for &idx in indices {
            let field = self.fields.get(idx).ok_or_else(|| {
                IrError::invalid_plan(format!(
                    "Column index {idx} out of bounds for schema of len {}",
                    self.fields.len()
                ))
            })?;
            projected.push(field.clone());
        }
        Ok(Schema::new(projected))
    }

    pub fn merge(&self, other: &Schema) -> Schema {
        let mut fields = Vec::with_capacity(self.fields.len() + other.fields.len());
        fields.extend(self.fields.iter().cloned());
        fields.extend(other.fields.iter().cloned());
        Schema::new(fields)
    }

    pub fn with_qualifier(&self, qualifier: impl Into<String>) -> Schema {
        let q = qualifier.into();
        Schema::new(
            self.fields
                .iter()
                .map(|f| f.clone().with_qualifier(q.clone()))
                .collect(),
        )
    }
}

/// Normalize float bits for consistent `Eq`, `Hash`, and `Ord`:
/// `-0.0` is canonicalized to `+0.0`, and any `NaN` to `f32::NAN` / `f64::NAN`.
#[inline]
pub fn canonical_f32_bits(v: f32) -> u32 {
    if v.is_nan() {
        f32::NAN.to_bits()
    } else if v == 0.0 {
        0
    } else {
        v.to_bits()
    }
}

#[inline]
pub fn canonical_f64_bits(v: f64) -> u64 {
    if v.is_nan() {
        f64::NAN.to_bits()
    } else if v == 0.0 {
        0
    } else {
        v.to_bits()
    }
}

macro_rules! impl_ordered_float {
    ($Name:ident, $Float:ty, $canon:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, Copy)]
        pub struct $Name(pub $Float);

        impl $Name {
            #[inline]
            pub fn into_inner(self) -> $Float {
                self.0
            }
        }

        impl PartialEq for $Name {
            #[inline]
            fn eq(&self, other: &Self) -> bool {
                $canon(self.0) == $canon(other.0)
            }
        }
        impl Eq for $Name {}

        impl Hash for $Name {
            #[inline]
            fn hash<H: Hasher>(&self, state: &mut H) {
                $canon(self.0).hash(state);
            }
        }

        impl PartialOrd for $Name {
            #[inline]
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        impl Ord for $Name {
            #[inline]
            fn cmp(&self, other: &Self) -> Ordering {
                self.0
                    .partial_cmp(&other.0)
                    .unwrap_or_else(|| self.0.is_nan().cmp(&other.0.is_nan()))
            }
        }
    };
}

impl_ordered_float!(
    OrderedF32,
    f32,
    canonical_f32_bits,
    "Canonical SQL-ordered `f32` wrapper (`-0.0 == +0.0`, `NaN == NaN` and sorts last)."
);
impl_ordered_float!(
    OrderedF64,
    f64,
    canonical_f64_bits,
    "Canonical SQL-ordered `f64` wrapper (`-0.0 == +0.0`, `NaN == NaN` and sorts last)."
);

const MICROS_PER_DAY_I64: i64 = 86_400_000_000;
const MICROS_PER_DAY_I128: i128 = 86_400_000_000;

#[inline]
pub fn cmp_i64_f64(a: i64, b: f64) -> Option<Ordering> {
    if b.is_nan() {
        return Some(Ordering::Less);
    }
    // i64::MIN == -2^63 is exactly representable in f64; 2^63 == 9223372036854775808.0 is exact
    // and strictly greater than i64::MAX (2^63 - 1).
    if b < -9_223_372_036_854_775_808.0 {
        return Some(Ordering::Greater);
    }
    if b >= 9_223_372_036_854_775_808.0 {
        return Some(Ordering::Less);
    }
    let trunc = b.trunc() as i64;
    match a.cmp(&trunc) {
        Ordering::Equal => 0.0_f64.partial_cmp(&b.fract()),
        ord => Some(ord),
    }
}

#[inline]
pub fn cmp_u64_f64(a: u64, b: f64) -> Option<Ordering> {
    cmp_integer_f64(i128::from(a), b)
}

#[inline]
fn cmp_integer_f64(a: i128, b: f64) -> Option<Ordering> {
    if b.is_nan() {
        return Some(Ordering::Less);
    }
    // Every accepted integer is representable in i128. Saturation of an out-of-range
    // float is still far beyond the range of any signed or unsigned 64-bit operand.
    match a.cmp(&(b.trunc() as i128)) {
        Ordering::Equal => 0.0_f64.partial_cmp(&b.fract()),
        ord => Some(ord),
    }
}

/// Typed scalar literal value used in IR expressions, tests, and constants.
#[derive(Debug, Clone)]
pub enum ScalarValue {
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    Decimal128(i128, u8, i8),
    Utf8(String),
    Date32(i32),
    TimestampMicros(i64),
    Variant(crate::variant::VariantValue),
    Null(DataType),
    Int8(i8),
    Int16(i16),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Binary(Vec<u8>),
}

impl ScalarValue {
    pub fn data_type(&self) -> DataType {
        match self {
            ScalarValue::Decimal128(_, p, s) => DataType::Decimal(*p, *s),
            ScalarValue::Boolean(_) => DataType::Boolean,
            ScalarValue::Int32(_) => DataType::Int32,
            ScalarValue::Int64(_) => DataType::Int64,
            ScalarValue::Float32(_) => DataType::Float32,
            ScalarValue::Float64(_) => DataType::Float64,
            ScalarValue::Utf8(_) => DataType::Utf8,
            ScalarValue::Date32(_) => DataType::Date32,
            ScalarValue::TimestampMicros(_) => DataType::TimestampMicros,
            ScalarValue::Variant(_) => DataType::Variant,
            Self::Int8(_) => DataType::Int8,
            Self::Int16(_) => DataType::Int16,
            Self::UInt8(_) => DataType::UInt8,
            Self::UInt16(_) => DataType::UInt16,
            Self::UInt32(_) => DataType::UInt32,
            Self::UInt64(_) => DataType::UInt64,
            Self::Binary(_) => DataType::Binary,
            ScalarValue::Null(dt) => dt.clone(),
        }
    }

    /// Exact mathematical value of any signed or unsigned integer.
    pub fn as_integer(&self) -> Option<i128> {
        Some(match self {
            Self::Int32(v) => i128::from(*v),
            Self::Int64(v) => i128::from(*v),
            Self::Int8(v) => i128::from(*v),
            Self::Int16(v) => i128::from(*v),
            Self::UInt8(v) => i128::from(*v),
            Self::UInt16(v) => i128::from(*v),
            Self::UInt32(v) => i128::from(*v),
            Self::UInt64(v) => i128::from(*v),
            _ => return None,
        })
    }

    pub fn from_integer(value: i128, target: &DataType) -> Result<Self, IrError> {
        let overflow = |_| IrError::overflow(format!("Integer {value} overflows {target}"));
        match target {
            DataType::Int32 => i32::try_from(value).map(Self::Int32).map_err(overflow),
            DataType::Int64 => i64::try_from(value).map(Self::Int64).map_err(overflow),
            DataType::Int8 => i8::try_from(value).map(Self::Int8).map_err(overflow),
            DataType::Int16 => i16::try_from(value).map(Self::Int16).map_err(overflow),
            DataType::UInt8 => u8::try_from(value).map(Self::UInt8).map_err(overflow),
            DataType::UInt16 => u16::try_from(value).map(Self::UInt16).map_err(overflow),
            DataType::UInt32 => u32::try_from(value).map(Self::UInt32).map_err(overflow),
            DataType::UInt64 => u64::try_from(value).map(Self::UInt64).map_err(overflow),
            _ => Err(IrError::type_mismatch(format!(
                "{target} is not an integer type"
            ))),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, ScalarValue::Null(_))
    }

    fn discriminant(&self) -> u8 {
        match self {
            ScalarValue::Decimal128(..) => 9,
            ScalarValue::Variant(_) => 10,
            ScalarValue::Null(_) => 0,
            ScalarValue::Boolean(_) => 1,
            ScalarValue::Int32(_) => 2,
            ScalarValue::Int64(_) => 3,
            ScalarValue::Float32(_) => 4,
            ScalarValue::Float64(_) => 5,
            ScalarValue::Utf8(_) => 6,
            ScalarValue::Date32(_) => 7,
            ScalarValue::TimestampMicros(_) => 8,
            Self::Int8(_) => 11,
            Self::Int16(_) => 12,
            Self::UInt8(_) => 13,
            Self::UInt16(_) => 14,
            Self::UInt32(_) => 15,
            Self::UInt64(_) => 16,
            Self::Binary(_) => 17,
        }
    }

    /// SQL comparison ordering between non-null values (coercing numeric types if needed).
    /// Returns `None` if either side is null or types are incompatible.
    pub fn sql_partial_cmp(&self, other: &Self) -> Option<Ordering> {
        if self.is_null() || other.is_null() {
            return None;
        }
        if matches!(self, Self::Decimal128(..)) || matches!(other, Self::Decimal128(..)) {
            if let (Some((a, s)), Some((b, t))) = (
                crate::decimal::coefficient(self),
                crate::decimal::coefficient(other),
            ) {
                return Some(crate::decimal::compare(a, s, b, t));
            }
            return match (
                self.cast_to(&DataType::Float64).ok()?,
                other.cast_to(&DataType::Float64).ok()?,
            ) {
                (Self::Float64(a), Self::Float64(b))
                    if self.data_type().is_numeric() && other.data_type().is_numeric() =>
                {
                    Some(OrderedF64(a).cmp(&OrderedF64(b)))
                }
                _ => None,
            };
        }
        match (self, other) {
            (ScalarValue::Boolean(a), ScalarValue::Boolean(b)) => Some(a.cmp(b)),
            (Self::Float32(a), Self::Float32(b)) => Some(OrderedF32(*a).cmp(&OrderedF32(*b))),
            (Self::Float32(a), Self::Float64(b)) => {
                Some(OrderedF64(f64::from(*a)).cmp(&OrderedF64(*b)))
            }
            (Self::Float64(a), Self::Float32(b)) => {
                Some(OrderedF64(*a).cmp(&OrderedF64(f64::from(*b))))
            }
            (Self::Float64(a), Self::Float64(b)) => Some(OrderedF64(*a).cmp(&OrderedF64(*b))),
            (Self::Float64(a), b) => cmp_integer_f64(b.as_integer()?, *a).map(Ordering::reverse),
            (Self::Float32(a), b) => {
                cmp_integer_f64(b.as_integer()?, f64::from(*a)).map(Ordering::reverse)
            }
            (a, Self::Float64(b)) => cmp_integer_f64(a.as_integer()?, *b),
            (a, Self::Float32(b)) => cmp_integer_f64(a.as_integer()?, f64::from(*b)),
            (Self::Binary(a), Self::Binary(b)) => Some(a.cmp(b)),
            (ScalarValue::Utf8(a), ScalarValue::Utf8(b)) => Some(a.cmp(b)),
            (ScalarValue::Date32(days), ScalarValue::TimestampMicros(us)) => {
                Some((i128::from(*days) * MICROS_PER_DAY_I128).cmp(&i128::from(*us)))
            }
            (ScalarValue::TimestampMicros(us), ScalarValue::Date32(days)) => {
                Some(i128::from(*us).cmp(&(i128::from(*days) * MICROS_PER_DAY_I128)))
            }
            (ScalarValue::Date32(a), ScalarValue::Date32(b)) => Some(a.cmp(b)),
            (ScalarValue::TimestampMicros(a), ScalarValue::TimestampMicros(b)) => Some(a.cmp(b)),
            (ScalarValue::Date32(a), ScalarValue::Utf8(b)) => {
                parse_date32(b).ok().map(|b_days| a.cmp(&b_days))
            }
            (ScalarValue::Utf8(a), ScalarValue::Date32(b)) => {
                parse_date32(a).ok().map(|a_days| a_days.cmp(b))
            }
            (ScalarValue::Variant(a), ScalarValue::Variant(b)) => Some(a.cmp(b)),
            (a, b) => Some(a.as_integer()?.cmp(&b.as_integer()?)),
        }
    }

    pub fn cast_to(&self, target: &DataType) -> Result<ScalarValue, IrError> {
        if let DataType::Decimal(precision, scale) = target {
            crate::decimal::decimal_type((*precision).into(), (*scale).into())?;
        }
        if &self.data_type() == target {
            return Ok(self.clone());
        }
        if self.is_null() {
            return Ok(ScalarValue::Null(target.clone()));
        }
        if let ScalarValue::Variant(v) = self {
            return cast_variant_ref(v.as_ref(), target);
        }
        if matches!(target, DataType::Variant) {
            let v = match self {
                ScalarValue::Boolean(b) => crate::variant::VariantValue::boolean(*b),
                ScalarValue::Int32(i) => crate::variant::VariantValue::int(i64::from(*i)),
                ScalarValue::Int64(i) => crate::variant::VariantValue::int(*i),
                Self::Int8(n) => crate::variant::VariantValue::int(i64::from(*n)),
                Self::Int16(n) => crate::variant::VariantValue::int(i64::from(*n)),
                Self::UInt8(n) => crate::variant::VariantValue::uint(u64::from(*n)),
                Self::UInt16(n) => crate::variant::VariantValue::uint(u64::from(*n)),
                Self::UInt32(n) => crate::variant::VariantValue::uint(u64::from(*n)),
                Self::UInt64(n) => crate::variant::VariantValue::uint(*n),
                Self::Binary(b) => crate::variant::VariantValue::binary(b)?,
                ScalarValue::Float32(f) => crate::variant::VariantValue::float(f64::from(*f)),
                ScalarValue::Float64(f) => crate::variant::VariantValue::float(*f),
                ScalarValue::Decimal128(d, _, s) => {
                    crate::variant::VariantValue::decimal128(*d, *s)
                }
                ScalarValue::Utf8(s) => crate::variant::VariantValue::string(s)?,
                ScalarValue::Date32(d) => crate::variant::VariantValue::date32(*d),
                ScalarValue::TimestampMicros(us) => {
                    crate::variant::VariantValue::timestamp_micros(*us)
                }
                ScalarValue::Variant(v) => v.clone(),
                ScalarValue::Null(_) => unreachable!(),
            };
            return Ok(ScalarValue::Variant(v));
        }
        match (self, target) {
            (val, DataType::Decimal(p, s)) => {
                if let Some((v, t)) = crate::decimal::coefficient(val).or_else(|| match val {
                    Self::Boolean(value) => Some((i128::from(*value), 0)),
                    _ => None,
                }) {
                    crate::decimal::checked(crate::decimal::rescale(v, t, *s)?, *p, *s)
                } else {
                    crate::decimal::parse(&val.to_string(), *p, *s)
                }
            }
            (Self::Decimal128(v, _, s), DataType::Float64) => {
                Ok(Self::Float64(*v as f64 / 10f64.powi((*s).into())))
            }
            (Self::Decimal128(v, _, s), DataType::Float32) => {
                Ok(Self::Float32((*v as f64 / 10f64.powi((*s).into())) as f32))
            }
            (Self::Binary(bytes), DataType::Utf8) => std::str::from_utf8(bytes)
                .map(|s| Self::Utf8(s.to_owned()))
                .map_err(|_| IrError::type_mismatch("Binary value is not valid UTF-8")),
            (Self::Utf8(text), DataType::Binary) => Ok(Self::Binary(text.as_bytes().to_vec())),
            (_, DataType::Null) => Ok(Self::Null(DataType::Null)),
            (_, DataType::Utf8) => Ok(Self::Utf8(self.to_string())),
            (Self::Decimal128(v, _, s), dst) if dst.is_integer() => {
                Self::from_integer(crate::decimal::rescale(*v, *s, 0)?, dst)
            }
            (Self::Boolean(v), dst) if dst.is_integer() => Self::from_integer(i128::from(*v), dst),
            (Self::Float32(v), dst) if dst.is_integer() => cast_float_integer(f64::from(*v), dst),
            (Self::Float64(v), dst) if dst.is_integer() => cast_float_integer(*v, dst),
            (Self::Utf8(s), dst) if dst.is_integer() => parse_integer(s, "Utf8", dst),
            (v, dst) if dst.is_integer() && v.as_integer().is_some() => {
                Self::from_integer(v.as_integer().unwrap(), dst)
            }
            (v, DataType::Boolean) if v.as_integer().is_some() => {
                Ok(Self::Boolean(v.as_integer().unwrap() != 0))
            }
            (v, DataType::Float32) if v.as_integer().is_some() => {
                Ok(Self::Float32(v.as_integer().unwrap() as f32))
            }
            (v, DataType::Float64) if v.as_integer().is_some() => {
                Ok(Self::Float64(v.as_integer().unwrap() as f64))
            }
            (Self::Boolean(v), DataType::Float32) => Ok(Self::Float32(f32::from(u8::from(*v)))),
            (Self::Boolean(v), DataType::Float64) => Ok(Self::Float64(f64::from(u8::from(*v)))),
            (Self::Float32(v), DataType::Boolean) => {
                float_to_bool(f64::from(*v)).map(Self::Boolean)
            }
            (Self::Float64(v), DataType::Boolean) => float_to_bool(*v).map(Self::Boolean),
            (Self::Decimal128(v, ..), DataType::Boolean) => Ok(Self::Boolean(*v != 0)),
            (ScalarValue::Int32(v), DataType::Date32) => Ok(ScalarValue::Date32(*v)),
            (ScalarValue::Int64(v), DataType::Date32) => i32::try_from(*v)
                .map(ScalarValue::Date32)
                .map_err(|_| IrError::overflow("Integer exceeds Date32 range")),
            (ScalarValue::Int64(v), DataType::TimestampMicros) => {
                Ok(ScalarValue::TimestampMicros(*v))
            }
            (ScalarValue::Float32(v), DataType::Float64) => Ok(ScalarValue::Float64(f64::from(*v))),
            (ScalarValue::Float64(v), DataType::Float32) => Ok(ScalarValue::Float32(*v as f32)),
            (ScalarValue::Date32(v), DataType::Int32) => Ok(ScalarValue::Int32(*v)),
            (ScalarValue::Date32(v), DataType::Int64) => Ok(ScalarValue::Int64(i64::from(*v))),
            (ScalarValue::Date32(v), DataType::TimestampMicros) => {
                date_to_timestamp_micros(*v, "Date exceeds timestamp range")
            }
            (ScalarValue::TimestampMicros(v), DataType::Int64) => Ok(ScalarValue::Int64(*v)),
            (ScalarValue::TimestampMicros(v), DataType::Date32) => {
                timestamp_micros_to_date(*v, || format!("Timestamp {v} overflows Date32"))
            }
            (ScalarValue::Utf8(s), DataType::Boolean) => parse_bool_str(s, "Utf8"),
            (ScalarValue::Utf8(s), DataType::Float32) => {
                parse_float_str::<f32>(s, "Utf8", "Float32", ScalarValue::Float32)
            }
            (ScalarValue::Utf8(s), DataType::Float64) => {
                parse_float_str::<f64>(s, "Utf8", "Float64", ScalarValue::Float64)
            }
            (ScalarValue::Utf8(s), DataType::Date32) => parse_date32(s).map(ScalarValue::Date32),
            (ScalarValue::Utf8(s), DataType::TimestampMicros) => {
                parse_iso_timestamp_micros(s).map(ScalarValue::TimestampMicros)
            }
            (src, dst) => Err(IrError::type_mismatch(format!(
                "Unsupported cast from {:?} to {:?}",
                src.data_type(),
                dst
            ))),
        }
    }
}

impl PartialEq for ScalarValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Decimal128(a, _, s), Self::Decimal128(b, _, t)) => {
                crate::decimal::compare(*a, *s, *b, *t).is_eq()
            }
            (ScalarValue::Null(a), ScalarValue::Null(b)) => a == b,
            (ScalarValue::Boolean(a), ScalarValue::Boolean(b)) => a == b,
            (Self::Int8(a), Self::Int8(b)) => a == b,
            (Self::Int16(a), Self::Int16(b)) => a == b,
            (Self::UInt8(a), Self::UInt8(b)) => a == b,
            (Self::UInt16(a), Self::UInt16(b)) => a == b,
            (Self::UInt32(a), Self::UInt32(b)) => a == b,
            (Self::UInt64(a), Self::UInt64(b)) => a == b,
            (Self::Binary(a), Self::Binary(b)) => a == b,
            (ScalarValue::Int32(a), ScalarValue::Int32(b)) => a == b,
            (ScalarValue::Int64(a), ScalarValue::Int64(b)) => a == b,
            (ScalarValue::Float32(a), ScalarValue::Float32(b)) => {
                canonical_f32_bits(*a) == canonical_f32_bits(*b)
            }
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                canonical_f64_bits(*a) == canonical_f64_bits(*b)
            }
            (ScalarValue::Utf8(a), ScalarValue::Utf8(b)) => a == b,
            (ScalarValue::Date32(a), ScalarValue::Date32(b)) => a == b,
            (ScalarValue::TimestampMicros(a), ScalarValue::TimestampMicros(b)) => a == b,
            (ScalarValue::Variant(a), ScalarValue::Variant(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for ScalarValue {}

impl Hash for ScalarValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.discriminant().hash(state);
        match self {
            Self::Decimal128(v, _, s) => crate::decimal::normalize(*v, *s).hash(state),
            ScalarValue::Null(dt) => dt.hash(state),
            ScalarValue::Boolean(v) => v.hash(state),
            Self::Int8(v) => v.hash(state),
            Self::Int16(v) => v.hash(state),
            Self::UInt8(v) => v.hash(state),
            Self::UInt16(v) => v.hash(state),
            Self::UInt32(v) => v.hash(state),
            Self::UInt64(v) => v.hash(state),
            Self::Binary(v) => v.hash(state),
            ScalarValue::Int32(v) => v.hash(state),
            ScalarValue::Int64(v) => v.hash(state),
            ScalarValue::Float32(v) => canonical_f32_bits(*v).hash(state),
            ScalarValue::Float64(v) => canonical_f64_bits(*v).hash(state),
            ScalarValue::Utf8(v) => v.hash(state),
            ScalarValue::Date32(v) => v.hash(state),
            ScalarValue::TimestampMicros(v) => v.hash(state),
            ScalarValue::Variant(v) => v.hash(state),
        }
    }
}

impl PartialOrd for ScalarValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScalarValue {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Decimal128(a, _, s), Self::Decimal128(b, _, t)) => {
                crate::decimal::compare(*a, *s, *b, *t)
            }
            (ScalarValue::Null(a), ScalarValue::Null(b)) => a.cmp(b),
            (ScalarValue::Boolean(a), ScalarValue::Boolean(b)) => a.cmp(b),
            (Self::Int8(a), Self::Int8(b)) => a.cmp(b),
            (Self::Int16(a), Self::Int16(b)) => a.cmp(b),
            (Self::UInt8(a), Self::UInt8(b)) => a.cmp(b),
            (Self::UInt16(a), Self::UInt16(b)) => a.cmp(b),
            (Self::UInt32(a), Self::UInt32(b)) => a.cmp(b),
            (Self::UInt64(a), Self::UInt64(b)) => a.cmp(b),
            (Self::Binary(a), Self::Binary(b)) => a.cmp(b),
            (ScalarValue::Int32(a), ScalarValue::Int32(b)) => a.cmp(b),
            (ScalarValue::Int64(a), ScalarValue::Int64(b)) => a.cmp(b),
            (ScalarValue::Float32(a), ScalarValue::Float32(b)) => {
                OrderedF32(*a).cmp(&OrderedF32(*b))
            }
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                OrderedF64(*a).cmp(&OrderedF64(*b))
            }
            (ScalarValue::Utf8(a), ScalarValue::Utf8(b)) => a.cmp(b),
            (ScalarValue::Date32(a), ScalarValue::Date32(b)) => a.cmp(b),
            (ScalarValue::TimestampMicros(a), ScalarValue::TimestampMicros(b)) => a.cmp(b),
            (ScalarValue::Variant(a), ScalarValue::Variant(b)) => a.cmp(b),
            _ => self.discriminant().cmp(&other.discriminant()),
        }
    }
}

impl fmt::Display for ScalarValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Decimal128(v, _, s) => f.write_str(&crate::decimal::format(*v, *s)),
            ScalarValue::Boolean(v) => v.fmt(f),
            Self::Int8(v) => v.fmt(f),
            Self::Int16(v) => v.fmt(f),
            Self::UInt8(v) => v.fmt(f),
            Self::UInt16(v) => v.fmt(f),
            Self::UInt32(v) => v.fmt(f),
            Self::UInt64(v) => v.fmt(f),
            Self::Binary(bytes) => {
                f.write_str("\\x")?;
                for byte in bytes {
                    write!(f, "{byte:02x}")?;
                }
                Ok(())
            }
            ScalarValue::Int32(v) => v.fmt(f),
            ScalarValue::Int64(v) => v.fmt(f),
            ScalarValue::Float32(v) => v.fmt(f),
            ScalarValue::Float64(v) => v.fmt(f),
            ScalarValue::Utf8(v) => f.write_str(v),
            ScalarValue::Date32(days) => f.write_str(&format_date32(*days)),
            ScalarValue::TimestampMicros(us) => write_timestamp_micros(*us, f),
            ScalarValue::Variant(v) => v.fmt(f),
            ScalarValue::Null(_) => f.write_str("NULL"),
        }
    }
}

/// Parses SQL integer text: surrounding whitespace, an optional sign and ASCII digits.
///
/// Text of any other form is a type mismatch, even when its leading digits already exceed
/// `T`, and so is a minus sign for an unsigned `T`, including on zero. A well-formed number
/// outside `T` is an overflow.
pub fn parse_int_text<T: std::str::FromStr<Err = std::num::ParseIntError>>(
    text: &str,
    message: impl FnOnce() -> String,
) -> Result<T, IrError> {
    let trimmed = text.trim();
    let digits = trimmed.strip_prefix(['+', '-']).unwrap_or(trimmed);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(IrError::type_mismatch(message()));
    }
    match trimmed.parse() {
        Ok(value) => Ok(value),
        // Only an unsigned type rejects `-1`; its text has no minus sign at all.
        Err(_) if trimmed.starts_with('-') && "-1".parse::<T>().is_err() => {
            Err(IrError::type_mismatch(message()))
        }
        Err(_) => Err(IrError::overflow(message())),
    }
}

pub fn parse_cast_bool(s: &str, src_label: &str) -> Result<bool, IrError> {
    let value = s.trim();
    if ["true", "t", "1"]
        .iter()
        .any(|v| value.eq_ignore_ascii_case(v))
    {
        Ok(true)
    } else if ["false", "f", "0"]
        .iter()
        .any(|v| value.eq_ignore_ascii_case(v))
    {
        Ok(false)
    } else {
        Err(IrError::type_mismatch(format!(
            "Cannot cast {src_label} '{s}' to Boolean"
        )))
    }
}

fn parse_bool_str(s: &str, src_label: &str) -> Result<ScalarValue, IrError> {
    parse_cast_bool(s, src_label).map(ScalarValue::Boolean)
}

fn parse_int_str<T: std::str::FromStr<Err = std::num::ParseIntError>>(
    s: &str,
    src_label: &str,
    dst_label: &str,
    wrap: fn(T) -> ScalarValue,
) -> Result<ScalarValue, IrError> {
    parse_int_text(s, || {
        format!("Cannot cast {src_label} '{s}' to {dst_label}")
    })
    .map(wrap)
}

pub fn float_to_bool(value: f64) -> Result<bool, IrError> {
    if !value.is_finite() {
        return Err(IrError::overflow(format!(
            "Float {value} overflows Boolean"
        )));
    }
    Ok(value != 0.0)
}

/// Round a finite floating-point value to the nearest integer, with ties away from zero.
pub fn rounded_integer(value: f64, target: &DataType) -> Result<i128, IrError> {
    if !value.is_finite() {
        return Err(IrError::overflow(format!(
            "Float {value} overflows {target}"
        )));
    }
    // All SQL integer targets are at most 64 bits. Saturation to an i128 endpoint
    // still lies outside every target and is rejected by the checked narrowing.
    Ok(value.round() as i128)
}

fn cast_float_integer(value: f64, target: &DataType) -> Result<ScalarValue, IrError> {
    ScalarValue::from_integer(rounded_integer(value, target)?, target)
}

fn parse_integer(s: &str, src: &str, target: &DataType) -> Result<ScalarValue, IrError> {
    match target {
        DataType::Int32 => parse_int_str::<i32>(s, src, "Int32", ScalarValue::Int32),
        DataType::Int64 => parse_int_str::<i64>(s, src, "Int64", ScalarValue::Int64),
        DataType::Int8 => parse_int_str::<i8>(s, src, "Int8", ScalarValue::Int8),
        DataType::Int16 => parse_int_str::<i16>(s, src, "Int16", ScalarValue::Int16),
        DataType::UInt8 => parse_int_str::<u8>(s, src, "UInt8", ScalarValue::UInt8),
        DataType::UInt16 => parse_int_str::<u16>(s, src, "UInt16", ScalarValue::UInt16),
        DataType::UInt32 => parse_int_str::<u32>(s, src, "UInt32", ScalarValue::UInt32),
        DataType::UInt64 => parse_int_str::<u64>(s, src, "UInt64", ScalarValue::UInt64),
        _ => Err(IrError::type_mismatch(format!(
            "{target} is not an integer type"
        ))),
    }
}

/// Decodes an ASCII hex string without a prefix.
pub fn decode_hex(text: &str) -> Result<Vec<u8>, IrError> {
    let mut bytes = Vec::new();
    decode_hex_into(text, &mut bytes)?;
    Ok(bytes)
}

pub fn decode_hex_into(text: &str, bytes: &mut Vec<u8>) -> Result<(), IrError> {
    bytes.clear();
    let nibble = |byte| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    };
    if !text.len().is_multiple_of(2) {
        return Err(IrError::invalid_sql(
            "Hex requires an even number of digits",
        ));
    }
    bytes
        .try_reserve(text.len() / 2)
        .map_err(|_| IrError::overflow("Could not reserve hex result"))?;
    for pair in text.as_bytes().as_chunks::<2>().0 {
        let byte = nibble(pair[0])
            .zip(nibble(pair[1]))
            .map(|(hi, lo)| (hi << 4) | lo)
            .ok_or_else(|| IrError::invalid_sql("Invalid hex digit"))?;
        bytes.push(byte);
    }
    Ok(())
}

fn parse_float_str<T: std::str::FromStr>(
    s: &str,
    src_label: &str,
    dst_label: &str,
    wrap: fn(T) -> ScalarValue,
) -> Result<ScalarValue, IrError>
where
    T::Err: fmt::Display,
{
    s.trim().parse::<T>().map(wrap).map_err(|e| {
        IrError::type_mismatch(format!("Cannot cast {src_label} '{s}' to {dst_label}: {e}"))
    })
}

fn date_to_timestamp_micros(days: i32, overflow_msg: &str) -> Result<ScalarValue, IrError> {
    i64::from(days)
        .checked_mul(MICROS_PER_DAY_I64)
        .map(ScalarValue::TimestampMicros)
        .ok_or_else(|| IrError::overflow(overflow_msg))
}

fn timestamp_micros_to_date(
    us: i64,
    overflow_msg: impl FnOnce() -> String,
) -> Result<ScalarValue, IrError> {
    i32::try_from(us.div_euclid(MICROS_PER_DAY_I64))
        .map(ScalarValue::Date32)
        .map_err(|_| IrError::overflow(overflow_msg()))
}

/// Casts a [`crate::variant::VariantRef`] to a target Goose [`DataType`].
/// `JsonNull` maps to SQL `NULL` (`ScalarValue::Null(target.clone())`).
pub fn cast_variant_ref(
    value: crate::variant::VariantRef<'_>,
    target: &DataType,
) -> Result<ScalarValue, IrError> {
    use crate::variant::VariantRef;
    if let DataType::Decimal(precision, scale) = target {
        crate::decimal::decimal_type((*precision).into(), (*scale).into())?;
    }
    if matches!(value, VariantRef::JsonNull) {
        return Ok(ScalarValue::Null(target.clone()));
    }
    let mismatch = |other: &VariantRef<'_>, dst: &dyn fmt::Display| {
        IrError::type_mismatch(format!(
            "Cannot cast Variant {} to {dst}",
            other.type_name()
        ))
    };
    match target {
        DataType::Null => Ok(ScalarValue::Null(DataType::Null)),
        DataType::Variant => Ok(ScalarValue::Variant(value.to_owned())),
        DataType::Binary => match value {
            VariantRef::Binary(bytes) => Ok(ScalarValue::Binary(bytes.to_vec())),
            VariantRef::String(s) => Ok(ScalarValue::Binary(s.as_bytes().to_vec())),
            ref other => Err(mismatch(other, &"Binary")),
        },
        DataType::Int8
        | DataType::Int16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => {
            let integer = match value {
                VariantRef::Int(v) => i128::from(v),
                VariantRef::UInt(v) => i128::from(v),
                VariantRef::Boolean(v) => i128::from(v),
                VariantRef::Float(v) => return cast_float_integer(v, target),
                VariantRef::Decimal(v, s) => crate::decimal::rescale(v, s, 0)?,
                VariantRef::String(s) => return parse_integer(s, "Variant string", target),
                ref other => return Err(mismatch(other, target)),
            };
            ScalarValue::from_integer(integer, target)
        }
        DataType::Utf8 => Ok(match value.to_display_string() {
            Some(s) => ScalarValue::Utf8(s),
            None => ScalarValue::Null(DataType::Utf8),
        }),
        DataType::Boolean => match value {
            VariantRef::Boolean(b) => Ok(ScalarValue::Boolean(b)),
            VariantRef::Int(i) => Ok(ScalarValue::Boolean(i != 0)),
            VariantRef::UInt(u) => Ok(ScalarValue::Boolean(u != 0)),
            VariantRef::Float(f) if f.is_finite() => Ok(ScalarValue::Boolean(f != 0.0)),
            VariantRef::String(s) => parse_bool_str(s, "Variant string"),
            ref other => Err(mismatch(other, &"Boolean")),
        },
        DataType::Int32 => match value {
            VariantRef::Int(i) => i32::try_from(i)
                .map(ScalarValue::Int32)
                .map_err(|_| IrError::overflow(format!("Variant int {i} overflows Int32"))),
            VariantRef::UInt(u) => i32::try_from(u)
                .map(ScalarValue::Int32)
                .map_err(|_| IrError::overflow(format!("Variant uint {u} overflows Int32"))),
            VariantRef::Float(f) => cast_float_integer(f, target),
            VariantRef::Decimal(d, s) => crate::decimal::rescale(d, s, 0)?
                .try_into()
                .map(ScalarValue::Int32)
                .map_err(|_| IrError::overflow("Variant decimal overflows Int32")),
            VariantRef::Boolean(b) => Ok(ScalarValue::Int32(i32::from(b))),
            VariantRef::Date32(d) => Ok(ScalarValue::Int32(d)),
            VariantRef::String(s) => {
                parse_int_str::<i32>(s, "Variant string", "Int32", ScalarValue::Int32)
            }
            ref other => Err(mismatch(other, &"Int32")),
        },
        DataType::Int64 => match value {
            VariantRef::Int(i) => Ok(ScalarValue::Int64(i)),
            VariantRef::UInt(u) => i64::try_from(u)
                .map(ScalarValue::Int64)
                .map_err(|_| IrError::overflow(format!("Variant uint {u} overflows Int64"))),
            VariantRef::Float(f) => cast_float_integer(f, target),
            VariantRef::Decimal(d, s) => crate::decimal::rescale(d, s, 0)?
                .try_into()
                .map(ScalarValue::Int64)
                .map_err(|_| IrError::overflow("Variant decimal overflows Int64")),
            VariantRef::Boolean(b) => Ok(ScalarValue::Int64(i64::from(b))),
            VariantRef::Date32(d) => Ok(ScalarValue::Int64(i64::from(d))),
            VariantRef::TimestampMicros(us) => Ok(ScalarValue::Int64(us)),
            VariantRef::String(s) => {
                parse_int_str::<i64>(s, "Variant string", "Int64", ScalarValue::Int64)
            }
            ref other => Err(mismatch(other, &"Int64")),
        },
        DataType::Float32 => match value {
            VariantRef::Int(i) => Ok(ScalarValue::Float32(i as f32)),
            VariantRef::UInt(u) => Ok(ScalarValue::Float32(u as f32)),
            VariantRef::Float(f) => Ok(ScalarValue::Float32(f as f32)),
            VariantRef::Decimal(d, s) => Ok(ScalarValue::Float32(
                (d as f64 / 10f64.powi(i32::from(s))) as f32,
            )),
            VariantRef::String(s) => {
                parse_float_str::<f32>(s, "Variant string", "Float32", ScalarValue::Float32)
            }
            ref other => Err(mismatch(other, &"Float32")),
        },
        DataType::Float64 => match value {
            VariantRef::Int(i) => Ok(ScalarValue::Float64(i as f64)),
            VariantRef::UInt(u) => Ok(ScalarValue::Float64(u as f64)),
            VariantRef::Float(f) => Ok(ScalarValue::Float64(f)),
            VariantRef::Decimal(d, s) => {
                Ok(ScalarValue::Float64(d as f64 / 10f64.powi(i32::from(s))))
            }
            VariantRef::String(s) => {
                parse_float_str::<f64>(s, "Variant string", "Float64", ScalarValue::Float64)
            }
            ref other => Err(mismatch(other, &"Float64")),
        },
        DataType::Decimal(p, s) => match value {
            VariantRef::Int(i) => {
                crate::decimal::checked(crate::decimal::rescale(i128::from(i), 0, *s)?, *p, *s)
            }
            VariantRef::UInt(u) => {
                crate::decimal::checked(crate::decimal::rescale(i128::from(u), 0, *s)?, *p, *s)
            }
            VariantRef::Decimal(d, ds) => {
                crate::decimal::checked(crate::decimal::rescale(d, ds, *s)?, *p, *s)
            }
            VariantRef::Float(f) if f.is_finite() => crate::decimal::parse(&f.to_string(), *p, *s),
            VariantRef::String(st) => crate::decimal::parse(st.trim(), *p, *s),
            ref other => Err(mismatch(other, &format_args!("Decimal({p},{s})"))),
        },
        DataType::Date32 => match value {
            VariantRef::Date32(d) => Ok(ScalarValue::Date32(d)),
            VariantRef::TimestampMicros(us) => {
                timestamp_micros_to_date(us, || format!("Variant timestamp {us} overflows Date32"))
            }
            VariantRef::String(s) => parse_date32(s).map(ScalarValue::Date32),
            ref other => Err(mismatch(other, &"Date32")),
        },
        DataType::TimestampMicros => match value {
            VariantRef::TimestampMicros(us) => Ok(ScalarValue::TimestampMicros(us)),
            VariantRef::Date32(d) => {
                date_to_timestamp_micros(d, "Variant date overflows TimestampMicros")
            }
            VariantRef::Int(i) => Ok(ScalarValue::TimestampMicros(i)),
            VariantRef::String(s) => {
                if let Ok(us) = s.trim().parse::<i64>() {
                    Ok(ScalarValue::TimestampMicros(us))
                } else {
                    parse_iso_timestamp_micros(s).map(ScalarValue::TimestampMicros)
                }
            }
            ref other => Err(mismatch(other, &"TimestampMicros")),
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemporalUnit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl TemporalUnit {
    pub fn parse(unit: &str) -> Option<Self> {
        const UNITS: [(&str, TemporalUnit); 10] = [
            ("microsecond", TemporalUnit::Microsecond),
            ("millisecond", TemporalUnit::Millisecond),
            ("second", TemporalUnit::Second),
            ("minute", TemporalUnit::Minute),
            ("hour", TemporalUnit::Hour),
            ("day", TemporalUnit::Day),
            ("week", TemporalUnit::Week),
            ("month", TemporalUnit::Month),
            ("quarter", TemporalUnit::Quarter),
            ("year", TemporalUnit::Year),
        ];
        let unit = unit.trim();
        let unit = unit.strip_suffix(['s', 'S']).unwrap_or(unit);
        UNITS
            .iter()
            .find(|(name, _)| unit.eq_ignore_ascii_case(name))
            .map(|(_, value)| *value)
    }

    pub fn is_calendar(self) -> bool {
        matches!(
            self,
            Self::Day | Self::Week | Self::Month | Self::Quarter | Self::Year
        )
    }
}

/// Convert days since 1970-01-01 to `(year, month, day)` using Howard Hinnant's civil calendar
/// algorithm.
pub fn civil_from_days(days: i32) -> (i32, u32, u32) {
    let z = (days as i64) + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    (year as i32, m as u32, d as u32)
}

/// Convert `(year, month, day)` to days since 1970-01-01 using Howard Hinnant's civil calendar
/// algorithm.
pub fn days_from_civil(year: i32, month: u32, day: u32) -> i32 {
    days_from_civil_wide(year, month, day) as i32
}

/// Convert a valid civil date to days since the epoch without narrowing to Date32.
pub fn days_from_civil_wide(year: i32, month: u32, day: u32) -> i64 {
    let y = (year as i64) - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m = month as u64;
    let d = day as u64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + (doe as i64) - 719_468
}

pub fn write_date32(days: i32, out: &mut (impl fmt::Write + ?Sized)) -> fmt::Result {
    let (y, m, d) = civil_from_days(days);
    write!(out, "{y:04}-{m:02}-{d:02}")
}

pub fn format_date32(days: i32) -> String {
    let mut out = String::with_capacity(10);
    write_date32(days, &mut out).expect("write to String");
    out
}

/// Writes a timestamp without a time zone, retaining up to six fractional digits.
pub fn write_timestamp_micros(us: i64, out: &mut (impl fmt::Write + ?Sized)) -> fmt::Result {
    // The full i64 microsecond range is within 107 million days of the epoch.
    let days = us.div_euclid(MICROS_PER_DAY_I64) as i32;
    let (year, month, day) = civil_from_days(days);
    if year < 0 {
        write!(out, "-{:04}", year.unsigned_abs())?;
    } else if year > 9999 {
        write!(out, "+{year}")?;
    } else {
        write!(out, "{year:04}")?;
    }
    let day_us = us.rem_euclid(MICROS_PER_DAY_I64);
    let seconds = day_us / 1_000_000;
    let (hour, minute, second) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    write!(
        out,
        "-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
    )?;
    let mut fraction = (day_us % 1_000_000) as u32;
    if fraction != 0 {
        let mut digits = 6;
        while fraction.is_multiple_of(10) {
            fraction /= 10;
            digits -= 1;
        }
        write!(out, ".{fraction:0digits$}")?;
    }
    Ok(())
}

pub fn format_timestamp_micros(us: i64) -> String {
    let mut out = String::with_capacity(30);
    write_timestamp_micros(us, &mut out).expect("write to String");
    out
}

pub fn parse_date32(s: &str) -> Result<i32, IrError> {
    let invalid = || IrError::invalid_sql(format!("Invalid calendar date '{s}'"));
    let mut fields = s.trim().rsplitn(3, '-');
    let day: u32 = fields
        .next()
        .and_then(|f| f.parse().ok())
        .ok_or_else(invalid)?;
    let month: u32 = fields
        .next()
        .and_then(|f| f.parse().ok())
        .ok_or_else(invalid)?;
    let year: i32 = fields
        .next()
        .and_then(|f| f.parse().ok())
        .ok_or_else(invalid)?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return Err(invalid());
    }
    let days = i32::try_from(days_from_civil_wide(year, month, day)).map_err(|_| invalid())?;
    if civil_from_days(days) != (year, month, day) {
        return Err(invalid());
    }
    Ok(days)
}

/// Parses an ISO date or a timestamp with an optional UTC offset.
pub fn parse_iso_timestamp_micros(raw: &str) -> Result<i64, IrError> {
    let s = raw.trim();
    let invalid = || IrError::invalid_sql(format!("Invalid timestamp '{raw}'"));
    let Some((date, time)) = s.split_once([' ', 'T']) else {
        return i64::from(parse_date32(s)?)
            .checked_mul(MICROS_PER_DAY_I64)
            .ok_or_else(|| IrError::overflow("Date exceeds timestamp range"));
    };
    let mut offset = 0;
    let time = if let Some(time) = time.strip_suffix('Z') {
        time
    } else if let Some(index) = time.find(['+', '-']) {
        let (time, zone) = time.split_at(index);
        let zone_hours = &zone[1..];
        let (hours, minutes) = match zone_hours.split_once(':') {
            Some(parts) => parts,
            None if zone_hours.len() == 2 && zone_hours.bytes().all(|b| b.is_ascii_digit()) => {
                (zone_hours, "00")
            }
            None => return Err(invalid()),
        };
        let hours: i64 = hours
            .parse()
            .ok()
            .filter(|n| (0..24).contains(n))
            .ok_or_else(invalid)?;
        let minutes: i64 = minutes
            .parse()
            .ok()
            .filter(|n| (0..60).contains(n))
            .ok_or_else(invalid)?;
        offset = (hours * 60 + minutes) * 60 * if zone.starts_with('-') { -1 } else { 1 };
        time
    } else {
        time
    };
    let (clock, fraction) = time.split_once('.').unwrap_or((time, ""));
    let mut parts = clock.split(':');
    let hours: i64 = parts
        .next()
        .and_then(|n| n.parse().ok())
        .filter(|n| (0..24).contains(n))
        .ok_or_else(invalid)?;
    let minutes: i64 = parts
        .next()
        .and_then(|n| n.parse().ok())
        .filter(|n| (0..60).contains(n))
        .ok_or_else(invalid)?;
    let seconds: i64 = parts
        .next()
        .and_then(|n| n.parse().ok())
        .filter(|n| (0..60).contains(n))
        .ok_or_else(invalid)?;
    if parts.next().is_some()
        || fraction.len() > 6
        || (time.contains('.') && fraction.is_empty())
        || !fraction.bytes().all(|c| c.is_ascii_digit())
    {
        return Err(invalid());
    }
    let micros = fraction
        .bytes()
        .chain(std::iter::repeat(b'0'))
        .take(6)
        .fold(0i128, |n, c| n * 10 + i128::from(c - b'0'));
    let timestamp = i128::from(parse_date32(date)?) * MICROS_PER_DAY_I128
        + i128::from(hours * 3600 + minutes * 60 + seconds - offset) * 1_000_000
        + micros;
    i64::try_from(timestamp)
        .map_err(|_| IrError::overflow("Timestamp exceeds i64 microsecond range"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_text_casts_separate_malformed_input_from_out_of_range_numbers() {
        use crate::ErrorCode;
        let cast = |text: &str, target: DataType| {
            ScalarValue::Utf8(text.to_owned())
                .cast_to(&target)
                .map_err(|error| error.code())
        };
        for (text, target, expected) in [
            (" -0 ", DataType::UInt8, Err(ErrorCode::TypeMismatch)),
            ("-000", DataType::UInt64, Err(ErrorCode::TypeMismatch)),
            ("+7", DataType::UInt16, Ok(ScalarValue::UInt16(7))),
            ("-128", DataType::Int8, Ok(ScalarValue::Int8(-128))),
            ("-1", DataType::UInt32, Err(ErrorCode::TypeMismatch)),
            ("128", DataType::Int8, Err(ErrorCode::Overflow)),
            ("300x", DataType::Int8, Err(ErrorCode::TypeMismatch)),
            (
                "99999999999999999999z",
                DataType::Int64,
                Err(ErrorCode::TypeMismatch),
            ),
            ("1_000", DataType::Int32, Err(ErrorCode::TypeMismatch)),
            ("-", DataType::Int32, Err(ErrorCode::TypeMismatch)),
            ("+-1", DataType::Int32, Err(ErrorCode::TypeMismatch)),
            ("", DataType::UInt8, Err(ErrorCode::TypeMismatch)),
        ] {
            assert_eq!(cast(text, target.clone()), expected, "{text:?} AS {target}");
        }
    }

    #[test]
    fn timestamp_text_keeps_negative_and_fractional_microseconds_exact() {
        for (micros, expected) in [
            (0, "1970-01-01 00:00:00"),
            (100_020, "1970-01-01 00:00:00.10002"),
            (-1, "1969-12-31 23:59:59.999999"),
            (-1_500_000, "1969-12-31 23:59:58.5"),
            (i64::MIN, "-290308-12-21 19:59:05.224192"),
            (i64::MAX, "+294247-01-10 04:00:54.775807"),
        ] {
            assert_eq!(format_timestamp_micros(micros), expected);
            assert_eq!(ScalarValue::TimestampMicros(micros).to_string(), expected);
            let mut builder = crate::variant::VariantBuilder::with_capacity(16);
            builder.add_timestamp_micros(micros);
            let variant = builder.finish().unwrap();
            assert_eq!(variant.to_json_string(), format!("\"{expected}\""));
            assert_eq!(
                variant.as_ref().to_display_string().as_deref(),
                Some(expected)
            );
        }
    }

    #[test]
    fn scalar_float_eq_ord_and_exact_i64_f64_comparison() {
        let neg_nan = ScalarValue::Float64(f64::from_bits(0xfff8_0000_0000_0001));
        let pos_nan = ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_0002));
        let inf = ScalarValue::Float64(f64::INFINITY);
        let neg_inf = ScalarValue::Float64(f64::NEG_INFINITY);
        assert_eq!(neg_nan, pos_nan);
        assert_eq!(neg_nan.cmp(&pos_nan), Ordering::Equal);
        assert_eq!(neg_nan.cmp(&inf), Ordering::Greater);
        assert_eq!(neg_nan.cmp(&neg_inf), Ordering::Greater);
        assert_eq!(
            ScalarValue::Float32(-f32::NAN).cmp(&ScalarValue::Float32(f32::NAN)),
            Ordering::Equal
        );
        assert_eq!(
            ScalarValue::Float64(-0.0).cmp(&ScalarValue::Float64(0.0)),
            Ordering::Equal
        );

        let exact_p1 = ScalarValue::Int64((1i64 << 53) + 1);
        let f = ScalarValue::Float64((1i64 << 53) as f64);
        assert_eq!(exact_p1.sql_partial_cmp(&f), Some(Ordering::Greater));
        assert_eq!(f.sql_partial_cmp(&exact_p1), Some(Ordering::Less));
    }

    #[test]
    fn qualified_column_lookup_never_binds_to_unrelated_table() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false).with_qualifier("a"),
            Field::new("x", DataType::Int64, false).with_qualifier("a"),
            Field::new("y", DataType::Int64, false).with_qualifier("b"),
        ]);
        assert_eq!(schema.index_of_column(Some("a"), "id"), Some(0));
        assert_eq!(schema.index_of_column(Some("b"), "id"), None);
        assert_eq!(schema.index_of_column(None, "id"), Some(0));

        let bare = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        assert_eq!(bare.index_of_column(Some("b"), "id"), None);
        assert_eq!(bare.index_of_column(None, "id"), Some(0));
    }
}
