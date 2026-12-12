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
use std::collections::HashSet;
use std::sync::Arc;

use crate::ColumnKey;
use crate::error::IrError;
use crate::expr::Expr;
use crate::types::DataType;
use crate::types::Field;
use crate::types::ScalarValue;
use crate::types::Schema;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub enum SinkFormat {
    #[default]
    Parquet,
    Iceberg,
    Jsonl,
    Csv,
    Goose,
    Memory,
    Custom(Arc<str>),
}

impl SinkFormat {
    pub fn as_str(&self) -> &str {
        match self {
            SinkFormat::Parquet => "parquet",
            SinkFormat::Iceberg => "iceberg",
            SinkFormat::Jsonl => "jsonl",
            SinkFormat::Csv => "csv",
            SinkFormat::Goose => "goose",
            SinkFormat::Memory => "memory",
            SinkFormat::Custom(driver) => driver,
        }
    }

    pub fn custom_driver(&self) -> Option<&str> {
        match self {
            Self::Custom(driver) => Some(driver),
            _ => None,
        }
    }

    pub fn from_str_name(s: &str) -> Result<Self, IrError> {
        let name = s.trim().to_ascii_lowercase();
        Self::builtin_name(&name).ok_or_else(|| IrError::invalid_sql(format!(
            "Unsupported sink format '{name}'; expected 'parquet', 'iceberg', 'jsonl', 'csv', or 'goose'"
        )))
    }

    pub fn from_str_or_custom(s: &str) -> Result<Self, IrError> {
        let name = s.trim().to_ascii_lowercase();
        if let Some(format) = Self::builtin_name(&name) {
            return Ok(format);
        }
        if name.is_empty()
            || name.len() > 64
            || matches!(name.as_str(), "tsv" | "range" | "generate_series")
            || !name.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
            })
        {
            return Err(IrError::invalid_sql(
                "Invalid or reserved sink format driver name",
            ));
        }
        Ok(Self::Custom(Arc::from(name)))
    }

    fn builtin_name(name: &str) -> Option<Self> {
        Some(match name {
            "parquet" => Self::Parquet,
            "iceberg" => Self::Iceberg,
            "jsonl" | "ndjson" | "json" => Self::Jsonl,
            "csv" => Self::Csv,
            "goose" => Self::Goose,
            "memory" => Self::Memory,
            _ => return None,
        })
    }
}

#[cfg(test)]
mod sink_format_tests {
    use super::*;

    #[test]
    fn sink_format_parses_builtins_and_canonical_custom_names() {
        for (input, builtin) in [
            (" Parquet ", SinkFormat::Parquet),
            ("ICEBERG", SinkFormat::Iceberg),
            ("CSV", SinkFormat::Csv),
            ("jsonl", SinkFormat::Jsonl),
            ("ndjson", SinkFormat::Jsonl),
            ("JSON", SinkFormat::Jsonl),
            ("goose", SinkFormat::Goose),
            ("memory", SinkFormat::Memory),
        ] {
            assert_eq!(SinkFormat::from_str_or_custom(input).unwrap(), builtin);
            assert_eq!(builtin.custom_driver(), None);
        }
        for (input, canonical) in [(" Ab_1-c ", "ab_1-c"), ("7", "7")] {
            let custom = SinkFormat::from_str_or_custom(input).unwrap();
            assert_eq!(custom.custom_driver(), Some(canonical));
            assert_eq!(custom.as_str(), canonical);
            assert!(SinkFormat::from_str_name(input).is_err());
        }
        let boundary = "x".repeat(64);
        assert_eq!(
            SinkFormat::from_str_or_custom(&boundary).unwrap().as_str(),
            boundary
        );
        for invalid in [
            "",
            "a b",
            "a/b",
            "a.b",
            "á",
            "tsv",
            "RANGE",
            "generate_series",
            &"x".repeat(65),
        ] {
            assert!(
                SinkFormat::from_str_or_custom(invalid).is_err(),
                "{invalid:?}"
            );
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum SinkWriteMode {
    #[default]
    Overwrite,
    Append,
    ErrorIfExists,
}

impl SinkWriteMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            SinkWriteMode::Overwrite => "overwrite",
            SinkWriteMode::Append => "append",
            SinkWriteMode::ErrorIfExists => "error_if_exists",
        }
    }

    pub fn from_str_name(s: &str) -> Result<Self, IrError> {
        match s.trim().to_ascii_lowercase().as_str() {
            "overwrite" | "replace" => Ok(SinkWriteMode::Overwrite),
            "append" => Ok(SinkWriteMode::Append),
            "error_if_exists" | "errorifexists" | "error" => Ok(SinkWriteMode::ErrorIfExists),
            other => Err(IrError::invalid_sql(format!(
                "Unsupported sink write mode '{other}'; expected 'overwrite', 'append', or 'error_if_exists'"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ParquetEncoderProfile {
    FastQuery,
    #[default]
    Balanced,
    CompactArchive,
}

impl ParquetEncoderProfile {
    pub fn as_str(&self) -> &'static str {
        match self {
            ParquetEncoderProfile::FastQuery => "fast_query",
            ParquetEncoderProfile::Balanced => "balanced",
            ParquetEncoderProfile::CompactArchive => "compact_archive",
        }
    }

    pub fn from_str_name(s: &str) -> Result<Self, IrError> {
        match s.trim().to_ascii_lowercase().as_str() {
            "fast_query" | "fastquery" | "fast" => Ok(ParquetEncoderProfile::FastQuery),
            "balanced" | "default" => Ok(ParquetEncoderProfile::Balanced),
            "compact" | "compact_archive" | "compactarchive" | "archive" => {
                Ok(ParquetEncoderProfile::CompactArchive)
            }
            other => Err(IrError::invalid_sql(format!(
                "Unsupported encoder profile '{other}'; expected 'fast_query', 'balanced', or 'compact'"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct ColumnWriteOptions {
    pub encoding: Option<String>,
    pub compression: Option<String>,
}

/// Publication authority and immutable base selected by the SQL catalog at bind time.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IcebergCatalogWrite {
    pub warehouse: String,
    pub namespace: Vec<String>,
    pub name: String,
    /// Current commit ID and metadata file. An absent base creates a new table.
    pub base: Option<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub struct SinkOptions {
    pub iceberg_catalog: Option<IcebergCatalogWrite>,
    pub profile: ParquetEncoderProfile,
    pub target_row_group_bytes: Option<u64>,
    pub target_column_chunk_bytes: Option<u64>,
    pub max_file_size_bytes: Option<u64>,
    pub row_group_rows: Option<usize>,
    pub compression: Option<String>,
    pub column_options: BTreeMap<String, ColumnWriteOptions>,
    /// Table selected inside a Goose container by COPY. Catalog writes use SinkSpec::table_name.
    pub goose_table: Option<String>,
    /// Iceberg format version when `SinkFormat::Iceberg` (None defaults to v3; supports 2 or 3).
    pub format_version: Option<u8>,
    /// Driver-specific options for a registered custom format.
    pub format_options: BTreeMap<String, String>,
}

impl SinkOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_profile(mut self, profile: ParquetEncoderProfile) -> Self {
        self.profile = profile;
        self
    }

    pub fn with_target_row_group_bytes(mut self, bytes: u64) -> Self {
        self.target_row_group_bytes = Some(bytes);
        self
    }

    pub fn with_target_column_chunk_bytes(mut self, bytes: u64) -> Self {
        self.target_column_chunk_bytes = Some(bytes);
        self
    }

    pub fn with_max_file_size_bytes(mut self, bytes: u64) -> Self {
        self.max_file_size_bytes = Some(bytes);
        self
    }

    pub fn with_row_group_rows(mut self, rows: usize) -> Self {
        self.row_group_rows = Some(rows);
        self
    }

    pub fn with_column_encoding(
        mut self,
        column: impl Into<String>,
        encoding: impl Into<String>,
    ) -> Self {
        self.column_options
            .entry(column.into())
            .or_default()
            .encoding = Some(encoding.into());
        self
    }

    pub fn with_column_compression(
        mut self,
        column: impl Into<String>,
        compression: impl Into<String>,
    ) -> Self {
        self.column_options
            .entry(column.into())
            .or_default()
            .compression = Some(compression.into());
        self
    }

    pub fn with_compression(mut self, codec: impl Into<String>) -> Self {
        self.compression = Some(codec.into());
        self
    }

    pub fn with_format_version(mut self, version: u8) -> Self {
        self.format_version = Some(version);
        self
    }

    /// Effective Iceberg format version (defaults to 3 per Iceberg v3 priority).
    pub fn effective_iceberg_format_version(&self) -> u8 {
        self.format_version.unwrap_or(3)
    }

    pub const MAX_FORMAT_OPTIONS: usize = 128;
    pub const MAX_FORMAT_OPTION_KEY_BYTES: usize = 1024;
    pub const MAX_FORMAT_OPTION_VALUE_BYTES: usize = 64 * 1024;
    pub const MAX_FORMAT_OPTION_TOTAL_BYTES: usize = 1024 * 1024;

    pub fn validate_format_options(&self, format: &SinkFormat) -> Result<(), IrError> {
        if self.format_options.is_empty() {
            return Ok(());
        }
        if *format == SinkFormat::Iceberg {
            for (key, value) in &self.format_options {
                if key != "write.format.default" {
                    return Err(IrError::invalid_sql(format!(
                        "Unsupported Iceberg format option '{key}'"
                    )));
                }
                if !value.trim().eq_ignore_ascii_case("parquet")
                    && !value.trim().eq_ignore_ascii_case("goose")
                {
                    return Err(IrError::invalid_sql(format!(
                        "Unsupported Iceberg write.format.default '{}'; expected 'parquet' or 'goose'",
                        value.trim()
                    )));
                }
            }
            return Ok(());
        }
        if format.custom_driver().is_none() {
            if self.format_options.contains_key("write.format.default") {
                return Err(IrError::invalid_sql(
                    "Option 'write.format.default' requires FORMAT ICEBERG",
                ));
            }
            return Err(IrError::invalid_sql(
                "Format options require a custom sink format",
            ));
        }
        if self.format_options.len() > Self::MAX_FORMAT_OPTIONS {
            return Err(IrError::invalid_sql(format!(
                "Custom sink supports at most {} format options",
                Self::MAX_FORMAT_OPTIONS
            )));
        }
        let mut total_bytes = 0usize;
        for (key, value) in &self.format_options {
            if key.is_empty() || key.len() > Self::MAX_FORMAT_OPTION_KEY_BYTES {
                return Err(IrError::invalid_sql(
                    "Invalid custom sink format option key length",
                ));
            }
            if value.len() > Self::MAX_FORMAT_OPTION_VALUE_BYTES {
                return Err(IrError::invalid_sql(
                    "Custom sink format option value exceeds size limit",
                ));
            }
            total_bytes = total_bytes.saturating_add(key.len() + value.len());
            if total_bytes > Self::MAX_FORMAT_OPTION_TOTAL_BYTES {
                return Err(IrError::invalid_sql(
                    "Custom sink format options exceed total byte limit",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SinkSpec {
    pub target_path: String,
    pub table_name: Option<String>,
    pub format: SinkFormat,
    pub write_mode: SinkWriteMode,
    pub partition_by: Vec<String>,
    pub options: SinkOptions,
}

impl SinkSpec {
    pub fn new(
        target_path: impl Into<String>,
        format: SinkFormat,
        write_mode: SinkWriteMode,
    ) -> Self {
        Self {
            target_path: target_path.into(),
            table_name: None,
            format,
            write_mode,
            partition_by: Vec::new(),
            options: SinkOptions::default(),
        }
    }

    pub fn is_single_parquet_file(&self) -> bool {
        self.format == SinkFormat::Parquet
            && self
                .target_path
                .trim_end_matches('/')
                .rsplit('.')
                .next()
                .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
    }

    /// Returns `true` for a built-in sink that needs one writer for its output file.
    /// The sink runtime resolves this property for registered custom formats.
    pub fn is_single_file_target(&self) -> bool {
        let ext = self
            .target_path
            .trim_end_matches('/')
            .rsplit('.')
            .next()
            .unwrap_or("");
        match self.format {
            SinkFormat::Parquet => ext.eq_ignore_ascii_case("parquet"),
            SinkFormat::Jsonl => {
                ext.eq_ignore_ascii_case("jsonl") || ext.eq_ignore_ascii_case("ndjson")
            }
            SinkFormat::Csv => ext.eq_ignore_ascii_case("csv"),
            // Goose publishes one file by merging independently encoded worker fragments.
            SinkFormat::Goose
            | SinkFormat::Iceberg
            | SinkFormat::Memory
            | SinkFormat::Custom(_) => false,
        }
    }

    /// Standard 1-row summary schema emitted by `LogicalPlan::Sink`.
    pub fn output_schema() -> Schema {
        Schema::new(vec![
            Field::new("rows_written", DataType::Int64, false),
            Field::new("files_written", DataType::Int64, false),
            Field::new("bytes_written", DataType::Int64, false),
            Field::new("target", DataType::Utf8, false),
        ])
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum JoinType {
    /// Append an EXISTS result to each probe row.
    LeftMark,
    /// Last key pair is the membership comparison. Other keys restrict the correlated domain.
    LeftMarkIn,
    /// Append the first build column, requiring at most one qualifying build row per probe.
    Single,
    Full,
    Inner,
    Left,
    Right,
    Cross,
    LeftSemi,
    LeftAnti,
    /// Emit each right row that has at least one matching left row, once.
    /// The physical planner chooses it so a small preserved side is the hash build.
    RightSemi,
}

impl JoinType {
    /// Form the input-derived part of a join's output, preserving left-to-right
    /// order and applying null extension. Mark and scalar joins append their
    /// computed result to these columns separately.
    pub fn output_columns<T>(
        self,
        mut left: Vec<T>,
        right: impl IntoIterator<Item = T>,
        make_nullable: impl Fn(&mut T),
    ) -> Vec<T> {
        match self {
            Self::LeftSemi | Self::LeftAnti | Self::LeftMark | Self::LeftMarkIn | Self::Single => {
                return left;
            }
            Self::RightSemi => return right.into_iter().collect(),
            Self::Right | Self::Full => left.iter_mut().for_each(&make_nullable),
            Self::Left | Self::Inner | Self::Cross => {}
        }
        let start = left.len();
        left.extend(right);
        if matches!(self, Self::Left | Self::Full) {
            left[start..].iter_mut().for_each(make_nullable);
        }
        left
    }

    /// Columns consumed from each input, including join predicates and scalar subquery payloads.
    pub fn input_columns(
        self,
        (ls, rs): (&Schema, &Schema),
        on: &[(Expr, Expr)],
        filter: Option<&Expr>,
        times: Option<(&Expr, &Expr)>,
        required: &HashSet<ColumnKey>,
    ) -> (HashSet<ColumnKey>, HashSet<ColumnKey>) {
        let mut join_req = required.clone();
        if self == JoinType::Single {
            join_req.insert(rs.field(0).key());
        }
        for (l, r) in on.iter().map(|(l, r)| (l, r)).chain(times) {
            l.referenced_keys_in(ls, &mut join_req);
            r.referenced_keys_in(rs, &mut join_req);
        }
        if let Some(f) = filter {
            f.referenced_keys_in(&ls.merge(rs), &mut join_req);
        }
        let available = |schema: &Schema| {
            schema
                .fields
                .iter()
                .map(|f| f.key())
                .filter(|key| join_req.contains(key))
                .collect()
        };
        (available(ls), available(rs))
    }

    pub fn appends_subquery_value(self) -> bool {
        matches!(self, Self::LeftMark | Self::LeftMarkIn | Self::Single)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SortExpr {
    pub expr: Expr,
    pub asc: bool,
    pub nulls_first: bool,
}

impl SortExpr {
    pub fn new(expr: Expr, asc: bool, nulls_first: bool) -> Self {
        Self {
            expr,
            asc,
            nulls_first,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Partitioning {
    Single,
    RoundRobin(usize),
    Hash(Vec<Expr>, usize),
    Broadcast,
}

/// Whether an as-of join retains rows with no qualifying match.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AsofJoinType {
    Inner,
    Left,
}

impl From<AsofJoinType> for JoinType {
    fn from(kind: AsofJoinType) -> Self {
        match kind {
            AsofJoinType::Inner => Self::Inner,
            AsofJoinType::Left => Self::Left,
        }
    }
}

/// The comparison between left and right times in an as-of join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AsofMatchOp {
    GtEq,
    Gt,
    LtEq,
    Lt,
}

impl AsofMatchOp {
    /// Backward joins match the greatest qualifying right time.
    pub fn is_backward(self) -> bool {
        matches!(self, Self::Gt | Self::GtEq)
    }

    pub fn matches(self, ordering: std::cmp::Ordering) -> bool {
        match self {
            Self::GtEq => ordering.is_ge(),
            Self::Gt => ordering.is_gt(),
            Self::LtEq => ordering.is_le(),
            Self::Lt => ordering.is_lt(),
        }
    }

    pub fn reverse(self) -> Self {
        match self {
            Self::GtEq => Self::LtEq,
            Self::Gt => Self::Lt,
            Self::LtEq => Self::GtEq,
            Self::Lt => Self::Gt,
        }
    }
}

/// Advisory membership from a completed exchange. An exact set is indexed from a
/// word-aligned signed base; a Bloom set hashes every key into a power-of-two ring.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ScanKeySet {
    pub slot: usize,
    pub base: i64,
    pub max: i64,
    pub is_bloom: bool,
    pub words: Arc<Vec<u64>>,
}

/// Pure IR table scan specification independent of any storage or I/O runtime.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableScanSpec {
    pub table_name: String,
    pub schema: Schema,
    pub projection: Option<Vec<usize>>,
    pub filters: Vec<Expr>,
    /// At most one conjunctive membership per scan column slot.
    pub key_sets: Vec<ScanKeySet>,
    pub limit: Option<usize>,
}

impl TableScanSpec {
    pub fn new(table_name: impl Into<String>, schema: Schema) -> Self {
        Self {
            table_name: table_name.into(),
            schema,
            projection: None,
            filters: Vec::new(),
            key_sets: Vec::new(),
            limit: None,
        }
    }

    pub fn projected_schema(&self) -> Schema {
        self.try_projected_schema()
            .unwrap_or_else(|_| Schema::new(Vec::new()))
    }

    pub fn try_projected_schema(&self) -> Result<Schema, IrError> {
        let mut schema = match &self.projection {
            Some(indices) => self.schema.project(indices)?,
            None => self.schema.clone(),
        };
        for field in &mut schema.fields {
            if field.qualifier.is_none() {
                field.qualifier = Some(self.table_name.clone());
            }
        }
        Ok(schema)
    }
}

/// Relational logical algebra node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SetOp {
    Intersect,
    Except,
}

/// A single CTE definition stored once in a plan-root [`LogicalPlan::WithCtes`] table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CteDef {
    /// An explicit MATERIALIZED definition retains one shared evaluation.
    pub materialized: bool,
    pub id: u64,
    pub plan: LogicalPlan,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum LogicalPlan {
    Unnest {
        /// LEFT UNNEST join condition, evaluated on each expanded row.
        outer_on: Option<Expr>,
        input: Box<Self>,
        exprs: Vec<Expr>,
        /// Array element fields, optionally followed by an Int64 ordinality.
        fields: Vec<Field>,
    },
    Expand {
        input: Box<Self>,
        projections: Vec<Vec<Expr>>,
        schema: Schema,
    },
    Window {
        input: Box<Self>,
        window_exprs: Vec<crate::WindowExpr>,
        partition_limit: Option<usize>,
        schema: Schema,
    },
    /// Plan-root CTE table storing each shared definition once in topological order.
    WithCtes {
        ctes: Vec<CteDef>,
        body: Box<LogicalPlan>,
    },
    /// Leaf reference to a CTE defined by an enclosing [`LogicalPlan::WithCtes`].
    CteRef {
        id: u64,
        schema: Schema,
    },
    TableScan(TableScanSpec),
    Filter {
        input: Box<LogicalPlan>,
        predicate: Expr,
    },
    Project {
        input: Box<LogicalPlan>,
        exprs: Vec<Expr>,
        schema: Schema,
    },
    Aggregate {
        default_groups: Vec<Vec<ScalarValue>>,
        input: Box<LogicalPlan>,
        group_exprs: Vec<Expr>,
        aggr_exprs: Vec<Expr>,
        schema: Schema,
    },
    Join {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        join_type: JoinType,
        on: Vec<(Expr, Expr)>,
        filter: Option<Expr>,
        schema: Schema,
    },
    AsofJoin {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        join_type: AsofJoinType,
        on: Vec<(Expr, Expr)>,
        left_time: Expr,
        right_time: Expr,
        match_op: AsofMatchOp,
        schema: Schema,
    },
    Sort {
        input: Box<LogicalPlan>,
        exprs: Vec<SortExpr>,
    },
    Limit {
        input: Box<LogicalPlan>,
        skip: usize,
        fetch: Option<usize>,
    },
    TopN {
        input: Box<LogicalPlan>,
        exprs: Vec<SortExpr>,
        fetch: usize,
    },
    Distinct {
        input: Box<LogicalPlan>,
    },
    SetOperation {
        inputs: Vec<LogicalPlan>,
        op: SetOp,
        all: bool,
        schema: Schema,
    },
    Union {
        inputs: Vec<LogicalPlan>,
        all: bool,
        schema: Schema,
    },
    SubqueryAlias {
        input: Box<LogicalPlan>,
        alias: String,
        schema: Schema,
    },
    Values {
        schema: Schema,
        rows: Vec<Vec<ScalarValue>>,
    },
    EmptyRelation {
        produce_one_row: bool,
        schema: Schema,
    },
    Sink {
        input: Box<LogicalPlan>,
        spec: SinkSpec,
    },
}

impl Default for LogicalPlan {
    fn default() -> Self {
        Self::EmptyRelation {
            produce_one_row: false,
            schema: Schema::new(Vec::new()),
        }
    }
}

impl LogicalPlan {
    /// Replaces `self` with an empty placeholder relation and returns the previous value.
    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }
}

// Borrowed inspection, owned rewrites and iterative destruction must agree on
// the order of children and expression roots, including CTE definitions and ASOF times.
macro_rules! logical_inputs {
    ($children:ident, $expressions:ident, $iter:ident, $window:ident $(, $mutable:ident)?) => {
        pub fn $children<'a, E>(
            &'a $($mutable)? self,
            mut visit: impl FnMut(&'a $($mutable)? Self) -> Result<(), E>,
        ) -> Result<(), E> {
            match self {
                Self::WithCtes { ctes, body } => {
                    for cte in ctes { visit(&$($mutable)? cte.plan)?; }
                    visit(body)
                }
                Self::Join { left, right, .. } | Self::AsofJoin { left, right, .. } => {
                    visit(left)?;
                    visit(right)
                }
                Self::SetOperation { inputs, .. } | Self::Union { inputs, .. } =>
                    inputs.$iter().try_for_each(visit),
                Self::Filter { input, .. } | Self::Expand { input, .. }
                | Self::Unnest { input, .. } | Self::Window { input, .. }
                | Self::Project { input, .. } | Self::Aggregate { input, .. }
                | Self::Sort { input, .. } | Self::Limit { input, .. }
                | Self::TopN { input, .. } | Self::Distinct { input }
                | Self::SubqueryAlias { input, .. } | Self::Sink { input, .. } => visit(input),
                Self::TableScan(_) | Self::CteRef { .. } | Self::Values { .. } | Self::EmptyRelation { .. } => Ok(()),
            }
        }

        pub(crate) fn $expressions<E>(
            &$($mutable)? self,
            mut visit: impl FnMut(&$($mutable)? Expr) -> Result<(), E>,
        ) -> Result<(), E> {
            match self {
                Self::Unnest { exprs, outer_on, .. } => exprs.$iter().chain(outer_on).try_for_each(visit),
                Self::Expand { projections, .. } => projections.$iter().flatten().try_for_each(visit),
                Self::Window { window_exprs, .. } => window_exprs.$iter().flat_map(|w| w.$window()).try_for_each(visit),
                Self::TableScan(spec) => spec.filters.$iter().try_for_each(visit),
                Self::Filter { predicate, .. } => visit(predicate),
                Self::Project { exprs, .. } => exprs.$iter().try_for_each(visit),
                Self::Aggregate { group_exprs, aggr_exprs, .. } => group_exprs.$iter().chain(aggr_exprs).try_for_each(visit),
                Self::Join { on, filter, .. } => {
                    for (left, right) in on { visit(left)?; visit(right)?; }
                    filter.$iter().try_for_each(visit)
                }
                Self::AsofJoin { on, left_time, right_time, .. } => {
                    for (left, right) in on { visit(left)?; visit(right)?; }
                    visit(left_time)?;
                    visit(right_time)
                }
                Self::Sort { exprs, .. } | Self::TopN { exprs, .. } =>
                    exprs.$iter().try_for_each(|key| visit(&$($mutable)? key.expr)),
                Self::WithCtes { .. } | Self::CteRef { .. } | Self::Limit { .. } | Self::Distinct { .. }
                | Self::SetOperation { .. } | Self::Union { .. } | Self::SubqueryAlias { .. }
                | Self::Values { .. } | Self::EmptyRelation { .. } | Self::Sink { .. } => Ok(()),
            }
        }
    };
}

pub(crate) fn push_plan_drop_children(
    node: &mut LogicalPlan,
    stack: &mut crate::expr::DropWorklist,
) {
    let Ok(()) = node.try_for_each_child_mut(|child| {
        stack.push_plan(child.take());
        Ok::<_, std::convert::Infallible>(())
    });
    let Ok(()) = node.try_for_each_expression_mut(|expr| {
        stack.push_expr(expr.take());
        Ok::<_, std::convert::Infallible>(())
    });
}

impl LogicalPlan {
    pub(crate) fn is_leaf_for_drop(&self) -> bool {
        matches!(
            self,
            Self::EmptyRelation { .. } | Self::Values { .. } | Self::CteRef { .. }
        ) || matches!(self, Self::TableScan(spec) if spec.filters.is_empty())
    }
}
impl Drop for LogicalPlan {
    fn drop(&mut self) {
        if self.is_leaf_for_drop() {
            return;
        }
        let mut stack = crate::expr::DropWorklist::default();
        push_plan_drop_children(self, &mut stack);
        stack.drain();
    }
}

/// Check typed keys before synthesizing empty grouping-set results.
pub fn validate_default_groups(
    defaults: &[Vec<ScalarValue>],
    keys: &[Expr],
    input: &Schema,
    output: &Schema,
) -> Result<(), IrError> {
    if defaults.is_empty() {
        return Ok(());
    }
    let types = keys
        .iter()
        .map(|k| k.data_type(input))
        .collect::<Result<Vec<_>, _>>()?;
    if output.len() < keys.len()
        || !output
            .fields
            .iter()
            .zip(keys.iter().zip(&types))
            .all(|(field, (key, dt))| field.name == key.output_name() && field.data_type == *dt)
    {
        return Err(IrError::invalid_plan(
            "Default grouping key differs from aggregate output schema",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for row in defaults {
        if keys.is_empty()
            || row.len() != types.len()
            || !row.iter().zip(&output.fields).all(|(value, field)| {
                value.data_type() == field.data_type && (!value.is_null() || field.nullable)
            })
        {
            return Err(IrError::invalid_plan(
                "Invalid default grouping key width or type",
            ));
        }
        if !seen.insert(row) {
            return Err(IrError::invalid_plan("Duplicate default grouping key"));
        }
    }
    Ok(())
}
/// Infer each expanded field across every alternative, including rolled-up NULLs.
pub fn expand_schema(
    input: &Schema,
    projections: &[Vec<Expr>],
    names: &[String],
) -> Result<Schema, IrError> {
    let first = projections
        .first()
        .ok_or_else(|| IrError::invalid_plan("Expand needs at least one projection"))?;
    if projections.iter().any(|p| p.len() != names.len()) {
        return Err(IrError::invalid_plan("Expand projection widths differ"));
    }
    let mut fields = first
        .iter()
        .zip(names)
        .map(|(e, name)| Ok(Field::new(name, e.data_type(input)?, e.nullable(input))))
        .collect::<Result<Vec<_>, IrError>>()?;
    for set in &projections[1..] {
        for (expr, field) in set.iter().zip(&mut fields) {
            if expr.data_type(input)? != field.data_type {
                return Err(IrError::type_mismatch(format!(
                    "Expand type mismatch for {}",
                    field.name
                )));
            }
            field.nullable |= expr.nullable(input);
        }
    }
    Ok(Schema::new(fields))
}
pub const DEFAULT_UNNEST_FANOUT: f64 = 4.0;

/// Validate the append-only schema and array types used by UNNEST.
pub fn validate_unnest_fields(
    input: &Schema,
    exprs: &[Expr],
    fields: &[Field],
) -> Result<(), IrError> {
    validate_unnest(input, exprs, fields, None)
}

pub fn validate_unnest(
    input: &Schema,
    exprs: &[Expr],
    fields: &[Field],
    outer_on: Option<&Expr>,
) -> Result<(), IrError> {
    if let Some(on) = outer_on {
        let mut output = input.clone();
        output.fields.extend_from_slice(fields);
        if !matches!(on.data_type(&output)?, DataType::Boolean | DataType::Null) {
            return Err(IrError::type_mismatch(
                "UNNEST join condition requires BOOLEAN",
            ));
        }
    }
    if exprs.is_empty() || !(exprs.len()..=exprs.len() + 1).contains(&fields.len()) {
        return Err(IrError::invalid_plan(
            "UNNEST requires one output per array expression",
        ));
    }
    let mut keys = input
        .fields
        .iter()
        .map(Field::key)
        .collect::<std::collections::HashSet<_>>();
    for (expr, field) in exprs.iter().zip(fields) {
        if !matches!(expr.data_type(input)?, DataType::Variant | DataType::Null) {
            return Err(IrError::type_mismatch("UNNEST expects a VARIANT array"));
        }
        if field.data_type != DataType::Variant || !field.nullable || !keys.insert(field.key()) {
            return Err(IrError::invalid_plan(
                "Invalid or duplicate UNNEST output field",
            ));
        }
    }
    if let Some(ordinal) = fields.get(exprs.len())
        && (ordinal.data_type != DataType::Int64
            || ordinal.nullable != outer_on.is_some()
            || !keys.insert(ordinal.key()))
    {
        return Err(IrError::invalid_plan(
            "Invalid or duplicate UNNEST ordinality field",
        ));
    }
    Ok(())
}

pub fn validate_expand_schema(
    input: &Schema,
    projections: &[Vec<Expr>],
    schema: &Schema,
) -> Result<(), IrError> {
    let names = schema
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect::<Vec<_>>();
    let inferred = expand_schema(input, projections, &names)?;
    if !inferred
        .fields
        .iter()
        .zip(&schema.fields)
        .all(|(i, f)| i.data_type == f.data_type && (!i.nullable || f.nullable))
    {
        return Err(IrError::invalid_plan(
            "Expand output type or nullability differs from projections",
        ));
    }
    Ok(())
}
impl LogicalPlan {
    /// Base tables referenced by this plan, including scans in expression subqueries.
    pub fn referenced_tables(&self) -> Vec<String> {
        #[stacksafe::stacksafe]
        fn collect(plan: &LogicalPlan, names: &mut std::collections::BTreeSet<String>) {
            if let LogicalPlan::TableScan(spec) = plan {
                names.insert(spec.table_name.clone());
            }
            plan.any_direct_expr(&mut |expr| {
                match expr {
                    Expr::ScalarSubquery(subquery)
                    | Expr::InSubquery { subquery, .. }
                    | Expr::Exists { subquery, .. } => collect(subquery, names),
                    _ => {}
                }
                false
            });
            for child in plan.children() {
                collect(child, names);
            }
        }
        let mut names = std::collections::BTreeSet::new();
        collect(self, &mut names);
        names.into_iter().collect()
    }

    /// Walk relational inputs in definition order. A CTE reference is a leaf,
    /// so a shared definition is visited once and independent scopes stay distinct.
    #[stacksafe::stacksafe]
    pub fn try_visit<'a, E>(
        &'a self,
        visit: &mut impl FnMut(&'a Self) -> Result<(), E>,
    ) -> Result<(), E> {
        visit(self)?;
        self.try_for_each_child(|input| input.try_visit(visit))
    }

    /// Visit expressions in this relational tree without entering nested expression subqueries.
    #[stacksafe::stacksafe]
    pub fn any_expr(&self, test: &mut impl FnMut(&Expr) -> bool) -> bool {
        self.any_direct_expr(test)
            || self
                .try_for_each_child(|p| if p.any_expr(test) { Err(()) } else { Ok(()) })
                .is_err()
    }

    /// Tests expression nodes attached to this operator without visiting child plans.
    pub fn any_direct_expr(&self, test: &mut impl FnMut(&Expr) -> bool) -> bool {
        self.try_for_each_expression(|expr| if expr.any_expr(test) { Err(()) } else { Ok(()) })
            .is_err()
    }

    /// Collect references to a given enclosing query, respecting nested lexical scopes.
    #[stacksafe::stacksafe]
    pub fn outer_references(&self, depth: usize, out: &mut std::collections::HashSet<String>) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn { name, depth: d, .. } if *d == depth => {
                    out.insert(name.clone());
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => p.outer_references(depth + 1, out),
                _ => {}
            }
            false
        });
    }

    /// Collect authoritative [`crate::types::ColumnKey`] references to a given enclosing query,
    /// resolving unbound outer references against `schema`.
    #[stacksafe::stacksafe]
    pub fn outer_reference_keys_in(
        &self,
        depth: usize,
        schema: &Schema,
        out: &mut std::collections::HashSet<crate::types::ColumnKey>,
    ) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn {
                    id,
                    qualifier,
                    name,
                    depth: d,
                    ..
                } if *d == depth => {
                    if id.is_bound() {
                        out.insert(crate::types::ColumnKey::Id(*id));
                    } else if let Some(idx) = schema.index_of_column(qualifier.as_deref(), name) {
                        out.insert(schema.field(idx).key());
                    } else {
                        out.insert(crate::types::ColumnKey::Name(name.clone()));
                    }
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => {
                    p.outer_reference_keys_in(depth + 1, schema, out)
                }
                _ => {}
            }
            false
        });
    }

    /// Collect authoritative [`crate::types::ColumnKey`] references to a given enclosing query,
    /// respecting nested lexical scopes.
    #[stacksafe::stacksafe]
    pub fn outer_reference_keys(
        &self,
        depth: usize,
        out: &mut std::collections::HashSet<crate::types::ColumnKey>,
    ) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn {
                    id, name, depth: d, ..
                } if *d == depth => {
                    out.insert(crate::types::ColumnKey::from_column(*id, name));
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => p.outer_reference_keys(depth + 1, out),
                _ => {}
            }
            false
        });
    }

    #[stacksafe::stacksafe]
    pub fn schema_ref(&self) -> std::borrow::Cow<'_, Schema> {
        use std::borrow::Cow;
        match self {
            LogicalPlan::WithCtes { body, .. } => body.schema_ref(),
            LogicalPlan::CteRef { schema, .. } => Cow::Borrowed(schema),
            LogicalPlan::TableScan(spec) => Cow::Owned(spec.projected_schema()),
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::TopN { input, .. }
            | LogicalPlan::Distinct { input } => input.schema_ref(),
            LogicalPlan::SubqueryAlias { alias, schema, .. } => {
                Cow::Owned(schema.with_qualifier(alias))
            }
            LogicalPlan::Unnest { input, fields, .. } => {
                let mut schema = input.schema();
                schema.fields.extend(fields.iter().cloned());
                Cow::Owned(schema)
            }
            LogicalPlan::Expand { schema, .. }
            | LogicalPlan::Window { schema, .. }
            | LogicalPlan::Project { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::Join { schema, .. }
            | LogicalPlan::AsofJoin { schema, .. }
            | LogicalPlan::SetOperation { schema, .. }
            | LogicalPlan::Union { schema, .. }
            | LogicalPlan::Values { schema, .. }
            | LogicalPlan::EmptyRelation { schema, .. } => Cow::Borrowed(schema),
            LogicalPlan::Sink { .. } => Cow::Owned(SinkSpec::output_schema()),
        }
    }

    pub fn schema(&self) -> Schema {
        self.schema_ref().into_owned()
    }

    logical_inputs!(
        try_for_each_child,
        try_for_each_expression,
        iter,
        expressions
    );
    logical_inputs!(
        try_for_each_child_mut,
        try_for_each_expression_mut,
        iter_mut,
        expressions_mut,
        mut
    );

    pub fn children(&self) -> Vec<&LogicalPlan> {
        let mut children = Vec::new();
        let Ok(()) = self.try_for_each_child(|input| {
            children.push(input);
            Ok::<_, std::convert::Infallible>(())
        });
        children
    }

    /// Rebuild just this node; replacement children may contain large subtrees.
    pub fn with_new_children(
        &self,
        mut children: Vec<LogicalPlan>,
    ) -> Result<LogicalPlan, IrError> {
        fn one(
            mut children: Vec<LogicalPlan>,
            message: &'static str,
        ) -> Result<Box<LogicalPlan>, IrError> {
            if children.len() != 1 {
                return Err(IrError::invalid_plan(message));
            }
            Ok(Box::new(children.pop().unwrap()))
        }
        // Clone operator metadata only. Cloning the input and then overwriting its
        // children would make canonicalization quadratic in the depth of a join tree.
        macro_rules! unary {
            ($kind:ident, $message:literal $(, $field:ident)*) => {
                Self::$kind { input: one(children, $message)?, $($field: $field.to_owned(),)* }
            }
        }
        macro_rules! binary {
            ($kind:ident $(, $field:ident)*) => {{
                let [left, right] = <[_; 2]>::try_from(children)
                    .map_err(|_| IrError::invalid_plan(concat!(stringify!($kind), " takes 2 children")))?;
                Self::$kind { left: Box::new(left), right: Box::new(right), $($field: $field.to_owned(),)* }
            }}
        }
        Ok(match self {
            Self::TableScan(_)
            | Self::CteRef { .. }
            | Self::Values { .. }
            | Self::EmptyRelation { .. } => {
                if !children.is_empty() {
                    return Err(IrError::invalid_plan("Leaf node takes 0 children"));
                }
                self.clone()
            }
            Self::Filter { predicate, .. } => unary!(Filter, "Filter takes 1 child", predicate),
            Self::Project { exprs, schema, .. } => {
                unary!(Project, "Project takes 1 child", exprs, schema)
            }
            Self::Aggregate {
                group_exprs,
                aggr_exprs,
                default_groups,
                schema,
                ..
            } => unary!(
                Aggregate,
                "Aggregate takes 1 child",
                group_exprs,
                aggr_exprs,
                default_groups,
                schema
            ),
            Self::Join {
                join_type,
                on,
                filter,
                schema,
                ..
            } => binary!(Join, join_type, on, filter, schema),
            Self::AsofJoin {
                join_type,
                on,
                left_time,
                right_time,
                match_op,
                schema,
                ..
            } => binary!(
                AsofJoin, join_type, on, left_time, right_time, match_op, schema
            ),
            Self::Sort { exprs, .. } => unary!(Sort, "Sort takes 1 child", exprs),
            Self::Limit { skip, fetch, .. } => unary!(Limit, "Limit takes 1 child", skip, fetch),
            Self::TopN { exprs, fetch, .. } => unary!(TopN, "TopN takes 1 child", exprs, fetch),
            Self::Distinct { .. } => unary!(Distinct, "Distinct takes 1 child"),
            Self::SetOperation {
                op, all, schema, ..
            } => {
                if children.len() != 2 {
                    return Err(IrError::invalid_plan("Set operation needs two inputs"));
                }
                Self::SetOperation {
                    op: *op,
                    all: *all,
                    schema: schema.clone(),
                    inputs: children,
                }
            }
            Self::Union { all, schema, .. } => Self::Union {
                inputs: children,
                all: *all,
                schema: schema.clone(),
            },
            Self::Window {
                window_exprs,
                partition_limit,
                schema,
                ..
            } => unary!(
                Window,
                "Window takes one child",
                window_exprs,
                partition_limit,
                schema
            ),
            Self::Unnest {
                exprs,
                fields,
                outer_on,
                ..
            } => {
                let input = one(children, "Unnest requires one input")?;
                validate_unnest(&input.schema(), exprs, fields, outer_on.as_ref())?;
                Self::Unnest {
                    input,
                    exprs: exprs.clone(),
                    fields: fields.clone(),
                    outer_on: outer_on.clone(),
                }
            }
            Self::Expand {
                projections,
                schema,
                ..
            } => unary!(Expand, "Expand requires one input", projections, schema),
            Self::WithCtes { ctes, .. } => {
                if children.len() != ctes.len() + 1 {
                    return Err(IrError::invalid_plan(
                        "WithCtes requires one child per CTE plus body",
                    ));
                }
                let body = Box::new(children.pop().unwrap());
                Self::WithCtes {
                    body,
                    ctes: ctes
                        .iter()
                        .zip(children)
                        .map(|(def, plan)| CteDef {
                            materialized: def.materialized,
                            id: def.id,
                            plan,
                        })
                        .collect(),
                }
            }
            Self::SubqueryAlias { alias, schema, .. } => {
                unary!(SubqueryAlias, "SubqueryAlias takes 1 child", alias, schema)
            }
            Self::Sink { spec, .. } => unary!(Sink, "Sink takes 1 child", spec),
        })
    }
}
