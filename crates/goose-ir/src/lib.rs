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

//! Pure logical relational algebra (`LogicalPlan`), untyped/typed expressions (`UntypedExpr`,
//! `Expr`), query-unique `ColumnId` identity, 8-byte trailer-rooted binary
//! `Variant`, `SinkSpec`, and `StatisticsProvider`. Shared query hashing uses XXH3 from `hashcrew`.

pub mod decimal;
pub mod display;
pub mod error;
pub mod expr;
mod global;
pub mod task_path;
pub mod timeline;
pub use global::sample_bits;
pub mod hash;
pub mod plan;
pub mod properties;
mod span;
pub use span::SourceSpan;
pub use span::TypeDiagnostic;
pub mod stats;
pub mod tenant;
pub mod wfq;
/// Execution policy for distributed stage boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StageExecutionMode {
    #[default]
    Auto,
    Interactive,
    Batch,
}

impl StageExecutionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Interactive => "interactive",
            Self::Batch => "batch",
        }
    }
}

impl std::str::FromStr for StageExecutionMode {
    type Err = IrError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "auto" => Ok(Self::Auto),
            "interactive" => Ok(Self::Interactive),
            "batch" => Ok(Self::Batch),
            _ => Err(IrError::invalid_plan(
                "stage_execution_mode must be auto, interactive or batch",
            )),
        }
    }
}

pub use tenant::TenantScope;
pub use tenant::TenantTag;
pub use tenant::TenantTagError;
pub use tenant::WithTenantTag;
pub use wfq::TenantWfqSnapshot;
pub use wfq::WfqClock;
pub mod tree;
pub mod types;
pub mod untyped_expr;
pub mod variant;

mod window;
pub use error::ErrorCategory;
pub use error::ErrorCode;
pub use error::ErrorContext;
pub use error::ErrorFrame;
pub use error::ErrorReport;
pub use error::IrError;
pub use expr::AggFunc;
pub use expr::BinaryOp;
pub use expr::Expr;
pub use expr::ScalarFunc;
pub use expr::UnaryOp;
pub use expr::alias;
pub use expr::avg;
pub use expr::binary;
pub use expr::cast;
pub use expr::col;
pub use expr::col_ref;
pub use expr::col_typed;
pub use expr::col_with_id;
pub use expr::combine_conjunction;
pub use expr::count;
pub use expr::count_distinct;
pub use expr::count_star;
pub use expr::is_not_null;
pub use expr::is_null;
pub use expr::lit;
pub use expr::max;
pub use expr::min;
pub use expr::qualified_col;
pub use expr::scalar_fn;
pub use expr::split_conjunction;
pub use expr::sum;
pub use expr::try_cast;
pub use expr::unary;
pub use global::GlobalContext;
pub use global::GlobalContextBuilder;
pub use global::GlobalContextGuard;
pub use global::ThreadCpuClock;
pub use global::WithGlobalContext;
pub use plan::AsofJoinType;
pub use plan::AsofMatchOp;
pub use plan::ColumnWriteOptions;
pub use plan::CteDef;
pub use plan::JoinType;
pub use plan::LogicalPlan;
pub use plan::ParquetEncoderProfile;
pub use plan::Partitioning;
pub use plan::ScanKeySet;
pub use plan::SetOp;
pub use plan::SinkFormat;
pub use plan::SinkOptions;
pub use plan::SinkSpec;
pub use plan::SinkWriteMode;
pub use plan::SortExpr;
pub use plan::TableScanSpec;
pub use stats::ColumnStatistics;
pub use stats::StatisticsProvider;
pub use stats::TableStatistics;
pub use tree::Transformed;
pub use tree::map_expr_children;
pub use tree::map_expr_children_infallible;
pub use tree::map_plan_children;
pub use tree::map_plan_children_infallible;
pub use tree::transform_expr_down;
pub use tree::transform_expr_down_infallible;
pub use tree::transform_expr_up;
pub use tree::transform_expr_up_infallible;
pub use tree::transform_expr_up_opt;
pub use tree::transform_plan_down;
pub use tree::transform_plan_down_infallible;
pub use tree::transform_plan_exprs;
pub use tree::transform_plan_exprs_infallible;
pub use tree::transform_plan_exprs_opt;
pub use tree::transform_plan_up;
pub use tree::transform_plan_up_infallible;
pub use tree::try_map_expr_children;
pub use tree::try_map_plan_children;
pub use tree::try_transform_expr_down;
pub use tree::try_transform_expr_up;
pub use tree::try_transform_plan_down;
pub use tree::try_transform_plan_exprs;
pub use tree::try_transform_plan_up;
pub use types::ColumnId;
pub use types::ColumnIdGenerator;
pub use types::ColumnKey;
pub use types::DataType;
pub use types::Field;
pub use types::ScalarValue;
pub use types::Schema;
pub use types::cast_variant_ref;
pub use types::civil_from_days;
pub use types::days_from_civil;
pub use types::format_date32;
pub use types::format_timestamp_micros;
pub use types::next_column_id;
pub use types::parse_date32;
pub use types::write_timestamp_micros;
pub use untyped_expr::UntypedExpr;
pub use untyped_expr::UntypedSortExpr;
pub use untyped_expr::UntypedWindowExpr;
pub use variant::ArrayRef;
pub use variant::ObjectRef;
pub use variant::PathSegment;
pub use variant::VariantBuilder;
pub use variant::VariantPath;
pub use variant::VariantRef;
pub use variant::VariantValue;
pub use window::WindowExpr;
pub use window::WindowFrame;
pub use window::WindowFrameBound;
pub use window::WindowFrameUnits;
pub use window::WindowFunc;

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    fn sample_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("price", DataType::Float64, true),
            Field::new("qty", DataType::Int32, false),
            Field::new("shipdate", DataType::Date32, false),
        ])
    }

    #[test]
    fn mixed_numeric_between_keeps_fallible_operands() {
        let decimal = col_typed(None, "price", DataType::Decimal(9, 2));
        let between = |low| Expr::Between {
            expr: Box::new(decimal.clone()),
            negated: false,
            low: Box::new(low),
            high: Box::new(lit(74_i64)),
        };
        assert!(between(lit(65_i64)).is_infallible());
        let bad = lit(ScalarValue::Utf8("invalid".into()));
        assert!(!between(bad.clone()).is_infallible());
        assert!(!between(cast(bad, DataType::Int64)).is_infallible());
    }

    #[test]
    fn test_schema_projection_and_merge() {
        let s = sample_schema();
        assert_eq!(s.index_of("price"), Some(1));
        let proj = s.project(&[0, 2]).unwrap();
        assert_eq!(proj.len(), 2);
        assert_eq!(proj.field(0).name, "id");
        assert_eq!(proj.field(1).name, "qty");

        let merged = proj.merge(&Schema::new(vec![Field::new(
            "extra",
            DataType::Utf8,
            true,
        )]));
        assert_eq!(merged.len(), 3);
        assert_eq!(merged.index_of("extra"), Some(2));
    }

    #[test]
    fn test_date32_round_trip() {
        let days = parse_date32("1998-12-01").unwrap();
        assert_eq!(format_date32(days), "1998-12-01");
        let epoch = parse_date32("1970-01-01").unwrap();
        assert_eq!(epoch, 0);
        let leap = parse_date32("2024-02-29").unwrap();
        assert_eq!(format_date32(leap), "2024-02-29");
    }

    #[test]
    fn test_scalar_eq_hash_ord_consistency() {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::Hash;
        use std::hash::Hasher;

        let neg_zero = ScalarValue::Float64(-0.0);
        let pos_zero = ScalarValue::Float64(0.0);
        assert_eq!(neg_zero, pos_zero);
        assert_eq!(neg_zero.cmp(&pos_zero), std::cmp::Ordering::Equal);

        let mut h1 = DefaultHasher::new();
        let mut h2 = DefaultHasher::new();
        neg_zero.hash(&mut h1);
        pos_zero.hash(&mut h2);
        assert_eq!(h1.finish(), h2.finish());
    }

    #[test]
    fn decimal_literal_identity_preserves_type_while_sql_values_compare_by_value() {
        let a = ScalarValue::Decimal128(10, 2, 1);
        let b = ScalarValue::Decimal128(100, 3, 2);
        let c = ScalarValue::Decimal128(10, 3, 1);
        assert_eq!(HashSet::from([a.clone(), b.clone(), c.clone()]).len(), 1);
        assert_eq!(HashSet::from([lit(a), lit(b), lit(c)]).len(), 3);
    }

    #[test]
    fn expression_identity_uses_bound_columns_and_ignores_cached_result_types() {
        let id = next_column_id();
        let original = col_with_id(id, None, "key", DataType::Int64).eq(lit(1_i64));
        let mut renamed =
            col_with_id(id, Some("alias".into()), "other", DataType::Int64).eq(lit(1_i64));
        let Expr::BinaryExpr { data_type, .. } = &mut renamed else {
            unreachable!()
        };
        *data_type = DataType::Null;
        let set = HashSet::from([original.clone()]);
        assert!(set.contains(&renamed));
        assert!(matches!(
            renamed.clone(),
            Expr::BinaryExpr {
                data_type: DataType::Null,
                ..
            }
        ));
        assert!(!set.contains(&col("key").eq(lit(1_i64))));
        assert!(!set.contains(&cast(original, DataType::Boolean)));
        assert_ne!(qualified_col("a", "k"), qualified_col("b", "k"));
    }

    #[test]
    fn test_expr_types_and_tree_rewrite() {
        let s = sample_schema();
        let e = (col("price") * lit(2_i32)).alias("double_price");
        assert_eq!(e.data_type(&s).unwrap(), DataType::Float64);
        assert_eq!(e.output_name(), "double_price");

        let mut refs = HashSet::new();
        e.referenced_columns(&mut refs);
        assert_eq!(refs, HashSet::from(["price".to_string()]));

        // Rewrite column name via transform_expr_up
        let rewritten = transform_expr_up(e, &mut |mut node| match &mut node {
            Expr::Column { name, .. } if name == "price" => {
                *name = "unit_price".to_string();
                Ok(Transformed::yes(node))
            }
            _ => Ok(Transformed::no(node)),
        })
        .unwrap();
        assert!(rewritten.transformed);
        assert_eq!(
            rewritten.data.to_string(),
            "(unit_price * 2) AS double_price"
        );
    }

    #[test]
    fn test_logical_plan_display() {
        let s = sample_schema();
        let scan = LogicalPlan::TableScan(TableScanSpec::new("lineitem", s));
        let filter = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: col("qty").gt(lit(10_i32)),
        };
        let tree = filter.display_tree();
        assert!(tree.contains("Filter: (qty > 10)"));
        assert!(tree.contains("TableScan: lineitem"));
    }

    #[test]
    fn test_logical_plan_sink_schema_tree_and_display() {
        let s = sample_schema();
        let scan = LogicalPlan::TableScan(TableScanSpec::new("lineitem", s));
        let mut spec = SinkSpec::new(
            "/tmp/out.parquet",
            SinkFormat::Parquet,
            SinkWriteMode::Overwrite,
        );
        spec.table_name = Some("enriched".into());
        spec.partition_by = vec!["shipdate".into()];
        spec.options = SinkOptions::new()
            .with_profile(ParquetEncoderProfile::CompactArchive)
            .with_compression("zstd");

        let sink = LogicalPlan::Sink {
            input: Box::new(scan.clone()),
            spec: spec.clone(),
        };
        assert_eq!(sink.schema(), SinkSpec::output_schema());
        assert_eq!(sink.schema().len(), 4);
        assert_eq!(sink.schema().field(0).name, "rows_written");
        assert_eq!(sink.schema().field(3).name, "target");
        assert_eq!(sink.children().len(), 1);

        let filtered = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: col("qty").gt(lit(5_i32)),
        };
        let replaced = sink.with_new_children(vec![filtered]).unwrap();
        assert_eq!(replaced.children().len(), 1);

        let rewritten = transform_plan_up(replaced, &mut |mut node| match &mut node {
            LogicalPlan::TableScan(ts) => {
                ts.limit = Some(100);
                Ok(Transformed::yes(node))
            }
            _ => Ok(Transformed::no(node)),
        })
        .unwrap();
        assert!(rewritten.transformed);
        let tree = rewritten.data.display_tree();
        assert!(tree.contains("Sink: target='/tmp/out.parquet', format=Parquet, mode=Overwrite, profile=CompactArchive"));
        assert!(tree.contains("table=enriched"));
        assert!(tree.contains("partition_by=[shipdate]"));
        assert!(tree.contains("limit=100"));
    }
}
