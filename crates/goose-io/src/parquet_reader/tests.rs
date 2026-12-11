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

use goose_ir::BinaryOp;
use goose_ir::ScalarValue;

use super::filter::defer_sparse_stage;
use super::filter::estimate_cmp_rg_selectivity;
use super::filter::estimate_rf_rg_selectivity;
use super::filter::is_unprojected_advisory_stage;
use super::filter::reorder_stages_with_feedback;
use super::filter::scan_runtime_filters;
use super::filter::FilterStage;
use crate::parquet_decoder::EarlyPredicate;
use crate::runtime_filter::RuntimeFilter;
use crate::stats::ColumnStats;
use crate::table_source::AdaptiveFilterFeedback;

#[test]
fn stage_rows_bound_unloaded_files_only_with_recorded_counts() {
    use goose_ir::stats::Estimate;
    use goose_ir::stats::Provenance;

    use crate::stage_scan::ParquetStageFile;
    use crate::stage_scan::ParquetStageScan;
    use crate::stage_scan::WireSchema;
    use crate::table_source::TableSource;

    for (file_rows, source, bound) in [
        (Some(12), Provenance::StageMetadata, Some(12)),
        (None, Provenance::StageFallback, None),
    ] {
        let scan = ParquetStageScan {
            hidden_virtual_cols: 0,
            physical_schema: WireSchema { fields: vec![] },
            hive_fields: vec![],
            // A pruned descriptor carries only the remaining files.
            pre_pruned_files: 1,
            files: vec![ParquetStageFile {
                key: "remaining.parquet".into(),
                hive_values: vec![],
                file_size: Some(128),
                file_rows,
                footer_blob_idx: None,
            }],
            fallback_rows_per_file: 12,
            fallback_bytes_per_file: 128,
        };
        let table =
            super::ParquetTableSource::from_stage_scan("t", scan, &[], Default::default()).unwrap();
        assert_eq!(
            table.estimated_row_count(),
            Some(Estimate::Point { value: 12, source })
        );
        assert_eq!(table.row_count_upper_bound(), bound);
    }

    // Every unloaded file needs its planning-time count for the sum to bound the scan.
    let file = |key: &str, file_rows| ParquetStageFile {
        key: key.into(),
        hive_values: vec![],
        file_size: Some(128),
        file_rows,
        footer_blob_idx: None,
    };
    let stage = |files| ParquetStageScan {
        hidden_virtual_cols: 0,
        physical_schema: WireSchema { fields: vec![] },
        hive_fields: vec![],
        // Skip the local descriptor cache so every file stays lazy.
        pre_pruned_files: 1,
        files,
        fallback_rows_per_file: 7,
        fallback_bytes_per_file: 128,
    };
    let counted = vec![
        file("a.parquet", Some(5)),
        file("b.parquet", Some(9)),
        file("c.parquet", Some(4)),
    ];
    let table =
        super::ParquetTableSource::from_stage_scan("t", stage(counted), &[], Default::default())
            .unwrap();
    assert!(table.lazy_files.iter().all(|f| f.loaded.get().is_none()));
    assert_eq!(table.row_count_upper_bound(), Some(18));
    let partial = vec![file("a.parquet", Some(5)), file("b.parquet", None)];
    let table =
        super::ParquetTableSource::from_stage_scan("t", stage(partial), &[], Default::default())
            .unwrap();
    assert_eq!(table.row_count_upper_bound(), None);
}

#[test]
fn byte_domain_accounts_for_mixed_lengths_across_row_groups() {
    use super::metadata::ByteDomain;
    let stats = |lo: &str, hi: &str, nulls| ColumnStats {
        min: Some(ScalarValue::Utf8(lo.into())),
        max: Some(ScalarValue::Utf8(hi.into())),
        null_count: Some(nulls),
    };
    let a = stats("svc-A", "svc-B", 1);
    let c = stats("svc-C", "svc-C", 0);
    let bound = |size| {
        ByteDomain::default()
            .add(&a, 11, size)?
            .add(&c, 10, 50)?
            .ndv()
    };
    assert_eq!(bound(50), Some(3));
    // One extra byte permits a fourth distinct value, e.g. "svc-AA".
    assert_eq!(bound(51), Some(4));
    assert_eq!(bound(49), None);
    let empty = stats("", "A", 0);
    assert_eq!(
        ByteDomain::default().add(&empty, 10, 2).unwrap().ndv(),
        Some(3)
    );
    assert!(ByteDomain::default()
        .add(
            &ColumnStats {
                null_count: None,
                ..empty
            },
            10,
            2
        )
        .is_none());
}

#[test]
fn sparse_stages_keep_required_membership_and_static_predicates() {
    let exact = RuntimeFilter::from_i32_keys("k", &[1, 2]).with_selectivity(0.1);
    let other = RuntimeFilter::from_i32_keys("k", &[2, 3]);
    let bloom = RuntimeFilter::from_i32_keys("k", &[0, i32::MAX]).with_selectivity(0.5);
    assert!(!bloom.is_exact());
    let tight_bloom = bloom.clone().with_selectivity(0.001).advisory();
    assert_eq!(
        scan_runtime_filters(&[exact.clone().with_selectivity(0.8), tight_bloom]).len(),
        2
    );
    let filters = [
        exact.clone().advisory(),
        bloom.clone().advisory(),
        other.clone(),
        exact.clone(),
        bloom.clone(),
    ];
    let kept = scan_runtime_filters(&filters);
    assert_eq!(kept.len(), 3);
    assert!(kept.iter().all(|f| !f.is_advisory()));
    let mut stage = FilterStage {
        col_idx: 0,
        output_pos: None,
        est_selectivity: 0.90,
        compressed_bytes: 100000,
        preds: vec![EarlyPredicate::Runtime(bloom.advisory())],
    };
    assert!(defer_sparse_stage(&stage, Some(&[3, 10])));
    assert!(!defer_sparse_stage(&stage, None));
    stage.compressed_bytes = 200;
    assert!(!defer_sparse_stage(&stage, Some(&[3, 10])));
    stage.compressed_bytes = 100000;
    stage.output_pos = Some(0);
    assert!(!defer_sparse_stage(&stage, Some(&[3, 10])));
    stage.output_pos = None;
    stage.preds.push(EarlyPredicate::IsNotNull);
    assert!(!defer_sparse_stage(&stage, Some(&[3, 10])));
    stage.preds = vec![EarlyPredicate::Runtime(other)];
    assert!(!defer_sparse_stage(&stage, Some(&[3, 10])));
}

#[test]
fn compressed_sorted_key_does_not_hide_the_cost_of_dense_membership_probes() {
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use parquet::file::metadata::ColumnChunkMetaData;
    use parquet::file::metadata::RowGroupMetaData;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    let ty = parse_message_type("message root { REQUIRED INT64 orders; REQUIRED INT64 parts; }")
        .unwrap();
    let desc = Arc::new(SchemaDescriptor::new(Arc::new(ty)));
    let columns = [40_000, 460_000]
        .into_iter()
        .enumerate()
        .map(|(index, bytes)| {
            ColumnChunkMetaData::builder(desc.column(index))
                .set_total_compressed_size(bytes)
                .set_total_uncompressed_size(983_040)
                .build()
                .unwrap()
        })
        .collect();
    let group = RowGroupMetaData::builder(desc)
        .set_num_rows(122_880)
        .set_column_metadata(columns)
        .build()
        .unwrap();
    let schema = Schema::new(vec![
        Field::new("orders", DataType::Int64, false),
        Field::new("parts", DataType::Int64, false),
    ]);
    let first_column = |bloom_fraction, exact_fraction| {
        let orders = RuntimeFilter::from_i64_range("orders", 0, 63, bloom_fraction)
            .with_integer_bloom([0, 1].into_iter(), 2)
            .unwrap();
        let parts = RuntimeFilter::from_exact_i64_bitset("parts", 0, 63, vec![1], exact_fraction);
        let stages = super::filter::collect_early_stages(
            &[0, 1],
            &schema,
            &group,
            None,
            &[orders, parts],
            &[],
        );
        stages[0].col_idx
    };
    // Both columns unpack the same number of fixed-width values. Prefer the
    // selective bitmap here, but a more selective Bloom can still run first.
    assert_eq!(first_column(0.06, 0.007), 1);
    assert_eq!(first_column(0.06, 0.06), 1);
    assert_eq!(first_column(0.01, 0.95), 0);

    // Mixing a SQL range predicate with integer RFs keeps the same work / rejected-row
    // ordering instead of falling back to coarse rank buckets.
    let orders = RuntimeFilter::from_i64_range("orders", 0, 63, 0.06)
        .with_integer_bloom([0, 1].into_iter(), 2)
        .unwrap();
    let parts = RuntimeFilter::from_exact_i64_bitset("parts", 0, 63, vec![1], 0.06);
    let sql_range = goose_ir::col("orders").gt(goose_ir::lit(0_i64));
    let mixed = super::filter::collect_early_stages(
        &[0, 1],
        &schema,
        &group,
        None,
        &[orders, parts],
        &[sql_range],
    );
    assert_eq!(mixed[0].col_idx, 1);

    // An Empty runtime filter always reports 0.0 selectivity and sorts ahead of
    // non-empty stages regardless of column byte size.
    let empty_rf = RuntimeFilter::empty("parts");
    assert_eq!(estimate_rf_rg_selectivity(&empty_rf, None), 0.0);
    let selective_orders = RuntimeFilter::from_exact_i64_bitset("orders", 0, 63, vec![1], 0.001);
    let with_empty = super::filter::collect_early_stages(
        &[0, 1],
        &schema,
        &group,
        None,
        &[selective_orders, empty_rf],
        &[],
    );
    assert_eq!(with_empty[0].col_idx, 1);
    assert_eq!(with_empty[0].est_selectivity, 0.0);
}

#[test]
fn same_column_cmp_bounds_match_between_selectivity() {
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use parquet::file::metadata::ColumnChunkMetaData;
    use parquet::file::metadata::RowGroupMetaData;
    use parquet::file::statistics::Statistics;
    use parquet::file::statistics::ValueStatistics;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    let ty = parse_message_type("message root { REQUIRED INT64 x; }").unwrap();
    let desc = Arc::new(SchemaDescriptor::new(Arc::new(ty)));
    let stats = Statistics::Int64(ValueStatistics::new(
        Some(1),
        Some(100),
        None,
        Some(0),
        false,
    ));
    let col = ColumnChunkMetaData::builder(desc.column(0))
        .set_total_compressed_size(10_000)
        .set_total_uncompressed_size(100_000)
        .set_statistics(stats)
        .build()
        .unwrap();
    let group = RowGroupMetaData::builder(desc)
        .set_num_rows(10_000)
        .set_column_metadata(vec![col])
        .build()
        .unwrap();
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);

    let split_bounds = [
        goose_ir::col("x").gte(goose_ir::lit(20_i64)),
        goose_ir::col("x").lt(goose_ir::lit(30_i64)),
    ];
    let between_bound = [goose_ir::Expr::Between {
        expr: Box::new(goose_ir::col("x")),
        low: Box::new(goose_ir::lit(20_i64)),
        high: Box::new(goose_ir::lit(29_i64)),
        negated: false,
    }];
    let split_stages =
        super::filter::collect_early_stages(&[0], &schema, &group, None, &[], &split_bounds);
    let between_stages =
        super::filter::collect_early_stages(&[0], &schema, &group, None, &[], &between_bound);
    assert!((split_stages[0].est_selectivity - 0.10).abs() < 1e-12);
    assert_eq!(
        split_stages[0].est_selectivity,
        between_stages[0].est_selectivity
    );

    // Contradictory bounds (x > 30 AND x < 20) collapse to an empty interval (0.0).
    let impossible = [
        goose_ir::col("x").gt(goose_ir::lit(30_i64)),
        goose_ir::col("x").lt(goose_ir::lit(20_i64)),
    ];
    let impossible_stages =
        super::filter::collect_early_stages(&[0], &schema, &group, None, &[], &impossible);
    assert_eq!(impossible_stages[0].est_selectivity, 0.0);

    // Fixed-scale Decimal column `<` uses RG min/max statistics rather than constant 0.5.
    let dec_ty =
        parse_message_type("message root { REQUIRED INT64 qty (DECIMAL(15, 2)); }").unwrap();
    let dec_desc = Arc::new(SchemaDescriptor::new(Arc::new(dec_ty)));
    let dec_schema = Schema::new(vec![Field::new("qty", DataType::Decimal(15, 2), false)]);
    let dec_sel = |min_scaled: i64, max_scaled: i64| {
        let st = Statistics::Int64(ValueStatistics::new(
            Some(min_scaled),
            Some(max_scaled),
            None,
            Some(0),
            false,
        ));
        let col = ColumnChunkMetaData::builder(dec_desc.column(0))
            .set_total_compressed_size(10_000)
            .set_total_uncompressed_size(100_000)
            .set_statistics(st)
            .build()
            .unwrap();
        let rg = RowGroupMetaData::builder(dec_desc.clone())
            .set_num_rows(10_000)
            .set_column_metadata(vec![col])
            .build()
            .unwrap();
        let pred = [
            goose_ir::col("qty").lt(goose_ir::Expr::Literal(ScalarValue::Decimal128(
                2400, 15, 2,
            ))),
        ];
        super::filter::collect_early_stages(&[0], &dec_schema, &rg, None, &[], &pred)[0]
            .est_selectivity
    };
    let narrow_dec = dec_sel(100, 5000);
    let wide_dec = dec_sel(100, 10000);
    assert!(narrow_dec > wide_dec && narrow_dec < 0.5 && wide_dec < 0.3);

    // Full-span DECIMAL(38, 0) [-(10^38 - 1), 10^38 - 1] exceeds i128::MAX in span;
    // unsigned abs_diff must avoid overflow so `big >= 0` estimates ~0.5.
    let max_dec38 = 10_i128.pow(38) - 1;
    let big_ty = parse_message_type(
        "message root { REQUIRED FIXED_LEN_BYTE_ARRAY (16) big (DECIMAL(38, 0)); }",
    )
    .unwrap();
    let big_desc = Arc::new(SchemaDescriptor::new(Arc::new(big_ty)));
    let big_stats = Statistics::FixedLenByteArray(ValueStatistics::new(
        Some(parquet::data_type::FixedLenByteArray::from(
            (-max_dec38).to_be_bytes().to_vec(),
        )),
        Some(parquet::data_type::FixedLenByteArray::from(
            max_dec38.to_be_bytes().to_vec(),
        )),
        None,
        Some(0),
        false,
    ));
    let big_col = ColumnChunkMetaData::builder(big_desc.column(0))
        .set_total_compressed_size(10_000)
        .set_total_uncompressed_size(100_000)
        .set_statistics(big_stats)
        .build()
        .unwrap();
    let big_rg = RowGroupMetaData::builder(big_desc)
        .set_num_rows(10_000)
        .set_column_metadata(vec![big_col])
        .build()
        .unwrap();
    let big_schema = Schema::new(vec![Field::new("big", DataType::Decimal(38, 0), false)]);
    let half_pred =
        [goose_ir::col("big").gte(goose_ir::Expr::Literal(ScalarValue::Decimal128(0, 38, 0)))];
    let half_sel =
        super::filter::collect_early_stages(&[0], &big_schema, &big_rg, None, &[], &half_pred)[0]
            .est_selectivity;
    assert!((half_sel - 0.5).abs() < 1e-6, "got {half_sel}");
    let in_pred = [goose_ir::Expr::InList {
        expr: Box::new(goose_ir::col("big")),
        list: vec![
            goose_ir::Expr::Literal(ScalarValue::Decimal128(0, 38, 0)),
            goose_ir::Expr::Literal(ScalarValue::Decimal128(1, 38, 0)),
        ],
        negated: false,
    }];
    let in_sel =
        super::filter::collect_early_stages(&[0], &big_schema, &big_rg, None, &[], &in_pred)[0]
            .est_selectivity;
    assert!((in_sel - 1e-6).abs() < 1e-12, "got {in_sel}");
}

#[test]
fn rg_stats_refine_range_rf_and_inequality_selectivity() {
    let stats = ColumnStats {
        min: Some(ScalarValue::Int64(0)),
        max: Some(ScalarValue::Int64(999)),
        null_count: Some(0),
    };
    // Narrow theta-join range RF (0..99 out of 0..999) refines default 0.25 -> 0.10.
    let narrow_rf = RuntimeFilter::from_i64_range("qty", i64::MIN, 99, 0.25);
    let narrow_sel = estimate_rf_rg_selectivity(&narrow_rf, Some(&stats));
    assert!((narrow_sel - 0.10).abs() < 1e-6, "got {narrow_sel}");

    // Wide range RF covering 99% of RG refines default 0.25 -> 0.99.
    let wide_rf = RuntimeFilter::from_i64_range("qty", i64::MIN, 989, 0.25);
    let wide_sel = estimate_rf_rg_selectivity(&wide_rf, Some(&stats));
    assert!((wide_sel - 0.99).abs() < 1e-6, "got {wide_sel}");

    // Disjoint range RF yields 0.0.
    let empty_rf = RuntimeFilter::from_i64_range("qty", 1000, 2000, 0.25);
    assert_eq!(estimate_rf_rg_selectivity(&empty_rf, Some(&stats)), 0.0);

    // Static inequality Cmp uses RG bounds rather than hardcoded 0.5.
    let lt_sel =
        estimate_cmp_rg_selectivity(BinaryOp::Lt, &ScalarValue::Int64(50), Some(&stats)).unwrap();
    assert!((lt_sel - 0.05).abs() < 1e-6, "got {lt_sel}");
}

#[test]
fn online_feedback_reorders_filter_stages_and_disables_ineffective_advisory_rf() {
    let fb = AdaptiveFilterFeedback::new(3);
    let rf_a = RuntimeFilter::from_i32_keys("a", &[1, 2]).advisory();
    let rf_b = RuntimeFilter::from_i32_keys("b", &[1, 2]).advisory();
    let rf_mandatory = RuntimeFilter::from_i32_keys("c", &[1, 2]);

    let mut stages = vec![
        FilterStage {
            col_idx: 0,
            output_pos: None,
            est_selectivity: 0.05,
            compressed_bytes: 1000,
            preds: vec![EarlyPredicate::Runtime(rf_a)],
        },
        FilterStage {
            col_idx: 1,
            output_pos: Some(0),
            est_selectivity: 0.50,
            compressed_bytes: 2000,
            preds: vec![EarlyPredicate::Runtime(rf_b)],
        },
        FilterStage {
            col_idx: 2,
            output_pos: None,
            est_selectivity: 0.50,
            compressed_bytes: 2000,
            preds: vec![EarlyPredicate::Runtime(rf_mandatory)],
        },
    ];

    // Col 0 (advisory, unprojected): slow & barely prunes (95% pass-through over 131k+ rows).
    // Col 1 (projected): fast & highly selective (5% pass-through).
    // Col 2 (mandatory): slow & barely prunes, must NEVER be disabled.
    fb.record(
        0,
        140_000,
        133_000,
        10_000_000,
        is_unprojected_advisory_stage(&stages[0]),
    );
    fb.record(
        1,
        140_000,
        7_000,
        500_000,
        is_unprojected_advisory_stage(&stages[1]),
    );
    fb.record(
        2,
        140_000,
        138_000,
        10_000_000,
        is_unprojected_advisory_stage(&stages[2]),
    );

    assert_eq!((0..16).filter(|_| fb.should_skip_advisory(0)).count(), 15);
    assert!(!fb.should_skip_advisory(1));
    assert!(!fb.should_skip_advisory(2));

    reorder_stages_with_feedback(&mut stages, Some(&fb));
    assert_eq!(
        stages[0].col_idx, 1,
        "fast selective stage must bubble first"
    );
    fb.record(0, 1_000_000, 1_000_000, 10_000, true);
    for _ in 0..3 {
        fb.record(0, 4096, 3, 10_000, true);
        assert!(!fb.should_skip_advisory(0));
    }
    assert!((0..16).all(|_| !fb.should_skip_advisory(0)));
}

#[test]
fn hive_schema_union_widens_before_filtering_hidden_columns() {
    use std::sync::Arc;

    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    use crate::ParquetTableSource;
    use crate::TableSource;
    let root = std::env::temp_dir().join(crate::new_run_id());
    for part in [1, 2] {
        let dir = root.join(format!("p={part}"));
        std::fs::create_dir_all(&dir).unwrap();
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        let mut append = |name: &str, v: ScalarValue| {
            fields.push(Field::new(name, v.data_type(), false));
            columns.push(Arc::new(Vector::new_constant(v, 1)));
        };
        if part == 1 {
            append("id", ScalarValue::Int32(7));
        } else {
            append("id", ScalarValue::Int64(i64::from(i32::MAX) + 1));
            append("extra", ScalarValue::Utf8("added".into()));
        }
        let schema = Arc::new(Schema::new(fields));
        let rows = RowVector::new(schema.clone(), columns).unwrap();
        crate::parquet_writer::write_parquet_file(&dir.join("events.parquet"), &schema, &[rows], 8)
            .unwrap();
    }
    let table = ParquetTableSource::open_locations(
        "events",
        vec![root.display().to_string()],
        Default::default(),
    )
    .unwrap();
    assert_eq!(table.schema().field(0).data_type, DataType::Int64);
    assert_eq!(table.schema().field(1).name, "extra");
    let (morsels, _) = table
        .plan_morsels(
            Some(&[1, 0]),
            &[col("id").eq(lit(ScalarValue::Int64(7)))],
            8,
        )
        .unwrap();
    let rows = morsels
        .iter()
        .flat_map(|m| table.read_morsel(m, 8).unwrap())
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        vec![vec![
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Int64(7)
        ]]
    );
    let (morsels, _) = table
        .plan_morsels(
            Some(&[1]),
            &[col("id").eq(lit(ScalarValue::Int64(i64::from(i32::MAX) + 1)))],
            8,
        )
        .unwrap();
    let rows = morsels
        .iter()
        .flat_map(|m| table.read_morsel(m, 8).unwrap())
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)).collect::<Vec<_>>())
        .collect::<Vec<_>>();
    assert_eq!(rows, vec![vec![ScalarValue::Utf8("added".into())]]);
    let expanded = table
        .files
        .iter()
        .map(|file| crate::glob_hive::ExpandedFile {
            uri: file.key.clone(),
            scan_root: Some(root.to_string_lossy().into()),
        })
        .collect::<Vec<_>>();
    let listed_sizes = table
        .files
        .iter()
        .map(|file| (file.key.clone(), file.file_size))
        .collect();
    let store: Arc<dyn crate::ObjectStore> = Arc::new(crate::SimulatedObjectStore::new(
        crate::SimulatedObjectStoreConfig {
            ttfb_ms: 5.0,
            ttfb_jitter_ms: 0.0,
            ..Default::default()
        },
    ));
    let discovered = super::metadata::load_remote_files(
        &store,
        expanded.iter().map(|file| file.uri.as_str()),
        &listed_sizes,
        &crate::ObjectStoreScanOptions {
            max_prefetch_bytes: 32,
            ..Default::default()
        },
        true,
    )
    .unwrap();
    assert_eq!(
        discovered.iter().map(|file| &file.key).collect::<Vec<_>>(),
        table.files.iter().map(|file| &file.key).collect::<Vec<_>>()
    );
    let metrics = store.metrics().unwrap().snapshot();
    assert_eq!(metrics.max_inflight, 2);
    assert_eq!(metrics.get_requests, 4);
    assert_eq!(
        metrics.bytes_transferred,
        discovered
            .iter()
            .map(|file| file.footer_bytes.as_ref().unwrap().len() as u64)
            .sum::<u64>()
    );
    let keys = expanded
        .iter()
        .cycle()
        .take(6)
        .map(|file| file.uri.clone())
        .collect::<Vec<_>>();
    for (mode, width, expected) in [
        (crate::ObjectStoreScanMode::AsyncPrefetchCoalesced, 3, 3),
        (crate::ObjectStoreScanMode::NaiveSerial, 3, 1),
    ] {
        store.metrics().unwrap().reset();
        let source = ParquetTableSource::open_keys_with_object_store(
            "test",
            keys.clone(),
            store.clone(),
            crate::ObjectStoreScanOptions {
                mode,
                io_concurrency: width,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            source
                .files()
                .iter()
                .map(|file| &file.key)
                .collect::<Vec<_>>(),
            keys.iter().collect::<Vec<_>>()
        );
        assert_eq!(store.metrics().unwrap().snapshot().max_inflight, expected);
        let gets = store.metrics().unwrap().snapshot().get_requests;
        let (morsels, _) = source.plan_morsels(Some(&[0]), &[], 16).unwrap();
        let rows: usize = morsels
            .iter()
            .flat_map(|m| source.read_morsel(m, 16).unwrap())
            .map(|b| b.active_rows())
            .sum();
        assert_eq!(rows as u64, source.total_rows.costing_value());
        assert_eq!(store.metrics().unwrap().snapshot().get_requests, gets);
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn on_disk_bloom_skips_absent_equalities_with_overlapping_bounds() {
    use std::sync::Arc;

    use arrow_array::Int32Array;
    use arrow_array::RecordBatch;
    use arrow_array::Time64NanosecondArray;
    use arrow_schema::DataType as ArrowType;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Schema as ArrowSchema;
    use goose_ir::col;
    use goose_ir::lit;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    use crate::TableSource;

    let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("v", ArrowType::Int32, false),
        ArrowField::new(
            "t",
            ArrowType::Time64(arrow_schema::TimeUnit::Nanosecond),
            false,
        ),
    ]));
    let props = WriterProperties::builder()
        .set_bloom_filter_enabled(true)
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        schema.clone(),
        Some(props),
    )
    .unwrap();
    for values in [[0, 100], [1, 99]] {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(Vec::from(values))),
                Arc::new(Time64NanosecondArray::from(vec![1000, 100_000])),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    let table = crate::ParquetTableSource::open("data", vec![path.clone()]).unwrap();
    // Admission reads only cached footers. Both groups span 50 even though the
    // on-disk Bloom filters will later exclude it in physical scan planning.
    let input = |v| {
        table
            .estimated_scan_input_bytes(Some(&[0]), &[col("v").eq(lit(v))])
            .unwrap()
    };
    assert_eq!(input(101i32), 0);
    let full = table.estimated_scan_input_bytes(Some(&[0]), &[]).unwrap();
    let (ranges, stats) = table.plan_morsels(Some(&[0]), &[], 1).unwrap();
    let completed = ranges
        .iter()
        .map(|m| m.planned_scan_bytes().unwrap())
        .sum::<u64>();
    assert_eq!(completed, stats.bytes_scanned);
    assert_eq!(completed, full);
    // The projection returns time; v is fetched for its predicate. Check both
    // leaves of a self-join independently, including the filter-only column.
    let mut measured = 0;
    let mut estimated = 0;
    for value in [0i32, 100i32] {
        let predicates = [col("v").eq(lit(value))];
        let planned = table
            .estimated_scan_input_bytes(Some(&[0, 1]), &predicates)
            .unwrap();
        let (ranges, _) = table.plan_morsels(Some(&[1]), &predicates, 1).unwrap();
        let actual: u64 = ranges.iter().map(|r| r.planned_scan_bytes().unwrap()).sum();
        assert_eq!(actual, planned);
        measured += actual;
        estimated += planned;
    }
    assert_eq!(measured, estimated);
    // Both footers admit 1. Only the second group contains it. The opening
    // Bloom probe saves the first group after the denominator has been frozen.
    let predicates = [col("v").eq(lit(1i32))];
    let before_bloom = table
        .estimated_scan_input_bytes(Some(&[0, 1]), &predicates)
        .unwrap();
    let (ranges, _) = table.plan_morsels(Some(&[1]), &predicates, 1).unwrap();
    let after_bloom: u64 = ranges.iter().map(|r| r.planned_scan_bytes().unwrap()).sum();
    assert_eq!(after_bloom + measured / 2, before_bloom);
    assert!(input(0i32) > 0 && input(0i32) < full);
    assert_eq!(input(50i32), full);
    for (val, groups) in [(50i32, 2usize), (1i32, 1usize)] {
        let (morsels, stats) = table
            .plan_morsels(None, &[col("v").eq(lit(val))], 100)
            .unwrap();
        assert_eq!(stats.pruned_row_groups, groups);
        assert_eq!(morsels.len(), 2 - groups);
    }
    let remote =
        crate::ParquetTableSource::from_bytes("object", std::fs::read(&path).unwrap().into())
            .unwrap();
    let predicate = goose_ir::Expr::InList {
        expr: Box::new(col("v")),
        list: vec![lit(50_i32), lit(51_i32)],
        negated: false,
    };
    let (morsels, stats) = remote.plan_morsels(None, &[predicate], 100).unwrap();
    assert!(morsels.is_empty());
    assert_eq!(stats.pruned_row_groups, 2);
    for table in [&table, &remote] {
        for predicate in [
            col("t").eq(lit(1_i64)),
            goose_ir::Expr::InList {
                expr: Box::new(col("t")),
                list: vec![lit(1_i64), lit(8_i64)],
                negated: false,
            },
        ] {
            let (morsels, _) = table.plan_morsels(Some(&[1]), &[predicate], 100).unwrap();
            let actual = morsels
                .iter()
                .flat_map(|m| table.read_morsel(m, 100).unwrap())
                .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)).collect::<Vec<_>>())
                .collect::<Vec<_>>();
            assert_eq!(actual, vec![vec![ScalarValue::Int64(1)]; 2]);
        }
    }
    std::fs::remove_file(path).unwrap();
}

#[test]
fn on_disk_bloom_bails_out_on_unproductive_column_and_keeps_productive_column() {
    use std::sync::Arc;

    use arrow_array::Int32Array;
    use arrow_array::RecordBatch;
    use arrow_array::StringArray;
    use arrow_schema::DataType as ArrowType;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Schema as ArrowSchema;
    use goose_ir::col;
    use goose_ir::lit;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    use super::bloom;
    use crate::parquet_decoder::EarlyPredicate;
    use crate::TableSource;

    const GROUPS: usize = 32;
    let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("mode", ArrowType::Utf8, false),
        ArrowField::new("key", ArrowType::Int32, false),
    ]));
    let props = WriterProperties::builder()
        .set_bloom_filter_enabled(true)
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        schema.clone(),
        Some(props),
    )
    .unwrap();
    for rg in 0..GROUPS {
        // Every row group contains both "MAIL" and "SHIP" (low-cardinality),
        // and spans [0, 100] on `key` so zone maps never prune `key = 42`,
        // while only row group 0 actually contains 42.
        let keys = if rg == 0 {
            vec![0, 42, 100]
        } else {
            vec![0, 50, 100]
        };
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["MAIL", "SHIP", "TRUCK"])),
                Arc::new(Int32Array::from(keys)),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();

    let table = crate::ParquetTableSource::open("data", vec![path.clone()]).unwrap();
    let cf = &table.files[0];

    // 1. Unproductive low-cardinality column bails out after ADAPTIVE_BAILOUT_PROBES reads.
    let low_card = vec![(
        0usize,
        vec![EarlyPredicate::InSet(vec![
            ScalarValue::Utf8("MAIL".into()),
            ScalarValue::Utf8("SHIP".into()),
        ])],
    )];
    let mut state = bloom::BloomProbeState::default();
    let mut excluded = 0usize;
    for rg in 0..GROUPS {
        if bloom::excludes(cf, rg, &low_card, None, Default::default(), &mut state).unwrap() {
            excluded += 1;
        }
    }
    assert_eq!(excluded, 0);
    assert_eq!(state.probes(0), bloom::ADAPTIVE_BAILOUT_PROBES);
    assert_eq!(state.pruned(0), 0);

    // 2. Productive selective column keeps probing across all 32 row groups.
    let high_card = vec![(
        1usize,
        vec![EarlyPredicate::Cmp {
            op: goose_ir::BinaryOp::Eq,
            lit: ScalarValue::Int32(42),
        }],
    )];
    let mut state = bloom::BloomProbeState::default();
    let mut excluded = 0usize;
    for rg in 0..GROUPS {
        if bloom::excludes(cf, rg, &high_card, None, Default::default(), &mut state).unwrap() {
            excluded += 1;
        }
    }
    assert_eq!(excluded, GROUPS - 1);
    assert_eq!(state.probes(1), GROUPS);
    assert_eq!(state.pruned(1), GROUPS - 1);

    // 3. Combined predicate disables only the unproductive column while pruning all absent RGs.
    let combined = vec![low_card[0].clone(), high_card[0].clone()];
    let mut state = bloom::BloomProbeState::default();
    let mut excluded = 0usize;
    for rg in 0..GROUPS {
        if bloom::excludes(cf, rg, &combined, None, Default::default(), &mut state).unwrap() {
            excluded += 1;
        }
    }
    assert_eq!(excluded, GROUPS - 1);
    assert_eq!(state.probes(0), bloom::ADAPTIVE_BAILOUT_PROBES);
    assert_eq!(state.probes(1), GROUPS);
    assert_eq!(state.pruned(1), GROUPS - 1);

    // End-to-end plan_morsels matches exact surviving row groups.
    let (morsels, stats) = table
        .plan_morsels(
            None,
            &[col("mode").eq(lit("MAIL")), col("key").eq(lit(42i32))],
            100,
        )
        .unwrap();
    assert_eq!(stats.pruned_row_groups, GROUPS - 1);
    assert_eq!(morsels.len(), 1);

    std::fs::remove_file(path).unwrap();
}

#[test]
fn integer_membership_prunes_metadata_gaps_only_with_a_complete_key_set() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;

    use crate::stats::can_prune_with_filters;
    let sparse = [i64::MIN, -10, -10, i64::MAX];
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let one = |n| [Some(ColumnStats::exact(ScalarValue::Int64(n)))];
    let metadata = |f: &RuntimeFilter| vec![f.to_zone_map_expr_for_schema(&schema)];
    let keys = RuntimeFilter::from_i64_keys("k", &sparse);
    let expr = metadata(&keys);
    assert!(can_prune_with_filters(&expr, &schema, &one(10)));
    assert!(!can_prune_with_filters(&expr, &schema, &[None]));
    for n in sparse {
        assert!(!can_prune_with_filters(&expr, &schema, &one(n)));
    }
    let bloom = RuntimeFilter::from_i64_range("k", i64::MIN, i64::MAX, 0.1)
        .with_integer_bloom(sparse.into_iter(), sparse.len())
        .unwrap();
    assert!(!can_prune_with_filters(
        &metadata(&bloom),
        &schema,
        &one(10)
    ));
    assert_eq!(
        keys.allocated_bytes(),
        bloom.allocated_bytes() + sparse.len() * 8
    );
    assert!(!keys.is_exact());
}

#[test]
fn bounded_sparse_domains_reject_only_complete_signed_intervals() {
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::Schema;

    use super::filter::SparseRowGroups;

    let mut keys: Vec<_> = (-70..70).map(|n| n * 1_000_000_i64).collect();
    keys.extend([i64::MIN, i64::MAX, i64::MIN]);
    let range = || RuntimeFilter::from_i64_range("k", i64::MIN, i64::MAX, 0.01);
    let bytes = keys.len() * size_of::<i64>();
    assert_eq!(
        goose_vector::BloomFilter::metadata_key_bytes(keys.len(), keys.len()),
        bytes
    );
    assert_eq!(
        goose_vector::BloomFilter::metadata_key_bytes(20_000, 20_000),
        0
    );
    assert_eq!(goose_vector::BloomFilter::metadata_key_bytes(900, 3), 0);
    let build = |max| {
        range()
            .with_integer_bloom_budget(keys.iter().copied(), keys.len(), max)
            .unwrap()
    };
    let filter = build(bytes);
    let fallback = build(bytes - 1);
    assert_eq!(filter.allocated_bytes() - fallback.allocated_bytes(), bytes);
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    assert!(!matches!(
        filter.to_zone_map_expr_for_schema(&schema),
        Expr::InList { .. }
    ));
    let pruner = SparseRowGroups::new(&schema, std::slice::from_ref(&filter));
    let without = SparseRowGroups::new(&schema, std::slice::from_ref(&fallback));
    let stats = |min, max| {
        [Some(ColumnStats {
            min,
            max,
            null_count: None,
        })]
    };
    let interval = |lo, hi| stats(Some(ScalarValue::Int64(lo)), Some(ScalarValue::Int64(hi)));
    assert!(pruner.excludes(&interval(-999_999, -1)));
    assert!(!without.excludes(&interval(-999_999, -1)));
    for key in keys {
        assert!(!pruner.excludes(&interval(key, key)));
    }
    assert!(!pruner.excludes(&interval(2, 1)));
    assert!(!pruner.excludes(&[None]));
    assert!(!pruner.excludes(&stats(Some(ScalarValue::Int64(1)), None)));
    assert!(!pruner.excludes(&stats(None, Some(ScalarValue::Int64(1)))));
    assert!(!pruner.excludes(&stats(
        Some(ScalarValue::Date32(1)),
        Some(ScalarValue::Date32(2))
    )));
    assert!(filter.sorted_integer_keys(&DataType::Date32).is_none());
    assert!(filter
        .with_logical_type(DataType::Date32)
        .sorted_integer_keys(&DataType::Int64)
        .is_none());
}

#[test]
fn sparse_integer_domain_prunes_parquet_row_groups_without_expanding_literals() {
    use std::sync::Arc;

    use arrow_array::Int32Array;
    use arrow_array::RecordBatch;
    use arrow_schema::DataType as ArrowType;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Schema as ArrowSchema;
    use parquet::arrow::ArrowWriter;

    use crate::ParquetTableSource;
    use crate::TableSource;

    let root = std::env::temp_dir().join(crate::new_run_id());
    let dir = root.join("part=one");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("test.parquet");
    let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "k",
        ArrowType::Int32,
        true,
    )]));
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&path).unwrap(), schema.clone(), None).unwrap();
    for values in [
        [None, Some(-20_000)],
        [Some(2), Some(8000)],
        [Some(10_000), None],
    ] {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(Vec::from(values)))],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    let keys: Vec<_> = (-90..90).map(|k| k * 10_000).collect();
    let filter = RuntimeFilter::from_i32_range("k", keys[0], *keys.last().unwrap(), 0.01)
        .with_integer_bloom_budget(
            keys.iter().copied().map(i64::from),
            keys.len(),
            goose_vector::BloomFilter::metadata_key_bytes(keys.len(), keys.len()),
        )
        .unwrap();
    let plain =
        ParquetTableSource::from_bytes("plain", std::fs::read(path).unwrap().into()).unwrap();
    let stage_count = |rg, filter| {
        let meta = &plain.files[0].metadata;
        super::filter::collect_early_stages(
            &[],
            plain.schema(),
            meta.row_group(rg),
            Some(meta.file_metadata()),
            &[],
            &[filter],
        )
        .len()
    };
    let k = goose_ir::col("k");
    // The middle group contains [2, 8000]; the other groups include NULL.
    assert_eq!(stage_count(1, k.clone().gte(goose_ir::lit(2_i32))), 0);
    assert_eq!(stage_count(1, k.clone().gt(goose_ir::lit(2_i32))), 1);
    assert_eq!(stage_count(0, k.clone().lt(goose_ir::lit(0_i32))), 1);
    assert_eq!(stage_count(1, goose_ir::is_not_null(k.clone())), 0);
    assert_eq!(stage_count(2, goose_ir::is_not_null(k)), 1);
    let hive = ParquetTableSource::open_locations(
        "hive",
        vec![root.display().to_string()],
        Default::default(),
    )
    .unwrap();
    for table in [plain, hive] {
        let (morsels, stats) = table
            .plan_morsels_for_drivers(Some(&[0]), &[], std::slice::from_ref(&filter), 1024, 1)
            .unwrap();
        assert_eq!((stats.total_row_groups, stats.pruned_row_groups), (3, 1));
        let rows: Vec<_> = morsels
            .iter()
            .flat_map(|m| table.read_morsel(m, 128).unwrap())
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)).collect::<Vec<_>>())
            .collect();
        assert_eq!(
            rows,
            vec![
                vec![ScalarValue::Int32(-20_000)],
                vec![ScalarValue::Int32(10_000)]
            ]
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn overlapping_row_groups_keep_a_point_and_a_separate_ceiling() {
    use parquet::data_type::Int32Type;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    use crate::ParquetTableSource;
    use crate::TableSource;

    let source = |groups: [[i32; 4]; 3]| {
        let schema = parse_message_type("message data { REQUIRED INT32 k; }").unwrap();
        let mut writer =
            SerializedFileWriter::new(Vec::new(), std::sync::Arc::new(schema), Default::default())
                .unwrap();
        for values in groups {
            let mut group = writer.next_row_group().unwrap();
            let mut col = group.next_column().unwrap().unwrap();
            col.typed::<Int32Type>()
                .write_batch_with_statistics(
                    &values,
                    None,
                    None,
                    Some(&values[0]),
                    Some(&values[3]),
                    Some(2),
                )
                .unwrap();
            col.close().unwrap();
            group.close().unwrap();
        }
        ParquetTableSource::from_bytes("data", writer.into_inner().unwrap().into()).unwrap()
    };
    // Sorted sparse keys: two groups share only a boundary, then a gap.
    let touching = source([[1, 1, 3, 3], [3, 3, 9, 9], [12, 12, 15, 15]]);
    let estimate = touching.distinct_estimate("k").unwrap();
    assert_eq!(estimate.point(), Some(5));
    assert_eq!(estimate.upper_bound(), Some(6));
    let source = source([[1, 1, 3, 3], [1, 1, 3, 3], [10, 10, 12, 12]]);
    let ndv = source.distinct_estimate("k").unwrap();
    assert_eq!(ndv.upper_bound(), Some(6));
    assert!((2..6).contains(&ndv.costing_value()));
    for (value, expected) in [(1, 4.0), (10, 2.0), (8, 0.0)] {
        assert_eq!(
            source.estimated_equality_rows("k", &ScalarValue::Int32(value)),
            Some(expected)
        );
    }
}

#[test]
fn parquet_distinct_counts_require_evidence_for_every_non_null_group() {
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use arrow_array::Float64Array;
    use arrow_array::Int32Array;
    use arrow_array::RecordBatch;
    use arrow_array::StringArray;
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use parquet::arrow::ArrowWriter;

    use crate::ParquetTableSource;
    use crate::TableSource;

    let schema = Arc::new(Schema::new(vec![
        Field::new("variable", DataType::Utf8, true),
        Field::new("constant", DataType::Utf8, true),
        Field::new("missing", DataType::Utf8, true),
        Field::new("bounded", DataType::Int32, true),
        Field::new("sparse", DataType::UInt64, false),
        Field::new("floats", DataType::Float64, false),
        Field::new("code", DataType::Utf8, true),
    ]));
    let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), None).unwrap();
    for strings in [vec!["A", "A", "A"], vec!["A", "A long value", "R"]] {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(strings)),
            Arc::new(StringArray::from(vec![Some("R"), None, Some("R")])),
            Arc::new(StringArray::from(vec![None::<&str>; 3])),
            Arc::new(Int32Array::from(vec![Some(40), None, Some(42)])),
            Arc::new(arrow_array::UInt64Array::from(vec![0, 0, u64::MAX])),
            Arc::new(Float64Array::from(vec![1.0, f64::NAN, 1.0])),
            Arc::new(StringArray::from(vec![
                Some("zone-A"),
                None,
                Some("zone-C"),
            ])),
        ];
        writer
            .write(&RecordBatch::try_new(schema.clone(), columns).unwrap())
            .unwrap();
        writer.flush().unwrap();
    }
    let table =
        ParquetTableSource::from_bytes("data", writer.into_inner().unwrap().into()).unwrap();
    assert_eq!(table.estimated_distinct_count("variable"), None);
    assert_eq!(table.estimated_distinct_count("constant"), Some(2));
    assert_eq!(table.estimated_distinct_count("missing"), Some(1));
    assert_eq!(table.estimated_distinct_count("bounded"), Some(4));
    assert_eq!(table.estimated_distinct_count("sparse"), Some(6));
    assert_eq!(table.estimated_distinct_count("floats"), None);
    assert_eq!(table.estimated_distinct_count("code"), Some(4));
    for (key, expected) in [
        ("constant", 1),
        ("missing", 0),
        ("bounded", 3),
        ("sparse", 6),
    ] {
        assert_eq!(
            table
                .equi_join_distinct_estimate(key)
                .unwrap()
                .costing_value(),
            expected
        );
    }
    let text = |value: &str| ScalarValue::Utf8(value.into());
    assert_eq!(
        table.estimated_equality_rows("constant", &text("R")),
        Some(4.0)
    );
    assert_eq!(
        table.estimated_equality_rows("constant", &text("A")),
        Some(0.0)
    );
    assert_eq!(
        table.estimated_equality_rows("missing", &text("A")),
        Some(0.0)
    );
    assert_eq!(table.estimated_equality_rows("variable", &text("A")), None);
    assert_eq!(table.row_count_upper_bound(), Some(6));
}

#[test]
fn parquet_wrapping_row_groups_use_witnessed_endpoints_without_inflating_repeats() {
    use std::sync::Arc;

    use goose_ir::stats::Estimate;
    use goose_ir::stats::Provenance;
    use parquet::file::metadata::ColumnChunkMetaData;
    use parquet::file::metadata::FileMetaData;
    use parquet::file::metadata::ParquetMetaData;
    use parquet::file::metadata::RowGroupMetaData;
    use parquet::file::statistics::Statistics;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    use crate::TableSource;

    let build_source = |parquet_schema: &str, col_stats: Vec<(i64, Statistics)>| {
        let ty = parse_message_type(parquet_schema).unwrap();
        let desc = Arc::new(SchemaDescriptor::new(Arc::new(ty)));
        let mut total_rows = 0i64;
        let row_groups: Vec<RowGroupMetaData> = col_stats
            .into_iter()
            .map(|(rows, stats)| {
                total_rows += rows;
                let col = ColumnChunkMetaData::builder(desc.column(0))
                    .set_num_values(rows)
                    .set_statistics(stats)
                    .build()
                    .unwrap();
                RowGroupMetaData::builder(desc.clone())
                    .set_num_rows(rows)
                    .set_column_metadata(vec![col])
                    .build()
                    .unwrap()
            })
            .collect();
        let col_order =
            parquet::basic::ColumnOrder::TYPE_DEFINED_ORDER(desc.column(0).sort_order());
        let file_meta = FileMetaData::new(2, total_rows, None, None, desc, Some(vec![col_order]));
        let metadata = Arc::new(ParquetMetaData::new(file_meta, row_groups));
        let cached = super::metadata::build_cached_parquet_file(
            std::path::PathBuf::from("synthetic.parquet"),
            "synthetic.parquet".to_string(),
            None,
            None,
            metadata,
            None,
            None,
            0,
        )
        .unwrap();
        let schema = cached.file_schema.clone();
        let total = cached.total_rows;
        super::ParquetTableSource {
            name: "synthetic".to_string(),
            paths: vec![],
            keys: vec!["synthetic.parquet".to_string()],
            column_estimates: vec![super::ColumnEstimates::default(); schema.len()],
            physical_schema: schema.clone(),
            schema,
            visible_schema: None,
            hive: super::HivePartitionSpec::default(),
            files: vec![cached],
            lazy_files: vec![],
            total_rows: Estimate::Exact {
                value: total,
                source: Provenance::ParquetFooter,
            },
            total_bytes: 0,
            object_store: None,
            object_store_opts: Default::default(),
            storage_credentials: Default::default(),
            pre_pruned_files: 0,
            file_slots: Default::default(),
        }
    };

    // 1. Wrapping integer ranges: 30 row groups, each with distinct_count=3,
    // cycling across 1..=15 so every integer in [1, 15] appears as a row-group
    // min or max endpoint, with zero NULLs. Must prove Exact(15), not Capped(3).
    let mut wrapped = Vec::new();
    for g in 0..30i32 {
        let lo = (g % 15) + 1;
        let hi = ((g + 2) % 15) + 1;
        let (min, max) = if lo <= hi { (lo, hi) } else { (hi, lo) };
        wrapped.push((
            100,
            Statistics::int32(Some(min), Some(max), Some(3), Some(0), false),
        ));
    }
    let wrapped_table = build_source("message root { OPTIONAL INT32 k; }", wrapped);
    assert_eq!(
        wrapped_table.equi_join_distinct_estimate("k"),
        Some(Estimate::Exact {
            value: 15,
            source: Provenance::ParquetFooter,
        })
    );
    assert_eq!(
        wrapped_table.distinct_estimate("k"),
        Some(Estimate::Exact {
            value: 15,
            source: Provenance::ParquetFooter,
        })
    );

    // 2. Counterexample: 100 row groups all containing {1, 50, 100} (min=1, max=100,
    // distinct_count=3). Point estimate must stay 3 (not inflated to span=100).
    let repeated: Vec<_> = (0..100)
        .map(|_| {
            (
                100,
                Statistics::int32(Some(1), Some(100), Some(3), Some(0), false),
            )
        })
        .collect();
    let repeated_table = build_source("message root { OPTIONAL INT32 k; }", repeated);
    assert_eq!(
        repeated_table.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 3,
            point_source: Provenance::Distribution,
            limit: 100,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 3. Partial disjoint intervals + non-dense superset: 3 disjoint dense row
    // groups ([1,3], [4,6], [7,9], each with distinct_count=3) prove 3+3+3 = 9
    // distinct values via weighted interval scheduling, while the non-dense
    // (1, 15) group does not witness 15 -> stays Capped(9, 15).
    let partial = [(1, 3), (4, 6), (7, 9), (1, 15), (1, 3)]
        .into_iter()
        .map(|(min, max)| {
            (
                100,
                Statistics::int32(Some(min), Some(max), Some(3), Some(0), false),
            )
        })
        .collect();
    let partial_table = build_source("message root { OPTIONAL INT32 k; }", partial);
    assert_eq!(
        partial_table.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 9,
            point_source: Provenance::Distribution,
            limit: 15,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 3b. Partial endpoint witnessing on overlapping dense groups: every pair
    // among [1,4], [2,5], [3,6] overlaps (weighted interval scheduling alone
    // gets 4), while their dense endpoints witness 6 distinct values
    // ({1, 2, 3, 4, 5, 6}) -> lower bound raises point to 6.
    let partial_overlap = [(1, 4), (2, 5), (3, 6), (1, 15)]
        .into_iter()
        .map(|(min, max)| {
            (
                100,
                Statistics::int32(Some(min), Some(max), Some(4), Some(0), false),
            )
        })
        .collect();
    let partial_overlap_table = build_source("message root { OPTIONAL INT32 k; }", partial_overlap);
    assert_eq!(
        partial_overlap_table.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 6,
            point_source: Provenance::Distribution,
            limit: 15,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 3c. Sliding-window overlapping row groups (e.g. `cs_ship_date_sk` when
    // table is sorted by `cs_sold_date_sk`, plus unsorted file order):
    // [1,100], [50,150], [105,205], [160,260], [210,310] each with
    // distinct_count=80. Disjoint chain [1,100], [105,205], [210,310] proves
    // 240 distinct values regardless of row-group order.
    let sliding = [(105, 205), (1, 100), (210, 310), (50, 150), (160, 260)]
        .into_iter()
        .map(|(min, max)| {
            (
                1000,
                Statistics::int32(Some(min), Some(max), Some(80), Some(0), false),
            )
        })
        .collect();
    let sliding_table = build_source("message root { OPTIONAL INT32 k; }", sliding);
    assert_eq!(
        sliding_table.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 240,
            point_source: Provenance::Distribution,
            limit: 310,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 3d. Touching integer boundaries out of order: [20,30], [1,10], [10,20],
    // [10,10] (constant) with distinct_count 8, 8, 8, 1 -> touching chain
    // shares at most 1 value at 10 and 1 at 20 -> 8 + 7 + 7 = 22.
    let touching = [
        (20, 30, 8),
        (1, 10, 8),
        (10, 20, 8),
        (10, 10, 1),
        (1, 30, 8),
    ]
    .into_iter()
    .map(|(min, max, dc)| {
        (
            100,
            Statistics::int32(Some(min), Some(max), Some(dc), Some(0), false),
        )
    })
    .collect();
    let touching_table = build_source("message root { OPTIONAL INT32 k; }", touching);
    assert_eq!(
        touching_table.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 22,
            point_source: Provenance::Distribution,
            limit: 30,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 4. NULL accounting: when all 15 non-null values are witnessed by no-NULL
    // dense groups and another group carries NULLs, non_null is Exact(15) and
    // including_null is Exact(16); when null_count is unknown, non_null is
    // Exact(15) while including_null stays Capped(15, 16).
    let with_proven_null: Vec<_> = (0..15i32)
        .map(|g| {
            let min = g + 1;
            let max = ((g + 1) % 15) + 1;
            let (lo, hi) = if min <= max { (min, max) } else { (max, min) };
            let nulls = if g == 14 { Some(2) } else { Some(0) };
            (
                100,
                Statistics::int32(Some(lo), Some(hi), Some(2), nulls, false),
            )
        })
        .collect();
    let proven_null_table = build_source("message root { OPTIONAL INT32 k; }", with_proven_null);
    assert_eq!(
        proven_null_table.equi_join_distinct_estimate("k"),
        Some(Estimate::Exact {
            value: 15,
            source: Provenance::ParquetFooter,
        })
    );
    assert_eq!(
        proven_null_table.distinct_estimate("k"),
        Some(Estimate::Exact {
            value: 16,
            source: Provenance::ParquetFooter,
        })
    );

    let with_unknown_null: Vec<_> = (0..15i32)
        .map(|g| {
            let min = g + 1;
            let max = ((g + 1) % 15) + 1;
            let (lo, hi) = if min <= max { (min, max) } else { (max, min) };
            let nulls = if g == 14 { None } else { Some(0) };
            (
                100,
                Statistics::int32(Some(lo), Some(hi), Some(2), nulls, false),
            )
        })
        .collect();
    let unknown_null_table = build_source("message root { OPTIONAL INT32 k; }", with_unknown_null);
    assert_eq!(
        unknown_null_table.equi_join_distinct_estimate("k"),
        Some(Estimate::Exact {
            value: 15,
            source: Provenance::ParquetFooter,
        })
    );
    assert_eq!(
        unknown_null_table.distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 15,
            point_source: Provenance::Distribution,
            limit: 16,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 4b. Single nullable row group [1, 3, NULL, 1] where the writer included
    // NULL in distinct_count=3 (matching span=3). Must NOT report Exact(3):
    // proven_lower stays 2 (< limit 3), so both estimates stay Capped.
    let nullable_dense_trap = build_source(
        "message root { OPTIONAL INT32 k; }",
        vec![(
            4,
            Statistics::int32(Some(1), Some(3), Some(3), Some(1), false),
        )],
    );
    assert_eq!(
        nullable_dense_trap.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 3,
            point_source: Provenance::Distribution,
            limit: 3,
            limit_source: Provenance::ParquetFooter,
        })
    );
    assert_eq!(
        nullable_dense_trap.distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 4,
            point_source: Provenance::Distribution,
            limit: 4,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 4c. Sorted nullable multi-row-group column ([1,2], [2,3], ..., [100,101],
    // each with distinct_count=2 and null_count=1): per-group NULL subtraction
    // must only guard Exact promotion, never subtract 1 per row group from the
    // costing point sum (which would collapse 101 down to 1).
    let sorted_nullable: Vec<_> = (1..=100i32)
        .map(|g| {
            (
                100,
                Statistics::int32(Some(g), Some(g + 1), Some(2), Some(1), false),
            )
        })
        .collect();
    let sorted_nullable_table = build_source("message root { OPTIONAL INT32 k; }", sorted_nullable);
    assert_eq!(
        sorted_nullable_table.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 101,
            point_source: Provenance::Distribution,
            limit: 101,
            limit_source: Provenance::ParquetFooter,
        })
    );
    assert_eq!(
        sorted_nullable_table.distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 102,
            point_source: Provenance::Distribution,
            limit: 102,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 5. Inexact integer bounds counterexample: two row groups both containing
    // only {2, 3} (distinct_count=2) with valid non-exact bounds [1, 3] and
    // [2, 4]. Because parquet-rs drops explicit exact=false on INT32/INT64,
    // non-dense groups must NOT witness their endpoints -> stay Capped(2, 4).
    let inexact_ints = vec![
        (
            100,
            Statistics::int32(Some(1), Some(3), Some(2), Some(0), false),
        ),
        (
            100,
            Statistics::int32(Some(2), Some(4), Some(2), Some(0), false),
        ),
    ];
    let inexact_ints_table = build_source("message root { OPTIONAL INT32 k; }", inexact_ints);
    assert_eq!(
        inexact_ints_table.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 2,
            point_source: Provenance::Distribution,
            limit: 4,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 6. Truncated byte-array bounds (is_min_value_exact = false, is_max_value_exact = false)
    // must NOT be counted as witnessed distinct values, while exact byte-array
    // bounds do witness their endpoints. Use mutually overlapping ranges so
    // disjoint interval scheduling alone yields 2.
    use parquet::data_type::ByteArray;
    use parquet::data_type::FixedLenByteArray;
    use parquet::file::statistics::ValueStatistics;
    let build_byte_array_table = |ranges: &[(&str, &str)], exact: bool| {
        let groups: Vec<_> = ranges
            .iter()
            .map(|&(lo, hi)| {
                (
                    100,
                    Statistics::ByteArray(
                        ValueStatistics::new(
                            Some(ByteArray::from(lo)),
                            Some(ByteArray::from(hi)),
                            Some(2),
                            Some(0),
                            false,
                        )
                        .with_min_is_exact(exact)
                        .with_max_is_exact(exact),
                    ),
                )
            })
            .collect();
        build_source("message root { OPTIONAL BINARY s (UTF8); }", groups)
    };
    let overlap_str_ranges = [
        ("k1a", "k2z"),
        ("k1b", "k3a"),
        ("k2a", "k3z"),
        ("k1a", "k2z"),
    ];
    let truncated_table = build_byte_array_table(&overlap_str_ranges, false);
    assert_eq!(
        truncated_table.column_stats("s").and_then(|c| c.min_value),
        Some(goose_ir::ScalarValue::Utf8("k1a".to_string()))
    );
    assert_eq!(
        truncated_table.equi_join_distinct_estimate("s"),
        Some(Estimate::Capped {
            point: 2,
            point_source: Provenance::Distribution,
            limit: 8,
            limit_source: Provenance::ParquetFooter,
        })
    );
    let exact_str_table = build_byte_array_table(&overlap_str_ranges, true);
    assert_eq!(
        exact_str_table.equi_join_distinct_estimate("s"),
        Some(Estimate::Capped {
            point: 6,
            point_source: Provenance::Distribution,
            limit: 8,
            limit_source: Provenance::ParquetFooter,
        })
    );
    // 6b. Strictly disjoint truncated byte-array bounds still prove disjointness
    // (`hi_a < lo_b` implies `true_max_a < true_min_b`), whereas touching
    // non-integer bounds (`hi_a == lo_b`) must NOT merge.
    let disjoint_trunc = build_byte_array_table(
        &[
            ("k1a", "k1z"),
            ("k2a", "k2z"),
            ("k3a", "k3z"),
            ("k1a", "k1z"),
        ],
        false,
    );
    assert_eq!(
        disjoint_trunc.equi_join_distinct_estimate("s"),
        Some(Estimate::Capped {
            point: 6,
            point_source: Provenance::Distribution,
            limit: 8,
            limit_source: Provenance::ParquetFooter,
        })
    );
    let touching_trunc = build_byte_array_table(&[("k1a", "k1z"), ("k1z", "k2z")], false);
    assert_eq!(
        touching_trunc.equi_join_distinct_estimate("s"),
        Some(Estimate::Capped {
            point: 2,
            point_source: Provenance::Distribution,
            limit: 4,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 7. FIXED_LEN_BYTE_ARRAY Decimal preserves Thrift exactness flags:
    // non-exact [1, 3] and [2, 4] stay Capped(2, 4), while exact flags prove Exact(4).
    let flba_dec = |n: i32| FixedLenByteArray::from(n.to_be_bytes().to_vec());
    let build_flba_decimal = |exact: bool| {
        let groups = vec![
            (
                100,
                Statistics::FixedLenByteArray(
                    ValueStatistics::new(
                        Some(flba_dec(1)),
                        Some(flba_dec(3)),
                        Some(2),
                        Some(0),
                        false,
                    )
                    .with_min_is_exact(exact)
                    .with_max_is_exact(exact),
                ),
            ),
            (
                100,
                Statistics::FixedLenByteArray(
                    ValueStatistics::new(
                        Some(flba_dec(2)),
                        Some(flba_dec(4)),
                        Some(2),
                        Some(0),
                        false,
                    )
                    .with_min_is_exact(exact)
                    .with_max_is_exact(exact),
                ),
            ),
        ];
        build_source(
            "message root { OPTIONAL FIXED_LEN_BYTE_ARRAY (4) d (DECIMAL(5, 0)); }",
            groups,
        )
    };
    assert_eq!(
        build_flba_decimal(false).equi_join_distinct_estimate("d"),
        Some(Estimate::Capped {
            point: 2,
            point_source: Provenance::Distribution,
            limit: 4,
            limit_source: Provenance::ParquetFooter,
        })
    );
    assert_eq!(
        build_flba_decimal(true).equi_join_distinct_estimate("d"),
        Some(Estimate::Exact {
            value: 4,
            source: Provenance::ParquetFooter,
        })
    );

    // 8. Lossy physical-to-logical temporal encodings (TIMESTAMP(NANOS) and
    // TIME(NANOS) truncate nanoseconds to microseconds): physical distinct_count
    // can exceed logical distinct count (e.g., physical {0, 1, 1000} -> logical
    // {0, 1}). Keep physical distinct_count as an upper bound, never a logical
    // lower bound or Exact.
    let ts_nanos_table = build_source(
        "message root { OPTIONAL INT64 ts (TIMESTAMP(NANOS, false)); }",
        vec![(
            3,
            Statistics::int64(Some(0), Some(1_000), Some(3), Some(0), false),
        )],
    );
    assert_eq!(
        ts_nanos_table.equi_join_distinct_estimate("ts"),
        Some(Estimate::Upper {
            limit: 3,
            source: Provenance::ParquetFooter,
        })
    );
    let time_nanos_wide = build_source(
        "message root { OPTIONAL INT64 tm (TIME(NANOS, false)); }",
        vec![(
            3,
            Statistics::int64(Some(0), Some(10_000), Some(3), Some(0), false),
        )],
    );
    assert_eq!(
        time_nanos_wide.equi_join_distinct_estimate("tm"),
        Some(Estimate::Upper {
            limit: 3,
            source: Provenance::ParquetFooter,
        })
    );
    let time_nanos_tight = build_source(
        "message root { OPTIONAL INT64 tm (TIME(NANOS, false)); }",
        vec![(
            3,
            Statistics::int64(Some(0), Some(1_000), Some(3), Some(0), false),
        )],
    );
    assert_eq!(
        time_nanos_tight.equi_join_distinct_estimate("tm"),
        Some(Estimate::Upper {
            limit: 2,
            source: Provenance::ParquetFooter,
        })
    );
    // When decoded logical min == max (physical {0, 1} nanos -> logical {0} micros),
    // the logical constant proves Exact(1).
    let ts_nanos_const = build_source(
        "message root { OPTIONAL INT64 ts (TIMESTAMP(NANOS, false)); }",
        vec![(
            2,
            Statistics::int64(Some(0), Some(1), Some(2), Some(0), false),
        )],
    );
    assert_eq!(
        ts_nanos_const.equi_join_distinct_estimate("ts"),
        Some(Estimate::Exact {
            value: 1,
            source: Provenance::ParquetFooter,
        })
    );
}

#[test]
fn weighted_interval_column_ndv_bounds_sliding_windows_and_fallbacks() {
    use std::sync::Arc;

    use goose_ir::stats::Estimate;
    use goose_ir::stats::Provenance;
    use parquet::data_type::ByteArray;
    use parquet::file::metadata::ColumnChunkMetaData;
    use parquet::file::metadata::FileMetaData;
    use parquet::file::metadata::ParquetMetaData;
    use parquet::file::metadata::RowGroupMetaData;
    use parquet::file::statistics::Statistics;
    use parquet::file::statistics::ValueStatistics;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    use crate::TableSource;

    let build_source = |parquet_schema: &str, col_stats: Vec<(i64, Statistics)>| {
        let ty = parse_message_type(parquet_schema).unwrap();
        let desc = Arc::new(SchemaDescriptor::new(Arc::new(ty)));
        let mut total_rows = 0i64;
        let row_groups: Vec<RowGroupMetaData> = col_stats
            .into_iter()
            .map(|(rows, stats)| {
                total_rows += rows;
                let col = ColumnChunkMetaData::builder(desc.column(0))
                    .set_num_values(rows)
                    .set_statistics(stats)
                    .build()
                    .unwrap();
                RowGroupMetaData::builder(desc.clone())
                    .set_num_rows(rows)
                    .set_column_metadata(vec![col])
                    .build()
                    .unwrap()
            })
            .collect();
        let col_order =
            parquet::basic::ColumnOrder::TYPE_DEFINED_ORDER(desc.column(0).sort_order());
        let file_meta = FileMetaData::new(2, total_rows, None, None, desc, Some(vec![col_order]));
        let metadata = Arc::new(ParquetMetaData::new(file_meta, row_groups));
        let cached = super::metadata::build_cached_parquet_file(
            std::path::PathBuf::from("synthetic.parquet"),
            "synthetic.parquet".to_string(),
            None,
            None,
            metadata,
            None,
            None,
            0,
        )
        .unwrap();
        let schema = cached.file_schema.clone();
        let total = cached.total_rows;
        super::ParquetTableSource {
            name: "synthetic".to_string(),
            paths: vec![],
            keys: vec!["synthetic.parquet".to_string()],
            column_estimates: vec![super::ColumnEstimates::default(); schema.len()],
            physical_schema: schema.clone(),
            schema,
            visible_schema: None,
            hive: super::HivePartitionSpec::default(),
            files: vec![cached],
            lazy_files: vec![],
            total_rows: Estimate::Exact {
                value: total,
                source: Provenance::ParquetFooter,
            },
            total_bytes: 0,
            object_store: None,
            object_store_opts: Default::default(),
            storage_credentials: Default::default(),
            pre_pruned_files: 0,
            file_slots: Default::default(),
        }
    };

    // 1. Fully disjoint integer ranges -> exact sum of per-group distinct counts.
    let disjoint = build_source(
        "message root { OPTIONAL INT32 k; }",
        vec![
            (
                100,
                Statistics::int32(Some(40), Some(50), Some(7), Some(0), false),
            ),
            (
                100,
                Statistics::int32(Some(1), Some(10), Some(5), Some(0), false),
            ),
            (
                100,
                Statistics::int32(Some(20), Some(30), Some(6), Some(0), false),
            ),
        ],
    );
    assert_eq!(
        disjoint.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 18,
            point_source: Provenance::Distribution,
            limit: 18,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 2. Integer chain touching at boundaries: [1,10], [10,20], [20,30] (w=8 each)
    // shares at most 1 value at each boundary -> 8 + 8 + 8 - 2 = 22.
    let touching_int = build_source(
        "message root { OPTIONAL INT32 k; }",
        vec![
            (
                100,
                Statistics::int32(Some(20), Some(30), Some(8), Some(0), false),
            ),
            (
                100,
                Statistics::int32(Some(1), Some(10), Some(8), Some(0), false),
            ),
            (
                100,
                Statistics::int32(Some(10), Some(20), Some(8), Some(0), false),
            ),
        ],
    );
    assert_eq!(
        touching_int.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 22,
            point_source: Provenance::Distribution,
            limit: 24,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 3. Repeated single-value groups at the same point ([5,5] x 3) -> Exact(1),
    // and alongside a broader interval [1,10] (w=4) never double-counts 5 -> 4.
    let same_point = build_source(
        "message root { OPTIONAL INT32 k; }",
        vec![
            (
                50,
                Statistics::int32(Some(5), Some(5), Some(1), Some(0), false),
            ),
            (
                50,
                Statistics::int32(Some(5), Some(5), Some(1), Some(0), false),
            ),
            (
                50,
                Statistics::int32(Some(5), Some(5), Some(1), Some(0), false),
            ),
        ],
    );
    assert_eq!(
        same_point.equi_join_distinct_estimate("k"),
        Some(Estimate::Exact {
            value: 1,
            source: Provenance::ParquetFooter,
        })
    );
    let same_point_with_range = build_source(
        "message root { OPTIONAL INT32 k; }",
        vec![
            (
                50,
                Statistics::int32(Some(1), Some(10), Some(4), Some(0), false),
            ),
            (
                50,
                Statistics::int32(Some(5), Some(5), Some(1), Some(0), false),
            ),
            (
                50,
                Statistics::int32(Some(5), Some(5), Some(1), Some(0), false),
            ),
            (
                50,
                Statistics::int32(Some(5), Some(5), Some(1), Some(0), false),
            ),
        ],
    );
    assert_eq!(
        same_point_with_range.equi_join_distinct_estimate("k"),
        Some(Estimate::Capped {
            point: 4,
            point_source: Provenance::Distribution,
            limit: 7,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 4. Sliding windows like `cs_ship_date_sk`: 5 overlapping row groups with
    // w=90 each; optimal strictly disjoint chain [1,120], [121,240], [241,360]
    // yields 90 * 3 = 270 (limit = min(span=360, distinct_sum=450) = 360).
    let sliding_ship_date = build_source(
        "message root { OPTIONAL INT32 cs_ship_date_sk; }",
        [(121, 240), (1, 120), (241, 360), (60, 180), (180, 300)]
            .into_iter()
            .map(|(lo, hi)| {
                (
                    1000,
                    Statistics::int32(Some(lo), Some(hi), Some(90), Some(0), false),
                )
            })
            .collect(),
    );
    assert_eq!(
        sliding_ship_date.equi_join_distinct_estimate("cs_ship_date_sk"),
        Some(Estimate::Capped {
            point: 270,
            point_source: Provenance::Distribution,
            limit: 360,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 5. Touching Date32 ranges follow `integer()` (-1 at each shared boundary),
    // while touching Utf8 ranges do NOT take the -1 path (truncated bounds may
    // overlap on multiple strings sharing the prefix).
    let touching_dates = build_source(
        "message root { OPTIONAL INT32 d (DATE); }",
        vec![
            (
                100,
                Statistics::int32(Some(1), Some(10), Some(8), Some(0), false),
            ),
            (
                100,
                Statistics::int32(Some(10), Some(20), Some(8), Some(0), false),
            ),
            (
                100,
                Statistics::int32(Some(20), Some(30), Some(8), Some(0), false),
            ),
        ],
    );
    assert_eq!(
        touching_dates.equi_join_distinct_estimate("d"),
        Some(Estimate::Capped {
            point: 22,
            point_source: Provenance::Distribution,
            limit: 24,
            limit_source: Provenance::ParquetFooter,
        })
    );
    let make_utf8 = |ranges: &[(&str, &str)]| {
        build_source(
            "message root { OPTIONAL BINARY s (UTF8); }",
            ranges
                .iter()
                .map(|&(lo, hi)| {
                    (
                        100,
                        Statistics::ByteArray(
                            ValueStatistics::new(
                                Some(ByteArray::from(lo)),
                                Some(ByteArray::from(hi)),
                                Some(4),
                                Some(0),
                                false,
                            )
                            .with_min_is_exact(false)
                            .with_max_is_exact(false),
                        ),
                    )
                })
                .collect(),
        )
    };
    assert_eq!(
        make_utf8(&[("a1", "a9"), ("a9", "b9")]).equi_join_distinct_estimate("s"),
        Some(Estimate::Capped {
            point: 4,
            point_source: Provenance::Distribution,
            limit: 8,
            limit_source: Provenance::ParquetFooter,
        })
    );
    assert_eq!(
        make_utf8(&[("a1", "a9"), ("b1", "b9")]).equi_join_distinct_estimate("s"),
        Some(Estimate::Capped {
            point: 8,
            point_source: Provenance::Distribution,
            limit: 8,
            limit_source: Provenance::ParquetFooter,
        })
    );

    // 6. Fallbacks: missing `distinct_count` on any row group leaves only the
    // Upper ceiling; float columns never run interval scheduling.
    let missing_dc = build_source(
        "message root { OPTIONAL INT32 k; }",
        vec![
            (
                100,
                Statistics::int32(Some(1), Some(10), Some(5), Some(0), false),
            ),
            (
                100,
                Statistics::int32(Some(20), Some(30), None, Some(0), false),
            ),
            (
                100,
                Statistics::int32(Some(40), Some(50), Some(5), Some(0), false),
            ),
        ],
    );
    assert_eq!(
        missing_dc.equi_join_distinct_estimate("k"),
        Some(Estimate::Upper {
            limit: 50,
            source: Provenance::ParquetFooter,
        })
    );
    let float_col = build_source(
        "message root { OPTIONAL DOUBLE x; }",
        vec![
            (
                100,
                Statistics::double(Some(1.0), Some(10.0), Some(5), Some(0), false),
            ),
            (
                100,
                Statistics::double(Some(20.0), Some(30.0), Some(6), Some(0), false),
            ),
        ],
    );
    assert_eq!(
        float_col.equi_join_distinct_estimate("x"),
        Some(Estimate::Upper {
            limit: 11,
            source: Provenance::ParquetFooter,
        })
    );
}

/// Remote opens use listed lengths and suffix reads to skip size probes, and the scan reads
/// the same rows either way. One object's footer fits the prefetched tail; the other does not.
#[test]
fn remote_opens_skip_size_probes_and_read_every_row() {
    use std::collections::HashMap;
    use std::sync::Arc;

    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    use crate::object_store::request_log::Request;
    use crate::object_store::request_log::RequestLogStore;
    use crate::object_store::PARQUET_FOOTER_PREFETCH_BYTES;
    use crate::table_source::TableSource;
    use crate::ObjectStore;

    const ROWS: i64 = 20_000;
    let object = |footer_padding: usize| -> bytes::Bytes {
        let schema =
            Arc::new(parse_message_type("message test { REQUIRED INT64 value; }").unwrap());
        let padding = (footer_padding > 0).then(|| {
            vec![KeyValue::new(
                "padding".to_owned(),
                "p".repeat(footer_padding),
            )]
        });
        let props = WriterProperties::builder()
            .set_key_value_metadata(padding)
            .build();
        let mut writer = SerializedFileWriter::new(Vec::new(), schema, Arc::new(props)).unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<parquet::data_type::Int64Type>()
            .write_batch(&(0..ROWS).collect::<Vec<_>>(), None, None)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
        writer.into_inner().unwrap().into()
    };
    let objects = vec![
        ("memory://small_footer.parquet".to_owned(), object(0)),
        (
            "memory://large_footer.parquet".to_owned(),
            object(100 * 1024),
        ),
    ];
    let listed: HashMap<String, u64> = objects
        .iter()
        .map(|(key, data)| (key.clone(), data.len() as u64))
        .collect();
    let expanded: Vec<_> = objects
        .iter()
        .map(|(key, _)| crate::glob_hive::ExpandedFile {
            uri: key.clone(),
            scan_root: None,
        })
        .collect();
    let footer_requests = |requests: &[Request], key: &str| {
        requests
            .iter()
            .filter(|request| request.key() == key)
            .count()
    };

    for (suffix_reads, listed) in [(false, listed.clone()), (true, HashMap::new())] {
        let log = Arc::new(RequestLogStore::in_memory(objects.clone(), suffix_reads));
        let store: Arc<dyn ObjectStore> = log.clone();
        let table = super::ParquetTableSource::open_expanded(
            "t",
            &expanded,
            &listed,
            Some(Arc::clone(&store)),
            Default::default(),
            Default::default(),
        )
        .unwrap();
        let opened = log.requests();
        let case = format!("suffix {suffix_reads}, listed {}: {opened:?}", listed.len());
        assert!(
            !opened.iter().any(|r| matches!(r, Request::Head(_))),
            "{case}"
        );
        // The large footer needs only the bytes in front of the prefetched tail.
        assert_eq!(footer_requests(&opened, &objects[0].0), 1, "{case}");
        assert_eq!(footer_requests(&opened, &objects[1].0), 2, "{case}");
        assert!(opened.iter().all(|r| match r {
            Request::Suffix(_, max) => *max as u64 == PARQUET_FOOTER_PREFETCH_BYTES,
            _ => true,
        }));

        log.clear();
        let (morsels, _) = table.plan_morsels(None, &[], 4096).unwrap();
        let mut values = Vec::new();
        for morsel in &morsels {
            for batch in table.read_morsel(morsel, 4096).unwrap() {
                let batch = batch.compact();
                values.extend((0..batch.num_rows).map(|row| batch.get_row(row)[0].clone()));
            }
        }
        values.sort_by_key(|value| match value {
            ScalarValue::Int64(v) => *v,
            other => panic!("unexpected {other:?}"),
        });
        let expected: Vec<_> = (0..ROWS)
            .flat_map(|v| [ScalarValue::Int64(v), ScalarValue::Int64(v)])
            .collect();
        assert_eq!(values, expected, "{case}");
        let scanned = log.requests();
        assert!(
            scanned.iter().all(|r| matches!(r, Request::Range(..))),
            "the scan reuses opened footers: {scanned:?}"
        );
    }

    // A deferred open with the length recorded at planning time reads the footer directly.
    let log = Arc::new(RequestLogStore::in_memory(objects.clone(), true));
    let store: Arc<dyn ObjectStore> = log.clone();
    for (key, data) in &objects {
        let file = super::metadata::load_single_parquet_file(
            key,
            Some(&store),
            Some(data.len() as u64),
            None,
            false,
        )
        .unwrap();
        assert_eq!(file.total_rows, ROWS as u64);
        assert_eq!(file.file_size, data.len() as u64);
    }
    let requests = log.requests();
    assert!(
        requests.iter().all(|r| matches!(r, Request::Range(..))),
        "{requests:?}"
    );
    assert_eq!(requests.len(), 3, "{requests:?}");
}

/// Object-store scans of files whose page indexes and column chunks lie outside the
/// footer prefetch. Every request reaches a logged simulated store.
mod object_store_scan {
    use std::ops::Range;
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::Arc;

    use arrow_array::Int32Array;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_array::StringArray;
    use arrow_schema::DataType as ArrowType;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Schema as ArrowSchema;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    use super::super::page_index::ADAPTIVE_BAILOUT_PROBES;
    use super::super::ParquetTableSource;
    use crate::object_store::request_log::Request;
    use crate::object_store::request_log::RequestLogStore;
    use crate::parquet_decoder::EarlyPredicate;
    use crate::table_source::AdaptiveFilterFeedback;
    use crate::table_source::TableSource;
    use crate::ObjectStore;
    use crate::ObjectStoreScanOptions;

    fn write_groups(
        fields: Vec<ArrowField>,
        groups: Vec<Vec<arrow_array::ArrayRef>>,
        props: WriterProperties,
    ) -> PathBuf {
        let path = std::env::temp_dir().join(format!("{}.parquet", crate::new_run_id()));
        let schema = Arc::new(ArrowSchema::new(fields));
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            schema.clone(),
            Some(props),
        )
        .unwrap();
        for columns in groups {
            writer
                .write(&RecordBatch::try_new(schema.clone(), columns).unwrap())
                .unwrap();
            writer.flush().unwrap();
        }
        writer.close().unwrap();
        path
    }

    /// 32-row pages with page statistics, so each row group has a multi-page index.
    fn paged_props() -> WriterProperties {
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(32)
            .set_write_batch_size(32)
            .build()
    }

    fn remote_table(
        path: &Path,
        opts: ObjectStoreScanOptions,
    ) -> (ParquetTableSource, Arc<RequestLogStore>) {
        let mut table = ParquetTableSource::open("t", vec![path.to_path_buf()]).unwrap();
        let sim = crate::SimulatedObjectStore::new(crate::SimulatedObjectStoreConfig {
            ttfb_ms: 0.0,
            ttfb_jitter_ms: 0.0,
            per_stream_mb_s: 0.0,
            total_bandwidth_mb_s: 0.0,
            ..Default::default()
        });
        let log = Arc::new(RequestLogStore::wrapping(Arc::new(sim)));
        for file in &mut table.files {
            // As for an object larger than its footer prefetch.
            file.tail_bytes = None;
        }
        table.object_store = Some(Arc::clone(&log) as Arc<dyn ObjectStore>);
        table.object_store_opts = opts;
        (table, log)
    }

    fn reads(log: &RequestLogStore) -> Vec<Range<u64>> {
        log.requests()
            .into_iter()
            .filter_map(|request| match request {
                Request::Range(_, start, len) => Some(start..start + len as u64),
                _ => None,
            })
            .collect()
    }

    fn overlaps(reads: &[Range<u64>], target: &Range<u64>) -> bool {
        reads
            .iter()
            .any(|read| read.start < target.end && target.start < read.end)
    }

    /// Reads every morsel in order and returns the sorted `id` column (projected first).
    fn read_ids(table: &ParquetTableSource, morsels: &[crate::IoMorsel]) -> Vec<i64> {
        let mut ids = morsels
            .iter()
            .flat_map(|m| table.read_morsel(m, 4096).unwrap())
            .flat_map(|batch| {
                let batch = batch.compact();
                (0..batch.num_rows)
                    .map(|row| match batch.get_row(row)[0] {
                        ScalarValue::Int64(id) => id,
                        ref other => panic!("unexpected {other:?}"),
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        ids
    }

    fn in_list(column: &str, values: &[&str]) -> Expr {
        Expr::InList {
            expr: Box::new(col(column)),
            list: values.iter().map(|v| lit(*v)).collect(),
            negated: false,
        }
    }

    fn between(column: &str, low: i32, high: i32) -> Expr {
        Expr::Between {
            expr: Box::new(col(column)),
            negated: false,
            low: Box::new(lit(low)),
            high: Box::new(lit(high)),
        }
    }

    #[test]
    fn page_index_skips_offset_index_when_column_index_prunes_nothing() {
        const GROUPS: usize = 4;
        const ROWS: usize = 512;
        let groups = (0..GROUPS)
            .map(|rg| -> Vec<arrow_array::ArrayRef> {
                let ids = (0..ROWS).map(|row| (rg * ROWS + row) as i64);
                // Every page holds the whole [0, 49] domain.
                let uniform = (0..ROWS).map(|row| [0, 49, 14, 21, 28, 35, 42, 7][row % 8]);
                vec![
                    Arc::new(Int64Array::from_iter_values(ids)),
                    Arc::new(Int32Array::from_iter_values(uniform)),
                    Arc::new(Int32Array::from_iter_values(0..ROWS as i32)),
                ]
            })
            .collect();
        let path = write_groups(
            vec![
                ArrowField::new("id", ArrowType::Int64, false),
                ArrowField::new("u", ArrowType::Int32, false),
                ArrowField::new("k", ArrowType::Int32, false),
            ],
            groups,
            paged_props(),
        );
        let (table, log) = remote_table(&path, Default::default());
        let cf = &table.files[0];
        let store = table.object_store.clone();
        let plan = |rg: usize, predicates: &[(usize, Vec<EarlyPredicate>)]| {
            cf.plan_pages(
                rg,
                &[0, 1, 2],
                predicates,
                store.as_ref(),
                Default::default(),
                None,
            )
            .unwrap()
        };
        let uniform = [(
            1,
            vec![EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Int32(21),
            }],
        )];
        for rg in 0..GROUPS {
            let column_index = cf
                .metadata
                .row_group(rg)
                .column(1)
                .column_index_range()
                .unwrap();
            log.clear();
            assert!(plan(rg, &uniform).is_none());
            // Only the predicate column's index is read; no offset index is.
            assert_eq!(reads(&log), vec![column_index]);
            log.clear();
            assert!(plan(rg, &uniform).is_none());
            assert!(log.requests().is_empty(), "a repeated plan rereads {rg}");
        }

        let sorted = [(
            2,
            vec![EarlyPredicate::Cmp {
                op: BinaryOp::Lt,
                lit: ScalarValue::Int32(40),
            }],
        )];
        log.clear();
        let pages = plan(0, &sorted).unwrap();
        assert_eq!(pages.rows, vec![0..64]);
        let group = cf.metadata.row_group(0);
        for column in 0..3 {
            let offsets = group.column(column).offset_index_range().unwrap();
            assert!(overlaps(&reads(&log), &offsets), "column {column}");
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn page_index_adaptive_bailout_stops_s3_reads_on_uncorrelated_columns() {
        const GROUPS: usize = 40;
        const ROWS: usize = 256;
        const U: [i32; 8] = [0, 49, 3, 17, 3, 25, 8, 3];
        const Q: [i32; 8] = [1, 50, 12, 30, 15, 40, 18, 5];
        const M: [&str; 8] = [
            "LG BOX", "WRAP JAR", "MED BAG", "SM CASE", "MED BOX", "LG PACK", "MED PKG", "SM BOX",
        ];
        let value = |i: usize| {
            (
                U[i % 8],
                M[(i % 8 + i / 8) % 8],
                Q[(i / 3) % 8],
                (i % ROWS) as i32,
            )
        };
        let groups = (0..GROUPS)
            .map(|rg| -> Vec<arrow_array::ArrayRef> {
                let rows = rg * ROWS..(rg + 1) * ROWS;
                vec![
                    Arc::new(Int64Array::from_iter_values(rows.clone().map(|i| i as i64))),
                    Arc::new(Int32Array::from_iter_values(
                        rows.clone().map(|i| value(i).0),
                    )),
                    Arc::new(StringArray::from_iter_values(
                        rows.clone().map(|i| value(i).1),
                    )),
                    Arc::new(Int32Array::from_iter_values(
                        rows.clone().map(|i| value(i).2),
                    )),
                    Arc::new(Int32Array::from_iter_values(rows.map(|i| value(i).3))),
                ]
            })
            .collect();
        let path = write_groups(
            vec![
                ArrowField::new("id", ArrowType::Int64, false),
                ArrowField::new("u", ArrowType::Int32, false),
                ArrowField::new("m", ArrowType::Utf8, false),
                ArrowField::new("q", ArrowType::Int32, false),
                ArrowField::new("k", ArrowType::Int32, false),
            ],
            groups,
            paged_props(),
        );
        let (table, log) = remote_table(&path, Default::default());
        let filters = [
            col("u").eq(lit(3_i32)),
            in_list("m", &["MED BAG", "MED BOX"]),
            between("q", 10, 20),
            col("k").lt(lit(40_i32)),
        ];
        log.clear();
        let (morsels, stats) = table.plan_morsels(Some(&[0]), &filters, ROWS).unwrap();
        assert_eq!(stats.pruned_row_groups, 0);
        let planning = reads(&log);
        let cf = &table.files[0];
        let probed = |column: usize| {
            (0..GROUPS)
                .filter(|&rg| {
                    let range = cf
                        .metadata
                        .row_group(rg)
                        .column(column)
                        .column_index_range();
                    overlaps(&planning, &range.unwrap())
                })
                .count()
        };
        for uniform in 1..=3 {
            assert_eq!(probed(uniform), ADAPTIVE_BAILOUT_PROBES, "column {uniform}");
        }
        // The position-correlated column keeps pruning pages in every row group.
        assert_eq!(probed(4), GROUPS);

        // Distributed scans plan the same inventory again from the cached indexes.
        log.clear();
        let (replanned, _) = table.plan_morsels(Some(&[0]), &filters, ROWS).unwrap();
        assert!(log.requests().is_empty(), "{:?}", log.requests());
        assert_eq!(replanned.len(), morsels.len());

        let expected = (0..GROUPS * ROWS)
            .filter(|&i| {
                let (u, m, q, k) = value(i);
                u == 3 && ["MED BAG", "MED BOX"].contains(&m) && (10..=20).contains(&q) && k < 40
            })
            .map(|i| i as i64)
            .collect::<Vec<_>>();
        assert!(!expected.is_empty());
        assert_eq!(read_ids(&table, &morsels), expected);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn page_index_skips_rg_tautology_without_io() {
        const GROUPS: usize = 40;
        const ROWS: usize = 256;
        const BOUND: i32 = 39_100;
        let groups = (0..GROUPS)
            .map(|rg| -> Vec<arrow_array::ArrayRef> {
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        (0..ROWS).map(|row| (rg * ROWS + row) as i64),
                    )),
                    Arc::new(Int32Array::from_iter_values(
                        (0..ROWS).map(|row| (rg * 1000 + row) as i32),
                    )),
                ]
            })
            .collect();
        let path = write_groups(
            vec![
                ArrowField::new("id", ArrowType::Int64, false),
                ArrowField::new("d", ArrowType::Int32, false),
            ],
            groups,
            paged_props(),
        );
        let (table, log) = remote_table(&path, Default::default());
        // Statistics prove both bounds for the first 39 groups; only the last group's
        // upper bound needs its pages.
        let filters = [col("d").gte(lit(0_i32)), col("d").lt(lit(BOUND))];
        log.clear();
        let (morsels, _) = table.plan_morsels(Some(&[0]), &filters, ROWS).unwrap();
        let planning = reads(&log);
        let cf = &table.files[0];
        for rg in 0..GROUPS {
            let group = cf.metadata.row_group(rg);
            let indexes = [
                group.column(1).column_index_range().unwrap(),
                group.column(1).offset_index_range().unwrap(),
            ];
            let read = indexes.iter().any(|range| overlaps(&planning, range));
            assert_eq!(read, rg == GROUPS - 1, "row group {rg}: {planning:?}");
        }
        let last = GROUPS - 1;
        let expected =
            (0..(last * ROWS + (BOUND as usize - last * 1000)) as i64).collect::<Vec<_>>();
        assert_eq!(read_ids(&table, &morsels), expected);
        std::fs::remove_file(path).unwrap();
    }

    /// Reads that fetch exactly `range` on their own rather than inside a coalesced request.
    fn lone_reads(log: &RequestLogStore, range: &Range<u64>) -> usize {
        reads(log).iter().filter(|read| *read == range).count()
    }

    fn chunk(table: &ParquetTableSource, rg: usize, column: usize) -> Range<u64> {
        let (start, len) = table.files[0]
            .metadata
            .row_group(rg)
            .column(column)
            .byte_range();
        start..start + len
    }

    #[test]
    fn object_store_prefetch_promotes_deferred_payload_columns_after_feedback_warmup() {
        const GROUPS: usize = 24;
        const ROWS: usize = 8192;
        const MATCHES_PER_GROUP: usize = 10;
        let matches = |row: usize| row.is_multiple_of(800) && row < 800 * MATCHES_PER_GROUP;
        let groups = (0..GROUPS)
            .map(|rg| -> Vec<arrow_array::ArrayRef> {
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        (0..ROWS).map(|row| (rg * ROWS + row) as i64),
                    )),
                    Arc::new(StringArray::from_iter_values((0..ROWS).map(|_| "X"))),
                    Arc::new(StringArray::from_iter_values((0..ROWS).map(|row| {
                        if matches(row) {
                            "Y"
                        } else {
                            "Z"
                        }
                    }))),
                ]
            })
            .collect();
        let path = write_groups(
            vec![
                ArrowField::new("id", ArrowType::Int64, false),
                ArrowField::new("a", ArrowType::Utf8, false),
                ArrowField::new("b", ArrowType::Utf8, false),
            ],
            groups,
            WriterProperties::builder().build(),
        );
        // A one-slot window admits each row group after the previous one has been read.
        let (table, log) = remote_table(
            &path,
            ObjectStoreScanOptions {
                prefetch_morsels: 1,
                ..Default::default()
            },
        );
        // Two equality stages estimate 0.01 each: 8192 * 1e-4 < 1 surviving row per group,
        // so planning withholds the payload, while 10 rows per group actually survive.
        let filters = [col("a").eq(lit("X")), col("b").eq(lit("Y"))];
        let (morsels, _) = table.plan_morsels(Some(&[0]), &filters, ROWS).unwrap();
        assert_eq!(morsels.len(), GROUPS);
        log.clear();
        let ids = read_ids(&table, &morsels);
        let expected = (0..GROUPS * ROWS)
            .filter(|i| matches(i % ROWS))
            .map(|i| i as i64)
            .collect::<Vec<_>>();
        assert_eq!(ids, expected);

        let on_demand = (0..GROUPS)
            .filter(|&rg| lone_reads(&log, &chunk(&table, rg, 0)) > 0)
            .collect::<Vec<_>>();
        // The lookahead may admit a group while the previous group is still being read.
        let warmup = (AdaptiveFilterFeedback::REORDER_WARMUP_ROWS as usize).div_ceil(ROWS);
        assert!(
            (warmup..=warmup + 1).contains(&on_demand.len()),
            "{on_demand:?}"
        );
        assert_eq!(on_demand, (0..on_demand.len()).collect::<Vec<_>>());
        for rg in warmup + 1..GROUPS {
            let payload = chunk(&table, rg, 0);
            let filter = chunk(&table, rg, 1);
            assert!(
                reads(&log)
                    .iter()
                    .any(|read| read.start <= payload.start.min(filter.start)
                        && read.end >= payload.end.max(filter.end)),
                "row group {rg} payload is not coalesced with its filter columns"
            );
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn dictionary_first_bails_out_and_coalesces_into_prefetch_after_16_non_pruning_rgs() {
        const GROUPS: usize = 24;
        const ROWS: usize = 8192;
        let value = |i: usize| format!("v{:04}", (i * 7) % 1000);
        let groups = (0..GROUPS)
            .map(|rg| -> Vec<arrow_array::ArrayRef> {
                let rows = rg * ROWS..(rg + 1) * ROWS;
                vec![
                    Arc::new(Int64Array::from_iter_values(rows.clone().map(|i| i as i64))),
                    Arc::new(StringArray::from_iter_values(rows.map(value))),
                ]
            })
            .collect();
        let path = write_groups(
            vec![
                ArrowField::new("id", ArrowType::Int64, false),
                ArrowField::new("s", ArrowType::Utf8, false),
            ],
            groups,
            WriterProperties::builder().build(),
        );
        let mut opts = ObjectStoreScanOptions {
            prefetch_morsels: 1,
            ..Default::default()
        };
        // The dictionary is read first when the chunk's data pages exceed the gap that
        // coalescing would bridge. Scale that gap down to the test's 10 KiB of indices.
        opts.coalesce.max_gap_bytes = 4096;
        let (table, log) = remote_table(&path, opts);
        let cf = &table.files[0];
        let dictionary = |rg: usize| {
            let meta = cf.metadata.row_group(rg).column(1);
            let start = meta.dictionary_page_offset().unwrap() as u64;
            start..meta.data_page_offset() as u64
        };
        for rg in 0..GROUPS {
            let range = super::super::morsel::dictionary_first_range(
                cf.metadata.row_group(rg).column(1),
                &goose_ir::DataType::Utf8,
                cf.file_size,
                table.object_store_opts.coalesce,
            )
            .expect("dictionary-first eligible");
            assert_eq!(range.start..range.start + range.len as u64, dictionary(rg));
        }

        // The value is in every row group's dictionary, so no probe rejects a morsel.
        let filters = [col("s").eq(lit("v0007"))];
        let (morsels, _) = table.plan_morsels(Some(&[0]), &filters, ROWS).unwrap();
        assert_eq!(morsels.len(), GROUPS);
        log.clear();
        let ids = read_ids(&table, &morsels);
        let expected = (0..GROUPS * ROWS)
            .filter(|&i| value(i) == "v0007")
            .map(|i| i as i64)
            .collect::<Vec<_>>();
        assert_eq!(ids, expected);

        let probes = AdaptiveFilterFeedback::DICT_BAILOUT_PROBES as usize;
        let probed = (0..GROUPS)
            .filter(|&rg| lone_reads(&log, &dictionary(rg)) > 0)
            .collect::<Vec<_>>();
        assert_eq!(probed, (0..probes).collect::<Vec<_>>());
        // The lookahead may admit a group while the previous group is still being read.
        for rg in probes + 1..GROUPS {
            let (payload, filter) = (chunk(&table, rg, 0), chunk(&table, rg, 1));
            assert!(
                reads(&log)
                    .iter()
                    .any(|read| read.start <= payload.start && read.end >= filter.end),
                "row group {rg} filter chunk is not coalesced into its prefetch"
            );
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn lazy_multi_file_scan_shares_filter_feedback_across_identity_files() {
        let make_file = |offset: i64| {
            let rows = (offset..offset + 64).collect::<Vec<_>>();
            write_groups(
                vec![
                    ArrowField::new("id", ArrowType::Int64, false),
                    ArrowField::new("k", ArrowType::Int64, false),
                ],
                vec![vec![
                    Arc::new(Int64Array::from(rows.clone())),
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|&v| v % 4))),
                ]],
                WriterProperties::builder().build(),
            )
        };
        let p0 = make_file(0);
        let p1 = make_file(64);
        let mut table = ParquetTableSource::open("lazy_fb", vec![p0.clone(), p1.clone()]).unwrap();
        let files = std::mem::take(&mut table.files);
        table.lazy_files = files
            .into_iter()
            .map(|cf| super::super::LazyParquetFile {
                path: cf.path,
                key: cf.key,
                known_size: Some(cf.file_size),
                known_rows: None,
                loaded: std::sync::OnceLock::new(),
            })
            .collect();

        let filters = [col("k").eq(lit(1i64))];
        let (morsels, _) = table.plan_morsels(Some(&[0]), &filters, 64).unwrap();
        assert_eq!(morsels.len(), 2);
        let extract_fb = |m: &goose_vector::IoMorsel| match m {
            goose_vector::IoMorsel::Custom(custom) => custom
                .as_any()
                .downcast_ref::<super::super::ParquetMorsel>()
                .unwrap()
                .filter_feedback
                .as_ref()
                .expect("morsel feedback")
                .clone(),
            _ => panic!("expected Custom ParquetMorsel"),
        };
        let fb0 = extract_fb(&morsels[0]);
        let fb1 = extract_fb(&morsels[1]);
        assert!(
            Arc::ptr_eq(&fb0, &fb1),
            "lazy identity-schema files must share one AdaptiveFilterFeedback across files"
        );
        std::fs::remove_file(p0).unwrap();
        std::fs::remove_file(p1).unwrap();
    }
}
