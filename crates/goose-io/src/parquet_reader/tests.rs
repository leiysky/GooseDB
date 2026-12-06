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
fn stage_rows_with_missing_file_counts_have_no_proven_bound() {
    use goose_ir::stats::Estimate;
    use goose_ir::stats::Provenance;

    use crate::stage_scan::ParquetStageFile;
    use crate::stage_scan::ParquetStageScan;
    use crate::stage_scan::WireSchema;
    use crate::table_source::TableSource;

    for (file_rows, source) in [
        (Some(12), Provenance::StageMetadata),
        (None, Provenance::StageFallback),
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
        assert_eq!(table.row_count_upper_bound(), None);
    }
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
