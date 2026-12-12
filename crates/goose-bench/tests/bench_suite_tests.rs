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

//! Integration tests for the reproducible `goose-bench` 8-workload suite, deterministic dataset
//! caching, checksum verification, `--save-baseline`, and `--compare-baseline` regression gate.

use std::path::PathBuf;
use std::process::Command;

use goose_bench::suite::BenchConfig;
use goose_bench::suite::ComparisonVerdict;
use goose_bench::suite::DEFAULT_BENCH_SEED;
use goose_bench::suite::compare_reports;
use goose_bench::suite::generate_or_load_dataset;
use goose_bench::suite::load_baseline;
use goose_bench::suite::run_benchmark;
use goose_bench::suite::save_baseline;

fn temp_bench_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "goose_bench_test_{tag}_{}_{}",
        std::process::id(),
        goose_io::new_run_id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn deterministic_dataset_manifest_caching_and_eight_workloads_verify_checksums() {
    let dir = temp_bench_dir("det_cache");
    let data_dir = dir.join("dataset");

    // 1. First call generates; second call with same (seed, rows, rg) reuses cached files.
    let ds1 = generate_or_load_dataset(&data_dir, DEFAULT_BENCH_SEED, 4_000, 512).unwrap();
    assert!(!ds1.cache_reused);
    assert!(ds1.total_bytes > 0);
    let ds2 = generate_or_load_dataset(&data_dir, DEFAULT_BENCH_SEED, 4_000, 512).unwrap();
    assert!(ds2.cache_reused);
    assert_eq!(ds1.total_bytes, ds2.total_bytes);

    // 2. Run all 8 workloads twice and verify typed answers and spill execution.
    let cfg = BenchConfig {
        seed: DEFAULT_BENCH_SEED,
        rows: 4_000,
        row_group_size: 512,
        threads: 2,
        warmup: 0,
        iterations: 2,
        data_dir: Some(data_dir),
        ..Default::default()
    };
    let (r1, reused1) = run_benchmark(&cfg).unwrap();
    let (r2, reused2) = run_benchmark(&cfg).unwrap();
    assert!(reused1 && reused2);
    assert_eq!(r1.workloads.len(), 8);
    assert_eq!(r2.workloads.len(), 8);

    for (w1, w2) in r1.workloads.iter().zip(r2.workloads.iter()) {
        assert_eq!(w1.name, w2.name);
        assert_eq!(w1.rows_out, w2.rows_out);
        assert_eq!(w1.exact_checksum, w2.exact_checksum, "{}", w1.name);
        assert!(w1.rows_out > 0, "workload {} produced 0 rows", w1.name);
    }

    for row in compare_reports(&r1, &r2, 15.0).rows {
        assert_ne!(row.verdict, ComparisonVerdict::ChecksumMismatch, "{row:?}");
    }

    let q1 = r1
        .workloads
        .iter()
        .find(|w| w.name == "q01_scan_filter_prune")
        .unwrap();
    assert!(
        q1.pruned_row_groups > 0,
        "q01_scan_filter_prune should prune Parquet row groups via ZoneMaps"
    );

    let q8 = r1
        .workloads
        .iter()
        .find(|w| w.name == "q08_external_lz4_spill")
        .unwrap();
    assert!(
        q8.spilled_bytes > 0,
        "q08_external_lz4_spill must exercise DiskSpillRuntime"
    );

    // 3. Baseline save/load + comparison pass, regression fail, and checksum mismatch fail.
    let base_path = dir.join("baseline.json");
    save_baseline(&base_path, &r1).unwrap();
    let loaded = load_baseline(&base_path).unwrap();

    // Exact match passes cleanly
    let ok_cmp = compare_reports(&loaded, &r1, 15.0);
    assert!(ok_cmp.passed);
    assert!(ok_cmp.checksum_enforced);

    let mut changed = r1.clone();
    changed.rows += 1;
    changed.threads += 1;
    changed.seed += 1;
    changed.row_group_size += 1;
    let report = compare_reports(&loaded, &changed, 15.0);
    assert!(!report.passed);
    assert_eq!(report.config_mismatches.len(), 4);
    let allowed = |base: &_, current: &_| {
        goose_bench::suite::compare_reports_with_options(base, current, 15.0, true).passed
    };
    assert!(allowed(&loaded, &changed));
    let mut partial = loaded.clone();
    partial.workloads.pop();
    assert!(!compare_reports(&partial, &r1, 15.0).passed);
    assert!(allowed(&partial, &r1));

    // The simulated timing and noise are independent of CI runner load.
    let mut quiet = loaded.clone();
    quiet.workloads[0].median_ms = 100.0;
    quiet.workloads[0].mad_ms = 1.0;
    let mut regressed = quiet.clone();
    regressed.workloads[0].median_ms = 150.0;
    let reg_cmp = compare_reports(&quiet, &regressed, 15.0);
    assert!(!reg_cmp.passed);
    assert_eq!(reg_cmp.rows[0].verdict, ComparisonVerdict::Regression);

    // A changed exact fingerprint fails even when the current run is faster.
    let mut bad_hash = r1.clone();
    bad_hash.workloads[1].median_ms = loaded.workloads[1].median_ms * 0.5;
    bad_hash.workloads[1].exact_checksum = "0xdeadbeef00000000".to_owned();
    let hash_cmp = compare_reports(&loaded, &bad_hash, 15.0);
    assert!(!hash_cmp.passed);
    assert_eq!(
        hash_cmp.rows[1].verdict,
        ComparisonVerdict::ChecksumMismatch
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bench_cli_save_and_compare_baseline_exit_codes() {
    let dir = temp_bench_dir("cli_gate");
    let data_dir = dir.join("data");
    let base_path = dir.join("baseline.json");
    let bin = env!("CARGO_BIN_EXE_goose-bench");

    // 1. Save baseline with 2 workloads for speed
    let save_out = Command::new(bin)
        .args([
            "--rows",
            "3000",
            "--row-group-size",
            "512",
            "--threads",
            "2",
            "--warmup",
            "0",
            "--iterations",
            "1",
            "--filter",
            "q01_scan_filter_prune",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--save-baseline",
            base_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        save_out.status.success(),
        "save-baseline failed: {}",
        String::from_utf8_lossy(&save_out.stderr)
    );
    assert!(base_path.exists());

    // 2. Compare against generous threshold -> exits 0
    let pass_out = Command::new(bin)
        .args([
            "--rows",
            "3000",
            "--row-group-size",
            "512",
            "--threads",
            "2",
            "--warmup",
            "0",
            "--iterations",
            "1",
            "--filter",
            "q01_scan_filter_prune",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--compare-baseline",
            base_path.to_str().unwrap(),
            "--max-regression-pct",
            "500",
        ])
        .output()
        .unwrap();
    assert!(
        pass_out.status.success(),
        "compare-baseline pass run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&pass_out.stdout),
        String::from_utf8_lossy(&pass_out.stderr)
    );

    // 3. Rewrite baseline median to tiny 0.0001 ms so current run must fail with exit code 1
    let mut base = load_baseline(&base_path).unwrap();
    base.workloads[0].median_ms = 0.0001;
    save_baseline(&base_path, &base).unwrap();

    let fail_out = Command::new(bin)
        .args([
            "--rows",
            "3000",
            "--row-group-size",
            "512",
            "--threads",
            "2",
            "--warmup",
            "0",
            "--iterations",
            "1",
            "--filter",
            "q01_scan_filter_prune",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--compare-baseline",
            base_path.to_str().unwrap(),
            "--max-regression-pct",
            "15",
        ])
        .output()
        .unwrap();
    assert_eq!(
        fail_out.status.code(),
        Some(1),
        "expected exit code 1 on regression, got {:?}",
        fail_out.status.code()
    );
    assert!(String::from_utf8_lossy(&fail_out.stdout).contains("REGRESSION"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn local_query_manifest_validates_input_identity_results_and_regression_limit() {
    use goose_bench::suite::DEFAULT_MAX_REGRESSION_PCT;
    let dir = temp_bench_dir("manifest");
    let ds = generate_or_load_dataset(&dir, DEFAULT_BENCH_SEED, 1024, 256).unwrap();
    let path = dir.join("suite.json");
    let mut suite = serde_json::json!({
        "dataset": "fixture-v1", "input_rows": 1024, "input_bytes": ds.total_bytes,
        "memory_limit_bytes": 64 << 20,
        "tables": {"events": {"format": "parquet", "files": ["fact_events.parquet"]}},
        "queries": {"all": "SELECT COUNT(*) FROM events"}
    });
    std::fs::write(&path, suite.to_string()).unwrap();
    let cfg = BenchConfig {
        query_suite: Some(path.clone()),
        threads: 1,
        iterations: 1,
        warmup: 0,
        ..Default::default()
    };
    let (mut base, _) = run_benchmark(&cfg).unwrap();
    assert_eq!(base.rows, 1024);
    assert_eq!(base.workloads[0].rows_out, 1);
    assert_eq!(base.workloads[0].name, "all");
    base.workloads[0].median_ms = 100.0;
    let mut current = base.clone();
    current.workloads[0].median_ms = 110.0;
    assert!(compare_reports(&base, &current, DEFAULT_MAX_REGRESSION_PCT).passed);
    current.workloads[0].median_ms = 110.001;
    assert!(!compare_reports(&base, &current, DEFAULT_MAX_REGRESSION_PCT).passed);
    let clear = compare_reports(&base, &current, DEFAULT_MAX_REGRESSION_PCT);
    assert!(clear.repeats_regression(&clear));
    current.workloads[0].mad_ms = 4.0;
    let noisy = compare_reports(&base, &current, DEFAULT_MAX_REGRESSION_PCT);
    assert_eq!(noisy.rows[0].verdict, ComparisonVerdict::WithinNoise);
    assert!(noisy.passed);
    assert!(!noisy.repeats_regression(&clear));
    current.workloads[0].rows_out += 1;
    assert!(compare_reports(&base, &current, 10.0).has_hard_failure(false));

    suite["tables"]["events"]["file_sizes"] = serde_json::json!({"fact_events.parquet":1});
    std::fs::write(&path, suite.to_string()).unwrap();
    assert!(run_benchmark(&cfg).is_err());
    suite["tables"]["events"]["file_sizes"]["fact_events.parquet"] =
        std::fs::metadata(dir.join("fact_events.parquet"))
            .unwrap()
            .len()
            .into();
    suite["dataset"] = "fixture-v2".into();
    std::fs::write(&path, suite.to_string()).unwrap();
    let (other, _) = run_benchmark(&cfg).unwrap();
    assert!(
        !compare_reports(&base, &other, 1000.0)
            .config_mismatches
            .is_empty()
    );
    assert!(
        run_benchmark(&BenchConfig {
            filter: Some("missing".into()),
            ..cfg
        })
        .is_err()
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn local_query_manifest_runs_goose_format_and_verifies_file_size() {
    use std::sync::Arc;

    use goose_io::GooseFileWriter;
    use goose_io::GooseSortKey;
    use goose_io::GooseWriteOptions;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    let dir = temp_bench_dir("goose_manifest");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[1, 2, 3, 4]),
                nulls: None,
            })),
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[10, 20, 30, 40]),
                nulls: None,
            })),
        ],
    )
    .unwrap();
    let goose_path = dir.join("events.goose");
    let mut writer = GooseFileWriter::create(&goose_path).unwrap();
    let mut table = writer
        .begin_table(
            "events",
            &schema,
            GooseWriteOptions::default(),
            &[GooseSortKey::asc("id")],
        )
        .unwrap();
    table.write_batch(&batch).unwrap();
    table.finish().unwrap();
    let summary = writer.finish().unwrap();

    let path = dir.join("suite.json");
    let mut suite = serde_json::json!({
        "dataset": "goose-fixture-v1",
        "input_rows": 4,
        "input_bytes": summary.file_bytes,
        "memory_limit_bytes": 64 << 20,
        "tables": {
            "events": {
                "format": "goose",
                "file": "events.goose",
                "table": "events",
                "file_size": summary.file_bytes
            }
        },
        "queries": {"sum_val": "SELECT SUM(val) FROM events WHERE id >= 2"}
    });
    std::fs::write(&path, suite.to_string()).unwrap();
    let cfg = BenchConfig {
        query_suite: Some(path.clone()),
        threads: 1,
        iterations: 1,
        warmup: 0,
        ..Default::default()
    };
    let (report, _) = run_benchmark(&cfg).unwrap();
    assert_eq!(report.rows, 4);
    assert_eq!(report.workloads.len(), 1);
    assert_eq!(report.workloads[0].rows_out, 1);

    suite["tables"]["events"]["file_size"] = serde_json::json!(1);
    std::fs::write(&path, suite.to_string()).unwrap();
    assert!(run_benchmark(&cfg).is_err());

    std::fs::remove_dir_all(dir).unwrap();
}
