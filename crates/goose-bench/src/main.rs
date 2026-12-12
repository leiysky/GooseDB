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

use std::path::PathBuf;
use std::process::ExitCode;

use goose_bench::BenchError;
use goose_bench::next_arg;
use goose_bench::parse_next_arg;
use goose_bench::suite::BenchConfig;
use goose_bench::suite::DEFAULT_BENCH_ROWS;
use goose_bench::suite::DEFAULT_BENCH_SEED;
use goose_bench::suite::DEFAULT_ITERATIONS;
use goose_bench::suite::DEFAULT_MAX_REGRESSION_PCT;
use goose_bench::suite::DEFAULT_ROW_GROUP_SIZE;
use goose_bench::suite::DEFAULT_WARMUP;
use goose_bench::suite::QUICK_BENCH_ROWS;
use goose_bench::suite::compare_reports_with_options;
use goose_bench::suite::load_baseline;
use goose_bench::suite::print_comparison_table;
use goose_bench::suite::print_report_table;
use goose_bench::suite::run_benchmark;
use goose_bench::suite::save_baseline;

fn print_usage() {
    println!(
        "Goose Reproducible 8-Workload Benchmark Suite (`cargo x bench`)

USAGE:
    cargo x bench [OPTIONS]

OPTIONS:
    --seed <U64>                  Deterministic PRNG seed (default: {DEFAULT_BENCH_SEED:#x})
    --rows <N>                    Fact table rows (default: {DEFAULT_BENCH_ROWS})
    --quick                       Quick mode ({QUICK_BENCH_ROWS} rows, warmup=1, iterations=3)
    --threads <N>                 Execution driver threads (default: available parallelism)
    --warmup <N>                  Warmup runs per workload (default: {DEFAULT_WARMUP})
    --iterations <N>              Timed runs per workload (default: {DEFAULT_ITERATIONS})
    --row-group-size <N>          Parquet row group size (default: {DEFAULT_ROW_GROUP_SIZE})
    --query-suite <PATH.json>      Run SQL from a manifest on existing Parquet, Goose, or Iceberg tables
    --data-dir <DIR>              Cache generated dataset in DIR (default: ephemeral temp dir)
    --save-baseline <PATH.json>   Export structured JSON baseline report
    --compare-baseline <PATH>     Compare against baseline JSON and fail on regression
    --allow-cross-config          Allow differing configurations and new workloads
    --max-regression-pct <PCT>    Regression threshold % (default: {DEFAULT_MAX_REGRESSION_PCT})
    --filter <SUBSTR>             Run only workloads whose name contains SUBSTR
    -h, --help                    Show this help message"
    );
}

fn parse_u64_arg(s: &str) -> exn::Result<u64, BenchError> {
    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        u64::from_str_radix(hex, 16)
            .map_err(|e| BenchError::internal(format!("Invalid hex integer '{s}': {e}")).into())
    } else {
        s.parse::<u64>()
            .map_err(|e| BenchError::internal(format!("Invalid integer '{s}': {e}")).into())
    }
}

fn parse_args() -> exn::Result<Option<BenchConfig>, BenchError> {
    let mut cfg = BenchConfig::default();
    let mut explicit_rows = false;
    let mut explicit_iters = false;

    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => {
                print_usage();
                return Ok(None);
            }
            "--seed" => cfg.seed = parse_u64_arg(next_arg(&args, &mut i, "--seed")?)?,
            "--rows" => {
                cfg.rows = parse_next_arg(&args, &mut i, "--rows")?;
                explicit_rows = true;
            }
            "--allow-cross-config" => cfg.allow_cross_config = true,
            "--quick" => {
                if !explicit_rows {
                    cfg.rows = QUICK_BENCH_ROWS;
                }
                if !explicit_iters {
                    cfg.iterations = 3;
                }
            }
            "--threads" => cfg.threads = parse_next_arg(&args, &mut i, "--threads")?,
            "--warmup" => cfg.warmup = parse_next_arg(&args, &mut i, "--warmup")?,
            "--iterations" => {
                cfg.iterations = parse_next_arg(&args, &mut i, "--iterations")?;
                explicit_iters = true;
            }
            "--row-group-size" => {
                cfg.row_group_size = parse_next_arg(&args, &mut i, "--row-group-size")?;
            }
            "--query-suite" => {
                cfg.query_suite = Some(PathBuf::from(next_arg(&args, &mut i, "--query-suite")?));
            }
            "--data-dir" => {
                cfg.data_dir = Some(PathBuf::from(next_arg(&args, &mut i, "--data-dir")?))
            }
            "--save-baseline" => {
                cfg.save_baseline =
                    Some(PathBuf::from(next_arg(&args, &mut i, "--save-baseline")?));
            }
            "--compare-baseline" => {
                cfg.compare_baseline = Some(PathBuf::from(next_arg(
                    &args,
                    &mut i,
                    "--compare-baseline",
                )?));
            }
            "--max-regression-pct" => {
                cfg.max_regression_pct = parse_next_arg(&args, &mut i, "--max-regression-pct")?;
            }
            "--filter" => cfg.filter = Some(next_arg(&args, &mut i, "--filter")?.to_owned()),
            other => {
                return Err(BenchError::internal(format!("Unknown flag '{other}'")).into());
            }
        }
        i += 1;
    }

    Ok(Some(cfg))
}

fn run() -> exn::Result<ExitCode, BenchError> {
    let Some(cfg) = parse_args()? else {
        return Ok(ExitCode::SUCCESS);
    };
    let (report, cache_reused) = run_benchmark(&cfg)?;
    print_report_table(&report, cache_reused);

    if let Some(ref save_path) = cfg.save_baseline {
        save_baseline(save_path, &report)?;
        println!("\nSaved baseline JSON to {}", save_path.display());
    }

    if let Some(ref base_path) = cfg.compare_baseline {
        let baseline = load_baseline(base_path)?;
        let cmp = compare_reports_with_options(
            &baseline,
            &report,
            cfg.max_regression_pct,
            cfg.allow_cross_config,
        );
        print_comparison_table(&cmp);
        if cmp.has_hard_failure(cfg.allow_cross_config) {
            return Ok(ExitCode::FAILURE);
        }
        if !cmp.passed {
            println!(
                "Timing exceeded the threshold and both noise bands. Repeating the suite once."
            );
            let (repeat, _) = run_benchmark(&cfg)?;
            if let Some(path) = &cfg.save_baseline {
                save_baseline(&path.with_added_extension("repeat.json"), &repeat)?;
            }
            let confirm = compare_reports_with_options(
                &baseline,
                &repeat,
                cfg.max_regression_pct,
                cfg.allow_cross_config,
            );
            print_comparison_table(&confirm);
            if confirm.has_hard_failure(cfg.allow_cross_config) || confirm.repeats_regression(&cmp)
            {
                return Ok(ExitCode::FAILURE);
            }
            println!("No workload reproduced the timing regression.");
        }
        println!("\nBenchmark regression gate PASSED.");
    }

    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
