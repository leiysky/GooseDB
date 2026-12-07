---
title: Reproduce Benchmarks
description: Step-by-step instructions to build GooseDB, generate local Parquet datasets, and run reproducible query benchmarks.
---

# Reproduce Benchmarks

Every benchmark command in GooseDB runs from the repository without external services.

## 1. Build in release mode

Requirements: Rust toolchain (MSRV 1.98.0 or stable) and Git.

```sh
git clone https://github.com/leiysky/GooseDB.git
cd GooseDB
```

If you want the exact revision measured in the [SF100 report](/benchmarks/):

```sh
git checkout bb209dd6837ad37f624b035d080559b421209ad1
```

## 2. Quick local smoke benchmark

`cargo x bench` includes a deterministic 8-workload Parquet benchmark suite with built-in baseline comparison:

```sh
# Fast check (~50k rows, 1 warmup, 3 timed runs)
cargo x bench --quick

# Full 8-workload run with saved JSON baseline
cargo x bench --threads 16 --warmup 1 --iterations 5 \
  --save-baseline ./baseline.json

# Compare a later build against the saved baseline (fails on regression)
cargo x bench --threads 16 --warmup 1 --iterations 5 \
  --compare-baseline ./baseline.json
```

## 3. Generate local TPC-H Parquet data

Use the built-in `tpchgen` generator (`cargo x tpchgen`) to write all eight TPC-H tables as Zstandard-compressed Parquet files:

```sh
# Generate SF1 for quick testing (~300 MB)
cargo x tpchgen --sf 1 --out ./data/tpch-sf1

# Generate SF100 (~30 GB on disk)
cargo x tpchgen --sf 100 --out ./data/tpch-sf100
```

You can query the generated files directly with the CLI or pass a query suite manifest to `cargo x bench`:

```sh
cargo run --release -p goose-cli -- "SELECT COUNT(*) FROM read_parquet('./data/tpch-sf1/lineitem/*.parquet')"
```

## 4. Run a pinned query suite manifest

The nightly SF100 workflow (`.github/workflows/sf100.yml`) drives `cargo x bench --query-suite <MANIFEST.json>` against pre-generated Parquet or Iceberg tables:

```sh
cargo x bench \
  --query-suite /path/to/sf100-manifest.json \
  --threads 16 \
  --warmup 1 \
  --iterations 3 \
  --save-baseline ./sf100-current.json \
  --compare-baseline ./sf100-baseline.json
```

Useful options from `cargo x bench --help`:

| Flag | Purpose |
| --- | --- |
| `--threads <N>` | Execution driver threads (defaults to host parallelism) |
| `--warmup <N>` | Warmup runs before timing |
| `--iterations <N>` | Timed iterations per query |
| `--filter <SUBSTR>` | Run only workloads or queries matching `SUBSTR` |
| `--save-baseline <PATH>` | Export structured JSON report |
| `--compare-baseline <PATH>` | Compare against a previous JSON report and fail on regression |

## 5. Paired SF100 comparison protocol

The [2026-12-07 SF100 comparison](/benchmarks/) against DuckDB `2.0.1` followed these rules to minimize cache and ordering bias:

1. **Identical local Parquet inputs**: Both engines read the same 8 TPC-H and 24 TPC-DS SF100 Zstandard Parquet tables from local disk.
2. **Same resource envelope**: 16 threads and 96 GiB host RAM; neither engine spilled (`spill_bytes = 0` on all 121 queries).
3. **Alternating cold pairs**: Each query ran 3 paired repetitions alternating execution order (`goose → duck`, `duck → goose`, `goose → duck`). Page cache for all input files was evicted before each run (`resident_input_bytes = 0`).
4. **Result verification**: Query outputs were checked for exact row and value parity on every run before timings were accepted.
5. **Aggregation**: Each query's reported time is the median of its 3 cold runs; suite totals sum those medians, and ratios use geometric means across queries.
