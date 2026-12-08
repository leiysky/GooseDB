---
title: SF100 Benchmarks
description: 121-query TPC-H and TPC-DS SF100 comparison between GooseDB and DuckDB 2.0.1, with run history, near-tie queries, higher-memory queries, and methodology.
---

<script setup>
import BenchmarkChart from '../.vitepress/theme/components/BenchmarkChart.vue'
import BenchmarkHistory from '../.vitepress/theme/components/BenchmarkHistory.vue'
import BenchmarkTable from '../.vitepress/theme/components/BenchmarkTable.vue'
</script>

# SF100 Benchmarks

Single-machine comparison across **all 121 TPC-H (22) and TPC-DS (99) queries at scale factor 100** on local Zstandard Parquet files, measured on **2026-12-08** between GooseDB (`50f6c53c`) and DuckDB `2.0.1`.

Every full 121-query run against the same DuckDB baseline is kept. The History chart plots each run in GooseDB commit order; select a run to load its summary and per-query table below. The latest run is shown by default, and the written sections on this page describe it.

<BenchmarkHistory />

<BenchmarkChart :show-table-link="false" follow-history />

## Where the margin is thin

In the latest run (`50f6c53c`), GooseDB's median time was lower than DuckDB 2.0.1's on all 121 queries (22/22 TPC-H, 99/99 TPC-DS). Total wall time was **140.5 s vs 201.3 s** (`0.70×`), and the per-query geometric mean ratio was `0.68×`.

That is not a clean sweep. On four queries the median gap is under 1%, which is within run-to-run noise, so treat them as ties:

| Query | GooseDB median | DuckDB median | Paired ratio |
| --- | ---: | ---: | ---: |
| `DS01` | 216.8 ms | 216.8 ms | `0.999×` |
| `DS11` | 1,577.5 ms | 1,584.8 ms | `0.999×` |
| `DS97` | 1,503.7 ms | 1,506.2 ms | `0.997×` |
| `DS75` | 2,514.9 ms | 2,535.6 ms | `0.992×` |

In individual pairs, GooseDB was slower than DuckDB in 5 of 365 pairs, all on these four queries. Two of them were `DS97` pairs (`1.18×` and `1.04×`); the other three queries each lost one pair by at most `1.03×`. Use the **Near-tie** filter below to inspect them.

## Where GooseDB uses more memory

Peak RSS was lower overall (geometric mean `0.50×` of DuckDB), but GooseDB's median peak RSS was higher on 7 queries:

| Query | GooseDB peak RSS | DuckDB peak RSS |
| --- | ---: | ---: |
| `DS75` | 4.18 GiB | 2.92 GiB |
| `DS51` | 4.92 GiB | 4.58 GiB |
| `DS97` | 3.48 GiB | 3.08 GiB |
| `DS22` | 1.45 GiB | 1.24 GiB |
| `DS88` | 1.38 GiB | 0.75 GiB |
| `Q04` | 1.07 GiB | 1.00 GiB |
| `DS86` | 0.75 GiB | 0.61 GiB |

Use the **Higher RSS** filter below to list them.

## Methodology

- **Engines**: GooseDB revision `50f6c53c97367c02f5f430abe61e4c1dcb17a35d` (`pygoose`) vs DuckDB `2.0.1` (`duckdb==2.0.1`).
- **Machine & limits**: Single Linux host pinned to 16 physical cores (`taskset -c 0-30:2`), 96 GiB cgroup `MemoryMax`, 0 swap. Both engines ran with 16 threads and 96 GiB memory limit, completing all 121 queries with **0 bytes spilled**.
- **Cold paired runs**: Driven by `scripts/bench/paired_cold.py`. Each query ran 3 alternating cold pairs (`goose → duck`, `duck → goose`, `goose → duck`) in fresh isolated worker processes. Before every run, `scripts/bench/cache_state.py` evicted all input Parquet files via `posix_fadvise(POSIX_FADV_DONTNEED)` and verified `resident_input_bytes = 0` via `mincore()`. `DS97` ran 5 pairs instead of 3. Reported per-query timings are medians across each query's pairs; total wall time is the sum of per-query medians.
- **Exact parity**: Output rows and values were checked with `scripts/bench/check.py` for all 121 queries (`365/365` verified pairs on both engines).
- **Scope**: Single-machine local Zstandard Parquet only. Distributed cluster benchmarks are not yet published.

Earlier runs used the same host, limits, and protocol with 3 pairs per query (`363/363` verified pairs each). The `a80c653d` run has no recorded measurement date, so the History chart shows its commit date.

To run the exact paired harness and add a run to `docs/.vitepress/data/sf100-history/`, see the [Reproduce guide](/benchmarks/reproduce).

## All 121 queries

The table follows the run selected in the History chart. Expand a query's History cell to see its timings in every run.

<BenchmarkTable />
