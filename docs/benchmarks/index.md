---
title: SF100 Benchmarks
description: 121-query TPC-H and TPC-DS SF100 comparison between GooseDB and DuckDB 2.0.1, including all 18 slower queries and methodology.
---

<script setup>
import BenchmarkChart from '../.vitepress/theme/components/BenchmarkChart.vue'
import BenchmarkTable from '../.vitepress/theme/components/BenchmarkTable.vue'
</script>

# SF100 Benchmarks

Single-machine comparison across **all 121 TPC-H (22) and TPC-DS (99) queries at scale factor 100** on local Zstandard Parquet files, measured on **2026-12-07** between GooseDB (`bb209dd6`) and DuckDB `2.0.1`.

<BenchmarkChart :show-table-link="false" />

## What we lose

GooseDB is not faster on every query. Out of 121 queries, **18 were slower than DuckDB 2.0.1** (2 in TPC-H: `Q01`, `Q22`; 16 in TPC-DS).

Eight of those 18 queries were slower by more than 10% and more than 100 ms: `DS75` (`1.11×`, `+275 ms`), `Q01` (`1.15×`, `+308 ms`), `DS04` (`1.16×`, `+494 ms`), `DS74` (`1.20×`, `+273 ms`), `DS02` (`1.26×`, `+186 ms`), `DS11` (`1.35×`, `+547 ms`), `DS47` (`1.38×`, `+556 ms`), and `DS39` (`1.38×`, `+101 ms`). Use the **Slower (18)** filter below to inspect every slower query alongside its memory footprint.

## Methodology

- **Engines**: GooseDB revision `bb209dd6837ad37f624b035d080559b421209ad1` (`pygoose`) vs DuckDB `2.0.1` (`duckdb==2.0.1`).
- **Machine & limits**: Single Linux host pinned to 16 physical cores (`taskset -c 0-30:2`), 96 GiB cgroup `MemoryMax`, 0 swap. Both engines ran with 16 threads and 96 GiB memory limit, completing all 121 queries with **0 bytes spilled**.
- **Cold paired runs**: Driven by `scripts/bench/paired_cold.py`. Each query ran 3 alternating cold pairs (`goose → duck`, `duck → goose`, `goose → duck`) in fresh isolated worker processes. Before every run, `scripts/bench/cache_state.py` evicted all input Parquet files via `posix_fadvise(POSIX_FADV_DONTNEED)` and verified `resident_input_bytes = 0` via `mincore()`. Reported per-query timings are medians across the 3 pairs; total wall time is the sum of per-query medians.
- **Exact parity**: Output rows and values were checked with `scripts/bench/check.py` for all 121 queries (`363/363` verified runs).
- **Scope**: Single-machine local Zstandard Parquet only. Distributed cluster benchmarks are not yet published.

To run the exact paired harness and regenerate `docs/.vitepress/data/sf100-bb209dd6.json`, see the [Reproduce guide](/benchmarks/reproduce).

## All 121 queries

<BenchmarkTable />
