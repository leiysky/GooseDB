---
title: SF100 Benchmarks
description: 121-query TPC-H and TPC-DS SF100 comparison between GooseDB and DuckDB 2.0.1 on AWS i8g.4xlarge (Graviton4), with run history, higher-memory queries, and methodology.
---

<script setup>
import BenchmarkChart from '../.vitepress/theme/components/BenchmarkChart.vue'
import BenchmarkHistory from '../.vitepress/theme/components/BenchmarkHistory.vue'
import BenchmarkTable from '../.vitepress/theme/components/BenchmarkTable.vue'
</script>

# SF100 Benchmarks

Single-machine comparison across **all 121 TPC-H (22) and TPC-DS (99) queries at scale factor 100** on local Zstandard Parquet files, measured on **2026-12-10** on AWS `i8g.4xlarge` (Graviton4, 16 physical cores, 128 GiB RAM, AWS Nitro Gen3 local NVMe) between GooseDB (`3ed2aecf`, default `GOOSE_LOCAL_IO=auto`) and DuckDB `2.0.1`.

Every full 121-query run on this hardware against the same DuckDB baseline is kept. The History chart plots each run in GooseDB commit order; select a run to load its summary and per-query table below. The latest run is shown by default, and the written sections on this page describe it. Earlier x86-64 runs (`a80c653d` through `259eb758` on Intel Xeon Platinum 8369B) are archived under `docs/.vitepress/data/sf100-history/archive-ecs-xeon-8369b/` so the active chart stays strictly apples-to-apples on identical hardware.

<BenchmarkHistory />

<BenchmarkChart :show-table-link="false" follow-history />

## Clean sweep and tightest margins

In the latest run (`3ed2aecf`), GooseDB's median time was lower than DuckDB 2.0.1's on **all 121 queries** (22/22 TPC-H, 99/99 TPC-DS) and across **all 367/367 individual alternating pairs** (`0` slower pairs, `0` near-ties within 1%). Total wall time was **93.8 s vs 156.4 s** (`0.600×`, `1.67×` faster overall), and the per-query geometric mean ratio was **`0.584×`** (`1.71×` faster). Total CPU time was **1,177.5 core-s vs 1,882.0 core-s** (`37.4%` less CPU while sustaining `12.5` vs `12.0` average active cores).

The 5 closest queries still maintain a 3%–9% lead:

| Query | GooseDB median | DuckDB median | Paired ratio |
| --- | ---: | ---: | ---: |
| `Q16` | 414.4 ms | 425.4 ms | `0.969×` |
| `DS30` | 125.1 ms | 134.2 ms | `0.932×` |
| `DS83` | 140.0 ms | 149.9 ms | `0.930×` |
| `DS38` | 1,054.6 ms | 1,138.3 ms | `0.926×` |
| `DS97` | 1,210.9 ms | 1,334.4 ms | `0.907×` |

## Where GooseDB uses more memory

Peak RSS was lower overall (geometric mean `0.54×` of DuckDB; highest single-query RSS `7.33 GiB` vs DuckDB's `19.66 GiB` on `DS67`), but GooseDB's median peak RSS was higher on 4 queries:

| Query | GooseDB peak RSS | DuckDB peak RSS |
| --- | ---: | ---: |
| `DS75` | 3.91 GiB | 2.56 GiB |
| `DS15` | 0.37 GiB | 0.27 GiB |
| `DS10` | 0.39 GiB | 0.36 GiB |
| `DS99` | 0.31 GiB | 0.29 GiB |

Use the **Higher RSS** filter below to list them.

## Methodology

- **Engines**: GooseDB revision `3ed2aecf29a2da4d90f41dfe898012e665b0ffa1` (`pygoose`, default configuration, zero environment overrides) vs DuckDB `2.0.1` (`duckdb==2.0.1`).
- **Machine & limits**: Single AWS `i8g.4xlarge` instance (AWS Graviton4 / Neoverse-V2, 16 physical cores, 1 thread/core, 128 GiB RAM, AWS Nitro Gen3 local NVMe on XFS, Ubuntu 24.04 Linux 7.0, 0 swap). Both engines ran with 16 threads and a 96 GiB memory limit, completing all 121 queries with **0 bytes spilled**.
- **Cold paired runs**: Driven by `scripts/bench/paired_cold.py`. Each query ran 3 alternating cold pairs (`goose → duck`, `duck → goose`, `goose → duck`) in fresh isolated worker processes. Before every run, `scripts/bench/cache_state.py` evicted all input Parquet files via `posix_fadvise(POSIX_FADV_DONTNEED)` and verified `resident_input_bytes = 0` via `mincore()`. `DS67` and `DS97` ran 5 pairs instead of 3 (`367` pairs total). Reported per-query timings are medians across each query's pairs; total wall time is the sum of per-query medians.
- **Exact parity**: Output rows and values were checked with `scripts/bench/check.py` for all 121 queries (`367/367` verified pairs on both engines).
- **Scope**: Single-machine local Zstandard Parquet only. Distributed cluster benchmarks are reported separately.

All three active runs (`2928c9eb`, `3e6885b8`, and `3ed2aecf`) used the same `i8g.4xlarge` hardware, limits, and `367/367`-pair protocol. The five earlier Intel Xeon Platinum 8369B runs (`a80c653d` through `259eb758`) remain archived in `docs/.vitepress/data/sf100-history/archive-ecs-xeon-8369b/`.

To inspect operator throughput and per-thread CPU activity over time on real 20 ms SF100 traces, open the interactive [Execution flow replay](/benchmarks/flow) ([TPC-H Q9](/benchmarks/flow?query=q9) · [TPC-H Q1](/benchmarks/flow?query=q1)). To run the exact paired harness and add a run to `docs/.vitepress/data/sf100-history/`, see the [Reproduce guide](/benchmarks/reproduce).

## All 121 queries

The table follows the run selected in the History chart. Expand a query's History cell to see its timings in every run.

<BenchmarkTable />
