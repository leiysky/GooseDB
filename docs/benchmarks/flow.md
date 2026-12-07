---
title: Execution flow (preview)
description: Interactive GooseDB execution dataflow DAG and synchronized worker storage-tier timeline replay reading goose-flow-v0 JSONL traces.
aside: false
pageClass: flow-replay-page
---

<script setup>
import FlowReplay from '../.vitepress/theme/components/FlowReplay.vue'
</script>

# Execution flow (preview)

Interactive replay of GooseDB's operator pipeline DAG synchronized with per-worker storage-tier swimlanes (`goose-flow-v0` JSONL). Switch between real SF100 execution traces for **TPC-H Q1** (4 operators: `ParquetScan` → `HashAggregate` → `Project` → `Sort`) and **TPC-H Q9** (15 operators across 7 pipelines feeding a 4-join probe spine), or load any local `.jsonl` trace file to inspect your own runs.

<FlowReplay />

## Reading the view

- **Operator DAG (top)**: Data flows left to right along the probe spine; build pipelines stack directly above their target `HashJoin` so pipeline breakers are visible at a glance. Edge stroke thickness encodes instantaneous upstream throughput (`bytes_out/s`), and the bottom track inside each operator tracks cumulative completion. Click any node to pin per-worker raw cumulative counters alongside derived interval rates.
- **Worker storage-tier swimlane (bottom)**: Each row represents one worker over the shared query timeline. Stacked block height encodes data volume across **Memory (pool reserved)** (blue, `MemoryPool` reservations excluding scan buffers and process RSS), **Local disk / spill** (amber), and **S3 read** (teal); block opacity encodes worker `cpu_busy` density. Click or drag anywhere along the swimlane to scrub both panels in lockstep.
- **No synthetic interpolation**: Sampling gaps wider than `1.5 × sample_ms` render with a diagonal hatched pattern, and instantaneous rates immediately after a gap are shown as `—` rather than averaged across missing intervals. Mid-frame ticks are lock-free non-atomic snapshots while end-of-query totals conserve rows and bytes exactly.
- **Honest provenance**: Preloaded Q1 and Q9 traces are real SF100 runs (`"synthetic": false`, commit `9045d839`) marked with the **Real trace** badge. Loading a simulated file with `"synthetic": true` displays an explicit `SYNTHETIC` warning banner automatically.
