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

Interactive replay of GooseDB's operator pipeline DAG synchronized with per-worker storage-tier swimlanes (`goose-flow-v0` JSONL). Switch between **TPC-H Q1** (single-table scan and aggregation) and **TPC-H Q9** (20 operators across 5 build pipelines and a 5-join probe spine), or load any local `.jsonl` trace file to inspect real execution runs.

<FlowReplay />

## Reading the view

- **Operator DAG (top)**: Data flows left to right along the probe spine; build pipelines (`HashBuild`) stack directly above their target `HashJoin` so pipeline breakers are visible at a glance. Edge stroke thickness encodes instantaneous aggregate throughput (`bytes_out/s`), and the bottom track inside each operator tracks cumulative completion. Click any node to pin per-worker raw cumulative counters alongside derived interval rates.
- **Worker storage-tier swimlane (bottom)**: Each row represents one worker over the shared query timeline. Stacked block height encodes data volume across **Memory** (blue), **Local disk / spill** (amber), and **S3 read** (teal); block opacity encodes worker `cpu_busy` density. Click or drag anywhere along the swimlane to scrub both panels in lockstep.
- **No synthetic interpolation**: Sampling gaps wider than `1.5 × sample_ms` render with a diagonal hatched pattern, and instantaneous rates immediately after a gap are shown as `—` rather than averaged across missing intervals.
- **Honest provenance**: Preloaded Q1 and Q9 traces carry `"synthetic": true` in their JSONL header and display the simulated-data banner. Loading a real `goose-flow-v0` trace (`"synthetic": false` or omitted) removes the banner automatically.
