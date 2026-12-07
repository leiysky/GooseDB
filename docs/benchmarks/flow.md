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

Interactive replay of real SF100 **TPC-H Q1** and **TPC-H Q9** execution traces (`goose-flow-v0` JSONL). Drag or drop any local `.jsonl` trace onto the canvas to inspect your own runs.

<FlowReplay />

## Reading the view

- **Operator DAG**: Data flows left to right along the active probe spine; dashed build pipelines stack above their target `HashJoin`. Edge width and inline edge labels show instantaneous throughput (`bytes_out/s`), bottom bars track cumulative completion, and clicking any operator opens its per-worker counters and rates.
- **Synchronized timeline scrubber**: Single-worker traces embed the storage-tier memory timeline (opacity = `cpu_busy`) directly into the playback scrubber bar; multi-worker traces expand into per-worker swimlanes below the DAG. Click or drag anywhere along the track to scrub.
- **No synthetic interpolation**: Sampling gaps wider than `1.5 × sample_ms` render with a hatched pattern, and rates immediately after a gap show `—`. Preloaded Q1 and Q9 traces are real SF100 runs (`"synthetic": false`, commit `9045d839`); loading a `"synthetic": true` trace displays an explicit `SYNTHETIC` warning banner automatically.
