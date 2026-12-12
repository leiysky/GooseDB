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

Interactive replay of real SF100 **TPC-H Q9** (20 ms per-thread traces before and after PR #251) and **TPC-H Q1** execution traces (`goose-flow-v0` JSONL). Record a local `.jsonl` trace with `GOOSE_FLOW_SAMPLE_MS` and `GOOSE_FLOW_SAMPLE_OUT` (see the [Profiling guide](/guide/profiling)), then drag or drop it onto the canvas to inspect your own runs:

```sh
GOOSE_FLOW_SAMPLE_MS=20 \
  GOOSE_FLOW_SAMPLE_OUT=trace.jsonl \
  goose sql "SELECT count(*) FROM sample.tpch.lineitem"
```

<FlowReplay />

## Reading the view

- **Operator DAG**: Data flows left to right along the active probe spine; dashed build pipelines stack above their target `HashJoin`. Edge width and inline edge labels show instantaneous throughput (`bytes_out/s`), and clicking any operator opens its per-worker counters and rates.
- **Synchronized timeline scrubber**: Single-worker traces embed the storage-tier memory timeline (opacity = `cpu_busy`) directly into the playback scrubber bar; multi-worker traces expand into per-worker swimlanes below the DAG. Click or drag anywhere along the track to scrub.
- **No synthetic interpolation**: Sampling gaps wider than `1.5 × sample_ms` render with a hatched pattern, and rates immediately after a gap show `—`. Preloaded Q9 (after/before #251 at 20 ms) and Q1 traces are real SF100 runs (`"synthetic": false`); loading a `"synthetic": true` trace displays an explicit `SYNTHETIC` warning banner automatically.
