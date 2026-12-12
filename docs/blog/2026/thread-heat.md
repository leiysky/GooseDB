---
title: "One core out of sixteen: who is running?"
date: 2026-12-08
order: 5
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "6 min read"
tags: [execution, engineering, performance]
summary: "An aggregate CPU curve can tell you a query used 1/16 of the machine for a while, but not who was busy. The flow replay now has a thread × time heat map; two real TPC-H Q9 traces, before and after a fix, show how it points straight at a single-threaded flatline."
translation: /zh/blog/2026/thread-heat
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Cardinality estimation: the annoying part of join ordering"
  link: /blog/2026/cardinality-estimation
next:
  text: "Single-node performance, part 1: 121 queries vs DuckDB at SF100"
  link: /blog/2026/single-node-performance
---

In [Giving a query a heart monitor](/blog/2026/query-heart-monitor), the Q9 CPU curve had a flat stretch: CPU busy sat at about 6%, which is almost exactly 1/16. One core out of sixteen was working.

An aggregate curve tells you how busy the machine is. It can't tell you who is busy, or on whose behalf. In that post we found the cause by reading code, guessing, and checking, and traced it to a single-threaded scan while an aggregation was being prepared. This time we wanted the chart to answer the question directly, so the flow replay gained a per-thread CPU heat map. Below, the same Q9 is drawn twice from two real traces, once before the fix and once after.

## One row per thread

The sampler now adds a `threads` array to each frame's worker row. Each thread gets one entry: its name, its CPU busy for that frame, and the operator it is currently working for. CPU busy ranges from 0 to 1, where 1 means one full core. `op` is null while the thread is idle.

```json
{"t_ms":3831,"op":null,"cpu_busy":0.0623,"threads":[
  {"id":"main","cpu_busy":0.9968,"op":"n12"},
  {"id":"goose-worker-0","cpu_busy":0.0,"op":null}, …]}
```

The heat map lays those numbers out flat:

- Rows are threads. The top row is `main`. Below the dashed line are `goose-worker-0` through `goose-worker-15`, labelled w0 to w15
- Columns are frames. Both traces here use 20 ms frames
- Color is CPU busy. Slate blue is idle; amber, orange and red get closer to one full core
- When two frames are more than 1.5 × `sample_ms` apart, that is a gap. It is drawn hatched and never interpolated. The largest frame interval in these two traces is 22 ms and 23 ms, so there are no gaps

The `op` each thread reports also flows back onto the operator cards in the DAG. In the full replay, an operator with threads working on it turns warm and gets a small badge like "16t" for the number of threads on it right now. When only `main` is running and everything else is idle, the card is marked in a separate amber.

## Before: one hot row, sixteen cold ones

<ThreadHeatWidget>

Figure 1. Two real TPC-H Q9 (SF100) traces at 20 ms per frame. The page reads the JSONL files under <code>/samples/flow/</code> directly, with no interpolation. Both share one time axis, which is why the "after" strip is shorter. Tap or drag on the heat map to pick a thread and a moment; the readout below shows that thread's operator, plus every operator with threads on it at that moment and how many. The dashed box marks any run of 10 or more frames where only <code>main</code> is running, detected from the data by the page.

</ThreadHeatWidget>

Start with the trace from before PR #251. The first 3.8 seconds are ordinary parallel work. From 0.14 to 2.82 s, 16 rows are hot in every frame, scanning lineitem. From 3.35 to 3.81 s, 16 threads again build the hash table for orders.

Then, from 3,831 ms to 5,236 ms, 71 frames or 1,405 ms, the picture turns into one hot row and sixteen cold ones. `main` runs at CPU busy 0.965 to 0.997, median 0.997, and its `op` stays on n12, HashAggregate. All 16 goose-worker threads read 0.0 in every one of those 71 frames, and pool reserved stays at 8.85 GB. On the aggregate curve, the same stretch is a flat line at 0.060 to 0.062.

The heat map turns "1/16" into a full sentence: one thread, `main`, working under HashAggregate, saturating one core while everyone else waits.

Note that `op` says which operator a thread is working for, not which function it is in. The work under n12 here is the aggregation's preparation calling `Lookup::unique_integer_type()`, which scans the 150-million-row orders hash table on one thread to check whether the join key is unique. Cheaper structural checks, such as whether the query groups by that key at all, ran after it. PR #251 defers the scan until the structural checks pass. Q9 doesn't pass them, so the scan no longer runs.

## After: the flatline is gone

Switch to "After" or "Compare". In the same Q9, the 16 threads finish the orders hash table at 3,813 ms, and by the next frame (3,834 ms) the probe has started, with 15 workers already scanning partsupp. Across the whole trace, frames where only `main` runs never last more than one frame in a row.

Process wall time drops from 5,976.1 ms to 4,562.0 ms, 1,414 ms less (−23.7%), almost exactly the length of the 1,405 ms flatline. The trace shrinks from 295 frames to 224.

## What the sampler costs

At 20 ms per frame with per-thread data, on the same benchmark machine, Q9 with sampling on versus off measured −0.07%, slightly faster with it on. In other words, at this granularity we couldn't measure any slowdown from sampling.

## Record your own trace

Sampling is off by default and only starts when both environment variables are set:

```sh
GOOSE_FLOW_SAMPLE_MS=20 GOOSE_FLOW_SAMPLE_OUT=q9.flow.jsonl goose sql < q9.sql
```

Per-thread data is only recorded for local execution on platforms where thread CPU clocks are available (64-bit Linux and macOS). Elsewhere the `threads` field is simply omitted and the heat map does not appear. Once you have a file, open the [execution flow replay](/benchmarks/flow) and drop the `.jsonl` onto the page, or use "Load .jsonl".

The aggregate curve tells you something is wrong; the heat map tells you who. Both traces from this post are also presets in the replay, so you can compare them side by side there.

<p class="blog-foot">Trace data: <code>goose-flow-v0</code>, TPC-H SF100 Q9, ECS benchmark machine (16 cores), unbounded memory pool, <code>GOOSE_FLOW_SAMPLE_MS=20</code>, per-thread data in every frame (PR #255). "Before" is code from before #251 was merged (e99c5c41); "after" includes #251. Frame counts, timestamps, CPU busy and pool reserved are computed directly from the two JSONL files embedded in the page; wall times are the process wall times recorded for the same runs. Sampling overhead: same machine, Q9, 20 ms sampling on versus off. The heat map and operator-card heat landed in PR #262.</p>
