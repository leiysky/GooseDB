---
title: "Giving a query a heart monitor"
date: 2026-12-07
order: 3
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "13 min read"
tags: [execution, engineering, performance]
summary: "EXPLAIN ANALYZE gives totals, not the heartbeat. How we designed cumulative edge-flow sampling, measured its overhead, and caught a real single-threaded bug in TPC-H Q9."
translation: /zh/blog/2026/query-heart-monitor
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "How do we know it actually got faster?"
  link: /blog/2026/benchmark-faster
next:
  text: "Cardinality estimation: the annoying part of join ordering"
  link: /blog/2026/cardinality-estimation
---

One day we had a small thought: could we draw how data actually flows while a query runs? Which operator moves how many bytes at what moment, and how much is piling up in memory.

Our first reaction was that we already have that. It's called `EXPLAIN ANALYZE`. Q9 has 15 operators, and we can account for every row and every byte on every edge, exactly. Then we actually drew the trace, and it turned out `EXPLAIN ANALYZE` gives you the area under the curve, not the heartbeat. This post covers how we designed the sampling format, why it only stores cumulative counters, what the sampling itself cost, and the places where real TPC-H Q1 and Q9 traces disagree with the textbook.

## EXPLAIN ANALYZE gives you the area

Theory first. The textbook gives you two tools for watching a query: a cost model before it runs, and `EXPLAIN ANALYZE` after. Both deal in totals: rows out, bytes out, time spent, per operator.

Put mathematically, if r(t) is the flow on an edge, `EXPLAIN ANALYZE` reports ∫r(t)dt over the whole query. Integrals are lovely. Every conservation check depends on one. But an integral throws away the shape. A query whose heart stops for 3 seconds in the middle can have exactly the same integral as one that runs at an even pace. (Spoiler: Q9 on our development machine is the first kind.)

So we want r(t) itself, which means sampling over time.

## What does goose-flow-v0 look like?

It's deliberately boring: JSONL, one frame every 100 ms.

- A header line: `format`, `synthetic`, `query_hash` (an FNV-1a digest, so the SQL text is never stored), `commit`, `sample_ms`, `workers`, and the whole plan (nodes, children, pipeline ids)
- Operator rows: one per operator × worker, with cumulative `rows_in / rows_out / bytes_in / bytes_out`
- Worker rows (`op: null`): `mem_bytes`, `disk_bytes`, `s3_bytes_read`, `cpu_busy`, plus an optional `prefetch_bytes`

```json
{"t_ms":3805,"worker":"w0","op":"n9","kind":"HashJoin(lineitem)",
 "rows_in":34557354,"rows_out":14301537,"bytes_in":2444111436,"bytes_out":1274049199}
```

It's off by default. You need both `GOOSE_FLOW_SAMPLE_MS` and `GOOSE_FLOW_SAMPLE_OUT`. Set only the first and you get a warning and no sampling, rather than a surprise file in whatever directory you happened to be in.

One definition matters up front. `mem_bytes` is what the query's MemoryPool has reserved, which we label "pool reserved": hash tables, aggregation state, sort, exchange and spill buffers. It does not include streaming scan decode buffers, and it is not process RSS. That's how Q1 can decode 56.8 GB with a pool reserved peak of 3.05 MB.

Two design choices deserve their own section. Counters are only ever stored as cumulative values, and the viewer derives rates by subtracting adjacent frames. And if two frames are more than 1.5 × `sample_ms` apart, that's a gap. It gets drawn hatched and is never interpolated.

## Why only cumulative counters?

Recall Nyquist–Shannon<sup class="cite"><a href="#ref-1">[1]</a></sup>. Sampling every 100 ms is 10 Hz, so the highest frequency you can reconstruct is 5 Hz. Operators emit data in batches, though, so at millisecond scale r(t) is a square wave, far above 5 Hz. If each frame reads "the rate right now" (a gauge), you're sampling a high-frequency signal at 10 Hz and you get aliasing. You might read 0 every single time, or you might read ten times the average.

Differencing a cumulative counter is a different animal. (C(t₂) − C(t₁)) / (t₂ − t₁) is the exact mean of r(t) over the window. Signal-processing people call that a boxcar filter: low-pass first, then sample, which is precisely what anti-aliasing is supposed to do. You lose detail below 100 ms. **The window average is exact, and no byte goes missing.**

The difference gets starker when a sample is dropped. A gauge with a missing point can only interpolate and hope. A counter just subtracts at the next frame and knows exactly how much passed in those 200 ms. We still don't interpolate. The gap is hatched, which tells the reader honestly how far apart the frames were and admits we don't know what happened in between.

<HeartCounterWidget>

Figure 1. Illustrative, synthetic data: an operator emits one batch per period, each lasting 20 ms, averaging 1 GB/s (dashed line). Grey is the true rate, orange reads the instantaneous rate every 100 ms, blue steps come from differencing a cumulative counter. The default period is exactly 100 ms, so every gauge sample lands between batches and reads 0. Drag the period, then try dropping a sample.

</HeartCounterWidget>

## The monitor isn't free either

Physicists have long warned that measuring a thing disturbs it, and databases are no exception. The design doc set a hard bar: with 100 ms sampling on, Q1 and Q9 wall time may grow by no more than 1%.

The second revision, run cold on ECS in 3 alternating pairs, was genuinely free when off (Q1 +0.26%, Q9 −0.51%). With sampling on, Q1 came in at −0.25%, but Q9 was 1.25% slower (+52.3 ms, CPU +1.65%), and slower in all 3 pairs. Our rule was short: find where the overhead comes from, and if it's easy, fix it before merging.

There were two culprits:

- Every batch had `decoded_bytes()` computed twice per edge, once upstream for `bytes_out` and again downstream for `bytes_in`. Q9 has 15 operators, so that's twice the work for nothing
- Byte counting on string columns did two enum dispatches and an `is_null` check per row

The fixes were plain. ParquetScan already computes `decoded_bytes()` for the memory budget, so that number now gets passed downstream instead of recomputed, and the `match` moved out of the loop. In the third revision Q9's sampling overhead dropped to +0.01% (+0.34 ms, CPU −0.02%), Q1 to −0.18%, and the off state matched the baseline. **The cheapest measurement is a number you already computed.**

## Q1: one fat pipe

Start simple. Q1 has 4 operators, ParquetScan(lineitem) → HashAggregate → Project → Sort, and the trace runs 2.30 seconds over 24 frames (2.35 s process wall time).

The scan reads 591,599,349 rows, and 4.13 GB of compressed parquet decodes into 56.79 GB of columns, a 13.7× expansion. That's 24.7 GB/s of decoding on average, with the fastest 100 ms window hitting 25.1 GB/s, and CPU busy holding at 0.90–0.91 for the whole scan. All 56.8 GB flows into HashAggregate, and 4 rows come out. 512 bytes.

Pool reserved peaks at 3.05 MB. The textbook says hash aggregation memory scales with the number of groups, not the input, and Q1 has 4 groups, so a few MB is right. (Theory and reality, briefly on speaking terms.) For contrast, process RSS in the same run peaked at 315.9 MiB (about 331 MB), two orders of magnitude more. Pool reserved and RSS are not the same thing.

Q1 did set us one small puzzle. In 5 frames of this trace, HashAgg's `rows_in` exceeds the scan's `rows_out`. At first glance, rows appearing out of thin air. We counted: three of those frames are ahead by exactly 4,096 rows, one batch; one by 8,192, two batches; and one by 2,381, less than a batch.

The sampler reads counters one after another, so a frame is not a single instant. Downstream gets read a little later than upstream, and a batch or two slips through in between. Distributed-systems people will be thinking Chandy–Lamport and consistent snapshots. Our counters are monotonic, which makes life much easier: read downstream first, then upstream, and downstream can never exceed upstream. For now the viewer caps single-input rates at the upstream rate, and the final frame is still exactly conserved. **Counts in one frame are not counts from one instant.**

## Q9: expansion, contraction, and a flatline

Q9 is livelier: 15 operators, 7 pipelines, 5 hash joins, and a 4.13-second trace (4.18 s process wall time). The figure below uses the real JSONL from a cold run on our benchmark machine. All 43 frames are embedded in this page, with no interpolation or smoothing.

<HeartQ9ReplayWidget>

Figure 2. Real Q9 trace from our benchmark machine (SF100, cold read). Edge width shows byte rate on a log scale (10 MB/s to 10 GB/s, with a floor), and every edge rate is the upstream operator's <code>bytes_out</code> differenced between adjacent frames. The blue area at the bottom is pool reserved, the orange line is CPU busy; click or drag it to jump in time. Hover a node for its id and cumulative output.

</HeartQ9ReplayWidget>

First, a place where theory is exactly right. The textbook talks about pipeline breakers: a hash join's build side has to be fully materialized before probing can start, so the plan is cut at each breaker into pipelines that run in dependency order. Q9's probe pipeline goes from partsupp through joins on part, supplier, lineitem and orders, then a Project, into HashAgg, and it has to wait until all 5 hash tables exist. The trace shows it plainly. part builds at 0.1–0.2 s, nation and supplier share a single frame, lineitem scans from 0.2 to 2.90 s, orders from 3.20 to 3.41 s, and the probe doesn't start until 3.61 s, finishing at 4.13 s. Of 4.13 seconds, only the last half second actually flows.

Incidentally, the small builds (part, nation, supplier) finish within a frame or two. Nyquist again: anything shorter than 200 ms has no visible shape at 10 Hz. It shows up as a dot.

Now expansion. A cost model estimates join output as probe rows × average matches. In TPC-H, partsupp has SF × 800,000 rows and lineitem roughly SF × 6,000,000, so each (partkey, suppkey) matches 7.5 lineitem rows on average. In the trace, 4,351,914 probe rows go into the lineitem join and 32,636,547 come out. That's ×7.50. On rows, the theory is spot on.

Bytes are another matter. The same join turns 213.6 MB into 2.91 GB, ×13.6: 7.5 times the rows, and every row now carries lineitem's columns too. The frame at 3.8 s makes it concrete. partsupp emits 244 MB/s, the probe into the lineitem join is 376 MB/s, and out comes 5.12 GB/s. After the orders join it's 4.89 GB/s, Project drops the columns nobody needs and leaves 2.13 GB/s, and HashAgg finally folds all of it into 175 rows, 6.5 KB. Cost models count rows. Memory bandwidth bills by the byte. **The gap between theory and reality lives in how wide each row is.**

Then memory. While lineitem is being scanned, pool reserved tracks lineitem's output almost one to one: 2.46 GB reserved against 2.33 GB emitted at 2.80 s. After the lineitem scan it climbs in steps, 2.48 → 3.49 → 4.91 → 7.90 GB (with one brief dip along the way), peaking at 3.51 s. It then holds at 7.30 GB until the probe finishes and drops to zero in one go. Scans done, counters idle, memory still climbing: that looks like the hash tables themselves being built.

This is just Little's law<sup class="cite"><a href="#ref-2">[2]</a></sup>, L = λW, with bytes in place of requests: resident memory = inflow rate × residence time. Build-side data arrives early and has to stay until the last probe row is through, so W is essentially the rest of the query. The curve only goes up the stairs, never down. A hash join's memory bill is charged by how long you hold it.

And finally, the flatline. It isn't in the figure above, because we first saw it on a development machine. That machine had a different memory configuration: the direct-table cap was only 256 MiB, too small for the roughly 2.4 GB key span of orders, so the orders hash table fell back to a hashed index. In that trace, from 8.80 to 11.81 s, a full 3.01 seconds, CPU busy sits at 6%, not a single counter moves, and pool reserved doesn't budge from 8.85 GB. In `EXPLAIN ANALYZE`'s integral those 3 seconds get smeared into some operator's time and vanish. On the monitor they stand out, and 6% is exactly 1/16: one of 16 cores busy, the other 15 waiting.

That was enough to chase it. Between the orders hash table finishing its build and the main pipeline starting its 16 drivers, aggregation setup asks the orders table, twice and on a single thread, whether its join key is unique. On a hashed index, each pass walks all 150 million entries plus about 21 million collision links, roughly 1.5 s each. Both answers are then thrown away: Q9 doesn't group by that key, and orders contributes no string columns.

On the benchmark machine, with a large, bounded memory pool, orders gets an O(1) direct array and this step costs next to nothing. In the figure above, lineitem finishes at 2.9 s and the probe starts at 3.6 s, just 0.7 s later. The orders scan and build both fit in that gap; pool reserved rises to 7.90 GB and settles back to 7.30 GB, and CPU busy never drops below 0.5 in any frame, nowhere near 1/16. The probe and aggregation from 3.6 to 4.13 s then hold CPU busy at 0.94–0.95. There is no flatline anywhere in the figure.

The lesson for us: the same query can hide a bug under one memory configuration and show it under another. The fix moves the cheap structural checks (are we grouping by this key, are there string columns) to the front, so the hash table only gets scanned when the answer is actually used. It's still in progress, and it protects not just Q9 but any large join whose keys are wide and sparse enough to push the hash table onto a hashed index. The monitor's first real outing caught a real bug.

## What review taught us

The replay page went through several rounds of review. A few of the lessons are worth more than the code:

- A peak-flow KPI has to be a directed edge. The first version said "PEAK FLOW 3.98 GB/s", which was n12's input, larger than its upstream n11's 2.87 GB/s output, because the build side had been folded in. Multi-input joins need probe in and build in shown separately, and probe in must equal upstream output
- Bytes must be conserved. In the first sample, n10's `bytes_in` was 1,200 MB short of its two children combined, exactly 150M rows × 8 B, because build bytes were counted after the key columns had been pruned. Counting before pruning made every edge on all 15 operators exact to the byte
- Edge widths need a log scale. 2.87 GB/s and 161 MB/s drawn linearly on a short edge look identical; go logarithmic and give the thinnest edge a floor
- Mock data stays out of public navigation, even with a "simulated" banner. Readers remember the numbers, not the label
- In the end we concluded there was too much descriptive text and no visual focus. So the chart got a single headline, rates moved onto the edges, the KPIs went from four to two, and the explanations went into tooltips. The big text in the top right of Figure 2 is the result

## Afterword

Looking back, the three things most worth optimizing in Q9, one join inflating bytes 13.6×, a memory staircase up to 7.90 GB, and the 3-second single-threaded flatline on the development machine, are all invisible in the totals. The textbook didn't lie. It just didn't tell you everything. **You can't optimize what you can't see.**

Sampling is merged to main, and [One core out of sixteen: who is running?](/blog/2026/thread-heat) follows up with the before-and-after Q9 traces once the flatline fix and per-thread heat map landed. Next in the series, [Cardinality estimation: the annoying part of join ordering](/blog/2026/cardinality-estimation) looks at what happens before execution even starts — when the same TPC-H Q05 files produce row-count estimates 4,000× apart.

---

## References

<ol class="blog-refs">
<li id="ref-1">C. E. Shannon. <i>Communication in the Presence of Noise</i>. Proceedings of the IRE 37(1):10–21, 1949.</li>
<li id="ref-2">J. D. C. Little. <i>A Proof for the Queuing Formula: L = λW</i>. Operations Research 9(3):383–387, 1961.</li>
<li id="ref-3">TPC. <i>TPC Benchmark H Standard Specification</i>. <a href="https://www.tpc.org/tpch/">tpc.org/tpch</a></li>
</ol>
<p class="blog-foot">Trace data: <code>goose-flow-v0</code>, commit e99c5c41 (main), TPC-H SF100 Q1 / Q9, ECS benchmark machine (ecs.i4g.8xlarge, 16 physical cores, MemoryMax 96 GiB), cold reads (drop_caches=3 before each run), <code>GOOSE_FLOW_SAMPLE_MS=100</code>, one frame per 100 ms. The development-machine flatline numbers come from an earlier run and are cited in the text only. Overhead tests: ECS test machine, sampling change revision 3 (10ccb91c) against base 757eb321, cold reads, 3 alternating pairs, median.</p>
