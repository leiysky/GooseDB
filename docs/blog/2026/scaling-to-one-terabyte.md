---
title: "Performance, part 2: scaling 1 TB from one machine to an S3 cluster"
date: 2026-12-11
order: 8
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "12 min read"
tags: [benchmarks, distributed, performance, execution]
summary: "From SF100 to 1 TB (TPC-H SF1000, 6 billion lineitem rows across 770 Parquet shards): 346.10 s vs 419.49 s for DuckDB 2.0.1 on cold local NVMe (0.83×, 19 wins/tie of 22), and 288.06 s (4 minutes 48 seconds, zero spill, 25 cents of Spot compute) across 16 bare workers reading cold S3 Standard — all on the same commit."
translation: /zh/blog/2026/scaling-to-one-terabyte
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Does shuffle compression still pay for itself?"
  link: /blog/2026/shuffle-compression
---

In [part 1](/blog/2026/single-node-performance), one 16-core AWS `i8g.4xlarge` ran all 121 SF100 queries in 93.8 s; DuckDB 2.0.1 took 156.4 s. Now multiply the data by ten: TPC-H SF1000, 1 TB, six billion `lineitem` rows in 770 Zstandard Parquet shards, 231.0 GiB. The intuition is simple: multiply the times by ten and you're done.

The first run didn't get that far:

- Q08 and Q09: exited with `Too many open files` before producing a row
- Q16: a near-tie with DuckDB at SF100 (0.97×); now 34.64 s vs 3.92 s, 8.8× slower. It reads 1.80 GiB in total
- Q07: 67.93 GiB peak RSS, where DuckDB on the same machine in the same round used 10.82 GiB
- Q18 on S3: the slow shuffle through S3 finished with zero spill; the usually faster Direct TCP shuffle ran out of memory halfway

Four ways to fail, one cause: every cap was a wall with nothing behind it. The [series prologue](/blog/2026/why-we-build-goosedb) asked for "each step cheaper than the next, with an error only as the very last step." 1 TB tested that sentence word by word. Spoiler: **every cap needs a next step down.**

## How a 1.88 MiB miss snowballs into 68 GiB

This wall has already shown up twice in the series. In [the heart-monitor post](/blog/2026/query-heart-monitor), a 256 MiB direct-table cap on a dev box couldn't fit the `orders` key span, fell back to a hash index, and left a three-second 1/16 flatline. In [part 1](/blog/2026/single-node-performance), Q04's bitset needed 71.5 MiB against a 64 MiB cap and fell back to a much larger generic structure. Both times, the fix was to raise the cap until it fit.

SF1000 is the third time.

### 1,024 file descriptors

At SF100 each table is a handful of files; a scan opens them and holds on, and nobody notices. At SF1000 the four big tables are split 128 ways, and seven-table Q08 touches all 770 files. The adaptive `O_DIRECT` path that arrived with `io_uring` in part 1 can also hold a buffered and an `O_DIRECT` descriptor for the same file at once. Linux's default soft limit is 1,024.

The fix is a bounded descriptor pool under the random-read layer: Clock second-chance eviction, in-flight `pread`s and `io_uring` submissions pinned by reference count, idle handles closed and transparently reopened on next use. Open handles no longer grow with shard count.

### Q07: off by 1.88 MiB

Q07 and Q04 look nothing alike, yet the same constant stops both: `16 MiB`.

Do the arithmetic first. `customer` has 150 million rows with a dense `c_custkey`. A zero-false-positive existence bitset needs `1.5e8 / 8 = 18.75 MB`, or `17.88 MiB`. The runtime-filter budget was hardcoded at `16 MiB`. It missed by `1.88 MiB`.

Here is what that miss costs. Q07's plan joins `customer ⋈ nation` first, leaving about 12 million rows, then pushes a runtime filter onto `orders` and prunes 92% of 1.5 billion rows. Once `16 MiB` rejected `17.88 MiB`, the old code had no fallback. It skipped the pushdown, and not one of those 1.5 billion rows was pruned.

Then the optimizer made it worse. The [cardinality post](/blog/2026/cardinality-estimation)'s rule — "when you don't know the NDV, price it high" — charged the multi-way join subtree a harmonic-number risk premium of `H(1.5e8) ≈ 19.4×`. On Q05 that rule had turned 6.4 GB of spill into zero. On Q07 it priced the filtered branch above a raw scan of `orders`, so all 1.5 billion unpruned rows landed on the hash-join build side. That is where 67.93 GiB came from. **The same "price it high" rule that saved Q05 pushed Q07 off the cliff.**

Q10 and Q22 took another branch of the same cap: `17.88 MiB` missed the parallel exact bitset and fell back to building an overloaded Bloom filter on one thread, leaving another single-core tail.

### Q04: same query, same wall

Q04 hits the mirror-image half. 57 million filtered `orders` rows semi-join 3.7 billion `lineitem` rows. The build belongs on the small side, but with no right semi-join operator the engine couldn't flip it, so it pushed an overloaded Bloom filter onto `lineitem` instead, and that filter was also capped at `16 MiB`: 57 million keys at 2.35 bits each, yielding a 40%–80% false-positive rate under a fixed hash count. Billions of rows slipped through into the build side (where DuckDB in the same pair needed just 5.17 GiB). There the integer bitset needed `750 MB` (`715.3 MiB`), hit the `256 MiB` ceiling, and fell back to a generic hash set. The result: 54.35 GiB and 25.02 s.

Does `715.3 MiB` look familiar? In part 1, Q04's bitset needed `71.5 MiB`, just over a `64 MiB` cap, and raising the cap to `256 MiB` looked like plenty of headroom. Ten times the data turned `71.5` into `715.3`: same query, same wall.

So this time the cap doesn't just go up. Multiplying it by ten only moves the wall from 1 TB to 10 TB, and in a 2–4 GiB container an auxiliary bitset that takes a few hundred MiB forces the main hash table to spill early. Bounded fast paths are fine. Two things were wrong: the cap was detached from the query memory pool, and past the cap there was a cliff instead of a step.

The steps look like this. Runtime-filter budgets scale with the query memory pool. When an exact bitset doesn't fit, the filter drops to a parallel cache-blocked Bloom filter; under tighter budgets it sheds bits per key smoothly, never dropping to zero or to one thread. Local inner-join build sides flip by estimated bytes, and upstream build keys on multi-hop join chains move to a compact, spillable layout. Result: Q07 peak RSS drops from 67.93 to 22.66 GiB, Q08 drops to 5.88 GiB, and Q21 drops from 34.03 to 18.48 GiB, nearly half.

Q04 goes further. With a native right semi-join, the build moves to the 57 million `orders` rows behind a ~7 MiB atomic match bitmap, and 3.7 billion `lineitem` rows stream past without a single row materialized. Result: 54.35 → 4.35 GiB, 25.02 → 7.95 s.

### Q16: one DISTINCT hoards 118 million rows

Q16's 8.8× slowdown had two causes. The first was in aggregation: under bounded-memory protection, the old grouping operator saw `DISTINCT` and kept all 118 million raw input rows in memory (~10 GiB), plus dedup sets for 445,000 groups across 16 threads, then fell back to a single-threaded merge at the high-water mark. The second was in filtering: a chained `NOT LIKE` and `NOT IN` blocked dictionary propagation, so aggregation chewed through variable-width strings the whole way.

The fix is two changes. Single-column `COUNT(DISTINCT)` becomes a streaming two-stage dedup: drop duplicate `(group, value)` pairs batch by batch inside L2-sized radix partitions without hoarding a single raw row, then combine by group. Dictionary codes now pass through compound filters. Result: 34.64 → 3.18 s, peak RSS 20.06 → 4.48 GiB.

## Single-node 1 TB: 346 s vs 419 s

With the steps in place, back-to-back cold-cache pairing across all 22 queries on a 16-core `i8g.4xlarge` lands as follows (full setup and reproduction details in the footnote):

| Metric (TPC-H SF1000, 22 queries) | GooseDB | DuckDB 2.0.1 | GooseDB / DuckDB |
|---|---:|---:|---:|
| Total wall time (22 queries) | 346.10 s | 419.49 s | 0.83× |
| Per-query wall-time geometric mean | — | — | 0.82× |
| Queries faster or tied | 19 / 22 | 3 / 22 | — |
| Total CPU time (user + system) | 4,481.6 core-s | 5,795.6 core-s | 0.77× |
| Physical NVMe bytes read | 920.2 GiB | 1,130.0 GiB | 0.81× |
| Suite-wide max peak RSS | 59.39 GiB (Q09) | 96.95 GiB (Q21) | 0.61× |
| Heavy aggregation peak RSS: Q18 | 10.62 GiB | 80.80 GiB | 0.13× |
| Heavy join peak RSS: Q21 | 18.48 GiB | 96.95 GiB | 0.19× |
| Total bytes spilled across suite | 0.00 GiB | 0.01 GiB | — |

346.10 s against 419.49 s: 0.83× on total time and 0.82× on the per-query geometric mean. That is slightly narrower than the 0.75× TPC-H ratio at SF100 (31.8 vs 42.3 s), but with ten times the data the gap mostly held. CPU is 22.7% lower, NVMe reads are 209.8 GiB lower, and not one byte spilled. The memory gap grew: DuckDB reached 96.95 GiB on Q21 (spilling a little), 80.80 GiB on Q18, and 57.44 GiB on Q13; GooseDB used 18.48, 10.62, and 25.10 GiB (GooseDB's own suite-wide peak was six-table Q09 at 59.39 GiB, against 65.38 GiB for DuckDB in the same pair).

One number deserves its own paragraph. Across different allocations of the same Spot instance type, the same DuckDB 2.0.1 running the same 22 queries ranged from 415.69 s to 492.84 s (this unified-commit run landed at 419.49 s), an 18.6% swing. This is "the machine changes underneath you" from [the benchmarking post](/blog/2026/benchmark-faster), scaled up to the cloud. Every number and ratio in the table above therefore comes from back-to-back alternating pairs on the same machine in the same round. At 1 TB each query got one pair rather than the three that post asks for, so single-pair results carry single-pair noise.

<ScaleSingleNodeWidget>

Figure 1. Per-query comparison across all 22 TPC-H SF1000 queries on one 16-core AWS `i8g.4xlarge` (cold NVMe). The default view sorts by wall-time ratio against DuckDB 2.0.1 (dashed line at 1.0× = tie; 19 faster or tied, 3 slower). Switch to "Peak RSS" to compare memory watermarks, or "1 TB Cliff Before/After" to inspect convergence from the unadapted baseline (orange) to the final build (blue).

</ScaleSingleNodeWidget>

Of the three queries above 1.0× at the right edge of Figure 1, two sit inside noise: Q10 is 19.46 vs 19.44 s (+0.02 s, 1.001×) and Q07 is 20.98 vs 20.90 s (+0.08 s, 1.004×), while Q09 is a dead heat at 35.15 vs 35.15 s (0.9999×). Q20 flipped cleanly into a win (16.04 vs 19.58 s, 0.82×) once membership filters propagated across flipped inner joins. The only real loss is Q08: 28.42 vs 23.26 s (1.22×). Memory (5.88 vs 5.71 GiB) and disk reads (13.9% lower) are fine, but two things aren't: CPU is still up 30.2 core-seconds (381.7 vs 351.5) across the multi-way probe chain even after sharding join builds into L2-resident 512-way flat CSR buckets, and average active cores are lower, 13.4 vs 15.1. Cache misses keep cores busy; they don't idle them. What the missing 1.7 cores are waiting on is a question for the [thread heatmap](/blog/2026/thread-heat). Q07 is essentially tied on time but still uses twice DuckDB's memory in that pair (22.66 vs 10.79 GiB): without exact NDVs, the join risk model still has slack.

## Moving to S3: 8 MiB, one slot, and 100,000 GETs

The same 770 files go into S3 Standard in `us-east-1`, unchanged, read directly by four stateless `i8g.xlarge` workers (4 cores and 32 GiB each, still 16 cores in total) over a regional Gateway Endpoint. Three things change:

- A random read goes from ~100 µs on local NVMe to a multi-millisecond HTTP `Range` request
- Runtime filters have to be serialized across stage boundaries on the network
- Pipelined upstream and downstream stages share one memory pool in the same process

Each change hit a problem.

### A slot that ranks filters by key count

Local filter budgets now followed the memory pool, but filters crossing the network still had an `8 MiB` serialization cap: at ~2.2 bits per key under a fixed hash count, a Bloom filter stops filtering much beyond ~31 million keys. Worse, each target column had one slot, and a new filter replaced the old one if it had more keys, not if it rejected more rows.

Q09 shows where that rule leads. `lineitem` first receives an `l_partkey` filter that rejects 94.55% of rows. Then another branch delivers an `l_suppkey` filter that rejects about 1%, but it has more keys, so it wins the slot. 151.2 GiB that should have been dropped at the scan went onto the network. The same problems sent 281.9 GiB of shuffle across Q05's four workers, spilled 271.2 GiB, and took 317.5 s; Q21 hit the 420 s timeout.

The fix: raise the cap to `128 MiB` with lock-free shared-atomic construction, replace the single slot with multiple slots ordered by measured rejection rate and evaluated with short-circuiting, and push cross-stage filters into co-partitioned right-side scans.

The next wall appeared right away. Two workers sent `128 MiB` filter frames back to the coordinator at the same time: `2 × 128 MiB` plus a 3.8 KiB header. The coordinator's RPC receive pool was hardcoded at `256 MiB`. It was over by 3.8 KiB.

Stage replies are now charged to the owning query's memory pool, and the fallback receive pool scales with host memory. Result: Q05 shuffle drops from 281.9 to 20.9 GiB (13.5× less) and wall time from 317.5 to 65.2 s; Q09 sends 96.2 GiB less; Q21 finishes in 103.7 s.

### Q19: the same QD1 wall

Same full scan of the 164.8 GB `lineitem` table, same near-zero shuffle: Q06 takes 22.2 s, Q19 takes 229.6 s, and Q19 shuffles all of 20 MiB. Where did two hundred seconds go?

The S3 request logs have the answer. Q19's predicate is a chain of `OR`s that barely lines up with page min/max bounds, so 0% of pages get pruned. Yet for every row group, the scanner still requested each filter column's `ColumnIndex`, then the larger `OffsetIndex`, one at a time at queue depth 1. 128 files, 48,900 row groups, nearly 100,000 small GETs: roughly two hundred seconds of waiting on round trips.

The [prefetch post](/blog/2026/prefetch) measured QD1 on a local disk: 67.5 µs per 4 KiB read, 59 MB/s per stream, and concluded that the cost is the count. On S3 it is the same wall, except each round trip now costs milliseconds instead of tens of microseconds.

The second problem was in prefetch. Static selectivity estimated fewer than one surviving row per row group for this compound predicate, so the prefetcher left the projected columns out, planning to fetch them only if rows actually survived. Every row group did have survivors, so every row group paid for a synchronous follow-up `Range` request.

Both now run on live feedback. `PageIndex` probing reads the lightweight `ColumnIndex` first and fetches `OffsetIndex` only when pages can be pruned; after 16 consecutive row groups prune nothing, it stops probing. Once the scan sees real survival rates cross a threshold, withheld columns go back into the prefetch set and the prefetch byte quota grows. Three scheduling changes go with it: compute threads are separated from the async I/O runtime, scan cursors yield every `2.5 ms`, and row groups that are already prefetched get consumed first. Result: 229.6 → 37.4 s. **If you can't guess it right, stop guessing and measure.**

## Q18: the slow one passes, the fast one crashes

The third change, stages sharing one memory pool, produced an odd result on Q18 (~33.6 GiB across stages). The default pool is half of RAM, 15.4 GiB per worker (logged in decimal as `16.51 GB`). S3 shuffle: 199.9 s, zero spill. Direct TCP: out of memory halfway through.

The slow one passed and the fast one crashed. Why?

The [heart-monitor post](/blog/2026/query-heart-monitor) used Little's law on hash-join memory: resident memory = arrival rate × time held. **Memory is billed by how long you hold it.** The two shuffles differ entirely in time held. With S3, Stage 1 writes every partition to S3, tears down its operators, and returns all its memory before Stage 2 starts; the stages never overlap, and each gets the whole pool. With Direct TCP, the stages run at the same time to skip the storage round trip: Stage 1's streaming partial aggregation holds nearly half the pool, Stage 2's final aggregation builds into the same pool, and the network receiver keeps allocating decode frames.

Three tenants in one pool means a big bill. What actually crashed the query was an interface: the network decoder charged the shared pool, but when an allocation failed, it wasn't wired to the operators' spill arbiter. Just on the other side of that boundary, hash tables held gigabytes of spillable partitions; the decoder couldn't see them and gave up.

The fix lifts the spill arbiter to the local job. Upstream and downstream operators, inbound decode buffers, and the buffers used when peers replay spilled partitions all join one eviction loop, and coalesced replay drops to single-chunk reads under pressure. Streaming partial aggregation is capped at `64 MiB` per thread and flushes early when pool headroom falls below `25%`.

Q18 no longer crashes, and the rerun is revealing. On four `i8g.xlarge` workers with 24 GiB query pools (where Direct TCP finishes all 22 queries in 1,410.85 s): Direct TCP spills 39.9 GiB and takes 411.9 s; S3 shuffle spills nothing and takes 122.4 s, 3.37× faster.

Under tight memory, object storage becomes an elastic buffer between stages. That is the class of design DuckDB Scales took in the prologue: every stage exchange goes through object storage, and workers never talk to each other. If that wins by 3.37× under tight memory, do workers need direct connections at all?

There's one way to find out: add machines.

## 4 → 8 → 16

The testbed moves to AWS `i8g.2xlarge`: 8 physical cores, 64 GiB RAM, a 52 GiB query pool, ~11.9 Gbps measured multi-flow throughput between nodes, still reading the same 770 files directly from S3 Standard. At 4, 8, and 16 nodes, the same machines run all 22 queries twice: once over Direct TCP with the per-link adaptive compression from [the last post](/blog/2026/shuffle-compression), and once entirely through S3 Standard.

| Cluster size (direct S3 Standard) | Physical cores / RAM | Q01 (6B-row scan) | Per-query median (Direct TCP) | 22-query total (Direct TCP / local spill) | 22-query total (S3 object shuffle / GET ops) |
|---|---:|---:|---:|---:|---:|
| `4 × i8g.2xlarge` | 32 cores / 256 GiB | 21.67 s | 26.99 s | 719.70 s (11.1 GiB) | 923.62 s (31.6k GETs) |
| `8 × i8g.2xlarge` | 64 cores / 512 GiB | 12.56 s | 15.09 s | 438.78 s (0.0 GiB) | 543.11 s (46.1k GETs) |
| `16 × i8g.2xlarge` | 128 cores / 1 TiB | 7.08 s | 10.33 s | **288.06 s (0.0 GiB)** | 440.67 s (101.3k GETs) |

<ScaleClusterCurveWidget>

Figure 2. Measured scaling across 4 (32 cores), 8 (64 cores), and 16 (128 cores) AWS `i8g.2xlarge` (Graviton4) workers reading TPC-H SF1000 (1 TB, 770 Parquet shards) directly from S3 Standard. The first two views compare Direct TCP adaptive shuffle (solid blue), pure S3 object-store shuffle (dashed orange), and ideal `1/N` linear scaling from the 4-node baseline (dashed gray); switch to "S3 Request Fan-out" to inspect how `GET` requests diverge from flat `PUT` counts while total read volume stays constant (~129 GiB).

</ScaleClusterCurveWidget>

At 4 nodes the Q18 paradox is still there: Direct TCP spills 0.94 GiB and takes 101.47 s; S3 spills nothing and takes 93.02 s. Core-scaled adaptive LZ4 already shrinks wire traffic from 233.1 GiB down to 95.7 GiB and keeps suite-wide local spill down to 11.10 GiB; across all 22 queries, S3 is already 28.3% behind.

At 8 nodes, aggregate memory doubles and Direct TCP's spill drops all the way to 0.00 GiB. The full suite falls from 719.70 s to 438.78 s (1.64×, 82% linear efficiency), the per-query median from 26.99 s to 15.09 s (89% efficiency), and Q01's six-billion-row scan from 21.67 s to 12.56 s (1.73×, 86% efficiency). On Q18 at 8 nodes, S3 object shuffle with hedged tail reads still edges Direct TCP (45.20 vs 52.62 s), yet across all 22 queries S3 trails by 23.8%.

Sixteen nodes: 288.06 s (4 minutes 48 seconds) — genuinely inside five minutes, and faster than single-node local NVMe at 346.10 s. That took eight times the cores, so it isn't a fair comparison; the next section breaks that down. What matters more is that these 16 machines had nothing on their local disks. Zero bytes spilled, and the per-query median is 10.33 s. Q01 pulls six billion rows from S3 and aggregates them in 7.08 s, 848 million rows per second; lighter Q06 takes 5.35 s, 1.12 billion rows per second. Q18 also flips cleanly at 16 nodes: Direct TCP finishes in 27.70 s against 28.86 s for S3.

From 8 to 16 nodes the gain is 1.52× (2.50× over 4 nodes, 62% linear efficiency). With 128 shards per large table, each node gets 8 files per table at 16 nodes. More than half the queries now finish in 3–10 s, where S3 first-byte round trips, stage barriers, and Parquet's own format tax — tail Thrift footer reads, two-hop `PageIndex` fetches, and full-block Zstandard decompression — take a growing share. Q20 is the example: 29.84 s at 8 nodes, 25.00 s at 16, closing in on the floor of stage latency and metadata round trips. Heavy queries keep falling: Q18 to 27.70 s, Q09 to 25.01 s, Q21 to 25.36 s.

The S3-shuffle curve bends the other way: even with OpenDAL read tail-cut hedging bringing 16-node S3 shuffle down to 440.67 s, its gap behind Direct TCP still widens from 23.8% at 8 nodes to 53.0% at 16. Because per-core effective object-store throughput sits well below the 279 MB/s/core break-even line derived in the last post, LZ4 stays on the whole way and compresses 284 GiB of raw shuffle payload down to ~127 GiB; switch Figure 2 to "S3 Request Fan-out" and the reason it still falls behind is the prefetch post's law again: **the bytes didn't change; the request count tripled.**

From 4 to 16 nodes, the compressed shuffle read back from S3 stays near 129 GiB (128.3 → 128.5 → 129.3 GiB), and coalesced `PUT`s rise only 8.4% (26,530 → 28,747). Per-partition `GET`s climb from 31,619 to 101,277 (3.20×), shrinking the average read from `4.16 MiB` to `1.31 MiB`. `N` producers and `N` consumers splitting the same data generate requests that grow with `N²`. At 16 nodes, six-table Q09 alone issues 17,157 GETs and stalls at 54.72 s (barely moving from 60.55 s at 8 nodes), against 25.01 s over Direct TCP.

The bill is per request too. At public `us-east-1` S3 Standard prices (`$0.005` per 1,000 PUTs, `$0.0004` per 1,000 GETs), one 16-node S3-shuffle pass costs `$0.184` in shuffle requests alone (`28,747 / 1,000 × $0.005 + 101,277 / 1,000 × $0.0004`), nearly half of that run's 7.3 minutes of Spot compute (`~$0.38`); Direct TCP has no such line item. [The last post](/blog/2026/shuffle-compression) ended by noting that once shuffle moves onto object storage, "the request-coalescing math gets reshuffled." This is that math. S3 Express One Zone would shorten first-byte waits (at directory-bucket storage and request prices), but `N²` is object-store shuffle's own cap, and it needs its own next step: two-tier shuffle coalescing inside the engine to merge fragmented fetches back into large reads. That step hasn't been built yet.

## What the headline doesn't tell you

Sixteen nodes beat one machine with eight times the cores. 288.06 s vs 346.10 s is 128 cores against 16; counted in provisioned core-seconds, the cluster spent 6.66× as much. The point isn't that object storage beats NVMe — it's that data living in object storage no longer has to be copied onto local disks first.

On the same 16 cores, distribution still costs plenty. Four `i8g.xlarge` workers reading S3 take 1,410.85 s for the 22 queries while one machine reading local NVMe takes 346.10 s, a 4.1× gap (partly 24 GiB tight-memory spill, partly S3 reads and network exchange, not yet decomposed); [the last post](/blog/2026/shuffle-compression) measured a similar boundary cost at SF100 (165.03 vs 111.19 s). The prologue worried that a query might drop off a cliff when crossing from single-node to distributed execution. It still drops, just not as far. Q20 is even slower on 128 cores than on one machine (25.00 vs 16.04 s): each extra stage in its multi-level semi-join chain adds an S3 first-byte round trip that extra machines cannot hide.

Three measurement caveats belong in plain view as well. Single-node 1 TB ran one cold pair per query across hosts that drift by 18.6%, so single-node ratios hold strictly within a round; 25 cents covers the 4 minutes and 48 seconds of Spot instance compute for the Direct TCP 1 TB pass (at `~$0.196` per node-hour on `i8g.2xlarge`; the full ~15-minute session including boot, registration, the back-to-back S3-shuffle pass, and teardown ran about 80 cents, excluding source-scan S3 GETs); and the [cardinality post](/blog/2026/cardinality-estimation)'s closing question on how bad NDV estimates shift broadcast-versus-shuffle choices hasn't been broken out here, nor have the nastier 99 queries of TPC-DS.

## Nothing left behind

Figure 2 in [the prologue](/blog/2026/why-we-build-goosedb) was labeled "illustrative, not measured": as data grows, the same query should shift gears smoothly instead of hitting a wall. Its numbers came from a toy model. This post's Figure 2 is measured.

Sixteen `i8g.2xlarge` instances boot with empty local disks. No warm page cache, no caching tier, no standing metadata cluster, no separately billed directory buckets, and no multi-thousand-core fleet. S3 Standard holds 770 ordinary Zstandard Parquet files; each machine holds one `goose` binary.

Four minutes and forty-eight seconds later, all 22 queries are done. Six billion rows stream from cold object storage through memory across heavy aggregations and six-table joins, zero bytes spill, and every result matches DuckDB row for row. The same machines then run the S3-shuffle comparison, confirm that no object is left under the scratch prefix, and terminate. Those under-five minutes over 1 TB carry a 25-cent compute bill. Once the machines are gone, the account holds no standing node and no byte of intermediate state.

The prologue asked whether object storage could be as fast as a local disk. On the same 16 cores, not yet: 1,410 s against 346. On 128 empty Spot cores, for 25 cents, yes.

It also asked whether a memory limit could be a promise rather than a cliff. Q07 came back from 67.93 GiB to 22.66 GiB, Q04 from 54.35 GiB to 4.35 GiB, and Q18 went from crashing halfway to spilling safely under tight memory and finishing with zero spill once scaled out. None of the caps went away. Hitting one now means stepping down, not falling.

The same SQL takes 346 s on one machine's local NVMe and 288 s on sixteen empty machines over S3, with identical answers row for row. Not one character of SQL changed; only how many machines sat underneath and where the data lived. The prologue ended on a wish to "just write SQL." At 1 TB, that wish has its first measurement.

Yet from the first post through this ninth one, every change has lived inside the engine — how bytes are prefetched, estimated, budgeted, and shuffled — while not a single byte sitting in S3 was touched. Those 770 files still carry the baggage of HDFS in 2013: Thrift footers at the tail, two-hop page indexes, and Zstandard pages that must be decompressed whole before a single predicate runs. Even carrying that format tax, 128 cores over plain S3 Standard brought 1 TB inside five minutes.

And at the bottom of Figure 3 in the prologue, one row is still blank.

Next stop: 10 TB (`SF10000`, 60 billion `lineitem` rows) — still on plain S3 Standard, still under the same open Apache Iceberg table, with that blank row finally filled in.

<p class="blog-foot">All measurements ran on unshared AWS Spot instances in <code>us-east-1</code> under Ubuntu 24.04 (Linux 7.0, swap disabled) with every single-node and distributed run built from the exact same GooseDB commit <code>6177eea9</code> for Graviton4 <code>neoverse-v2</code>. Both single-node and distributed suites queried the exact same TPC-H SF1000 dataset (770 Zstandard Parquet files totaling 231.0 GiB / 248,038,134,579 bytes, 5,999,989,709 <code>lineitem</code> rows, row-group size <code>122,880</code>, Q11 fraction <code>1e-7</code> per spec). Single-node benchmarks ran on <code>1 × i8g.4xlarge</code> (16 physical cores, 128 GiB RAM, local Nitro Gen3 NVMe on XFS, default <code>ulimit -Sn = 1024</code>), comparing out-of-the-box GooseDB against DuckDB <code>2.0.1</code> at 16 threads and a 96 GiB memory limit in fresh processes after <code>posix_fadvise(DONTNEED)</code> and <code>mincore()</code> verified zero resident pages across one alternating back-to-back pair per query (pairing harness documented in the <a href="/benchmarks/reproduce">Reproduce guide</a>). Multi-node scaling and shuffle comparisons ran on same-AZ <code>4 / 8 / 16 × i8g.2xlarge</code> clusters (8 physical cores, 64 GiB RAM, 52 GiB query memory pool, ~11.9 Gbps measured sustained inter-node bandwidth, Spot billing rate ~<code>$0.196</code>/node-hour) reading the same 770 Parquet files directly from S3 Standard over a regional S3 Gateway Endpoint, with all 154 single-node and distributed query runs verified row by row against DuckDB 2.0.1 (<code>1e-9</code> absolute, <code>1e-10</code> relative tolerance).</p>
