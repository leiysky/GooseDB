---
title: "Performance, part 2: scaling 1 TB from one machine to an S3 cluster"
date: 2026-12-11
order: 8
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "14 min read"
tags: [benchmarks, distributed, performance, execution]
summary: "Moving from SF100 to SF1000 (1 TB, 6 billion lineitem rows across 770 Parquet shards): 393.05 s vs 492.84 s for DuckDB 2.0.1 on one 16-core AWS i8g.4xlarge (0.80×, 20 of 22 wins), then scaling those exact same files directly off S3 Standard across 4, 8, and 16 Graviton4 workers from 742.94 s down to 307.20 s (2.42×, 5.1 min, zero spill) while comparing Direct TCP and pure S3 object-store shuffle."
translation: /zh/blog/2026/scaling-to-one-terabyte
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Does shuffle compression still pay for itself?"
  link: /blog/2026/shuffle-compression
---

The first time we pushed TPC-H from 100 GB to 1 TB (SF1000, six billion `lineitem` rows in 770 Parquet shards), a runtime filter that missed its `16 MiB` budget by 1.88 MiB drove Q07 to a 67.93 GiB memory peak. On multi-node S3, Q18 finished with zero spill over slower S3 object-store shuffle and ran out of memory over faster Direct TCP streaming shuffle. **Every cap needs a next step down.**

At the end of [part 1](/blog/2026/single-node-performance), we left two questions open — tenfold scale on one machine and stateless scale-out directly against object storage — and this post answers both on the same files. Those 770 Zstandard Parquet shards total 231.0 GiB (248.0 GB). On a single 16-core AWS `i8g.4xlarge` reading cold from local NVMe, GooseDB runs all 22 queries in 393.05 s against 492.84 s for DuckDB 2.0.1 — 0.80× total wall time and 0.80× per-query geometric mean (1.25× faster), winning 20 of the 22 queries with zero bytes spilled. Put those exact 770 files into an S3 Standard bucket in `us-east-1` and point `4 → 8 → 16` stateless `i8g.2xlarge` workers (32 → 64 → 128 physical Graviton4 cores) straight at them, and Direct TCP adaptive shuffle brings the 22-query total from 742.94 s down to 409.26 s (1.82× speedup, 91% linear efficiency) and then 307.20 s (5.1 minutes for the full 1 TB suite, 2.42× over 4 nodes / 60% linear efficiency, zero local spill), while pure S3 object-store shuffle on the identical clusters lands at 957.89 → 591.77 → 516.73 s.

## One machine at 1 TB: `i8g.4xlarge` vs DuckDB 2.0.1

The cold-cache pairing protocol follows part 1, scaled up tenfold. Each of the four large tables (`lineitem` at 5,999,989,709 rows / 164.8 GB, `orders` at 1.5B rows / 42.5 GB, `partsupp` at 800M rows / 28.1 GB, and `customer` at 150M rows) is split into 128 shards at a row-group size of `122,880`, totaling 770 Zstandard Parquet files across all eight tables (with Q11's fraction scaled to `0.0001 / 1000 = 1e-7` per the TPC-H spec). Everything runs on one 16-core AWS `i8g.4xlarge` (Graviton4 Neoverse-V2, 128 GiB RAM, local Nitro Gen3 NVMe on XFS, Ubuntu 24.04, swap disabled) under Linux's default soft descriptor limit (`ulimit -n = 1024`). Both engines get 16 threads and a 96 GiB memory limit; every run starts a fresh process after evicting all input files via `posix_fadvise(DONTNEED)` and verifying zero resident pages with `mincore()`, executing one back-to-back cold pair per query (alternating which engine runs first across odd and even queries) and verifying row-by-row output parity.

Pairing matters even more on Spot capacity. Across separate Spot allocations over two days, the same untouched DuckDB 2.0.1 binary drifted from 415.69 s to 492.84 s on the 22-query total (18.6%), driven by NVMe and noisy-neighbor differences between hosts. Back-to-back pairs on one host keep within-round ratios clean; across rounds, absolute seconds still move with the host allocation.

| Metric (TPC-H SF1000, 22 queries) | GooseDB | DuckDB 2.0.1 | GooseDB / DuckDB |
|---|---:|---:|---:|
| Total wall time (22 queries) | 393.05 s | 492.84 s | 0.80× |
| Per-query wall-time geometric mean | — | — | 0.80× |
| Queries with lower wall time | 20 / 22 | 2 / 22 | — |
| Total CPU time (user + system) | 5,090.9 core-s | 7,031.1 core-s | 0.72× |
| Physical NVMe bytes read | 920.2 GiB | 1,112.7 GiB | 0.83× |
| Suite-wide max peak RSS | 59.39 GiB (Q09) | 96.94 GiB (Q21) | 0.61× |
| Heavy aggregation peak RSS: Q18 | 10.62 GiB | 80.94 GiB | 0.13× |
| Heavy join peak RSS: Q21 | 18.47 GiB | 96.94 GiB | 0.19× |
| Total bytes spilled across suite | 0.00 GiB | 0.02 GiB | — |

Against SF100 on the same instance type (where the 22 TPC-H queries came in at 0.75×, 31.8 vs 42.3 s), multiplying the dataset by ten lands at 0.80× overall: GooseDB uses 27.6% fewer CPU core-seconds and reads 17.3% fewer physical bytes off NVMe (192.5 GiB less disk traffic). The memory gap on heavy queries becomes much easier to see at 1 TB. DuckDB reaches 96.94 GiB on Q21 (spilling slightly), 80.94 GiB on Q18, and 57.52 GiB on Q13; GooseDB finishes those same three queries in 18.47 GiB (5.2× less), 10.62 GiB (7.6× less), and 23.97 GiB (2.4× less).

<ScaleSingleNodeWidget>

Figure 1. Per-query comparison across all 22 TPC-H SF1000 queries on one 16-core AWS `i8g.4xlarge` (cold NVMe). The default view sorts by wall-time ratio against DuckDB 2.0.1 (dashed line at 1.0× = tie; 20 wins, 2 losses). Switch to "Peak RSS" to compare memory watermarks, or "1 TB Cliff Before/After" to see how the initial 1 TB exploratory run (orange, including two `EMFILE` crashes and an 8.84× outlier on Q16) converged to the final curve (blue).

</ScaleSingleNodeWidget>

The orange points on Figure 1's third tab are what broke on the first 1 TB run. Here they are, one at a time.

## From 100 GB to 1 TB: hard caps and cliff fallbacks

Halfway through triaging the first SF1000 profile, we stopped to ask an obvious question: since so many of these regressions tripped an internal `16 MiB` or `256 MiB` cap, why not multiply the constants by 32 and go home?

Because multiplying a hardcoded ceiling only moves the cliff from SF1000 to SF10,000, while quietly hurting 2–4 GiB multi-tenant containers today — let one operator carve off a few hundred megabytes for an auxiliary bitmap and the hash table doing the real work gets forced to spill early. Bounded fast paths (zero-hash direct arrays, zero-false-positive integer bitsets) earn their keep. Two things were wrong in our old limits: the ceilings were absolute constants detached from the query's memory pool, and stepping past a ceiling had no intermediate rung, dropping straight into a single-threaded or unpruned slow lane.

All three single-node failures below have that shape.

### 770 shards meet `ulimit -n = 1024`

The earliest failure didn't even need a profiler. At SF100 each table fit into a handful of files, so holding open file descriptors until a scan finished never registered. At SF1000, 128 shards per large table meant 7-table Q08 touched 770 files and 6-table Q09 touched 641; factor in dual buffered and `O_DIRECT` descriptors on adaptive local I/O paths, and round one died immediately with `Errno 24 (Too many open files)` under Linux's default `ulimit -n = 1024` while DuckDB on the same host finished cleanly.

We decoupled logical file shards from live OS file descriptors by placing a bounded Clock second-chance descriptor pool underneath the random-access file layer. Active `pread` and `io_uring` submissions pin their slot by reference count; idle descriptors are evicted and transparently reopened on demand. Whether a table is split into seven hundred shards or seventy thousand, open descriptors stay inside a small fixed pool.

### How a 16 MiB filter cap drives a 68 GiB memory peak

The two scariest memory numbers from round one were Q07 at 67.93 GiB (DuckDB needed 10.82 GiB in that pair) and Q04 at 54.35 GiB (DuckDB needed 5.17 GiB, and we ran 2.25× slower). On the surface those queries look unrelated. Underneath, both ran into the same `16 MiB` wall.

Check the key spans. At SF1000, `customer` has 150 million rows, so a dense existence bitset over `c_custkey` needs `1.5e8 / 8 = 18.75 MB` (`17.88 MiB`) — just `1.88 MiB` past that old `16 MiB` runtime-filter budget from the opening paragraph. Meanwhile `o_orderkey` spans 6 billion values sparsely, needing `750 MB` (`715.3 MiB`) for a range bitset, well past an old `256 MiB` existence-bitset cap.

On Q07, the execution plan expected to build `customer ⋈ nation` (~12M surviving rows) first and push a runtime filter down to prune 92% of the 1.5 billion `orders` rows. When `17.88 MiB` missed the `16 MiB` budget, the fallback simply abandoned pushdown and pruned 0% of `orders`. Over in the optimizer, a harmonic-number uncertainty penalty on multi-way joins lacking exact NDVs (`H(1.5e8) ≈ 19.4×`) priced the filtered join branch higher than an unfiltered scan of `orders`, placing all 1.5 billion raw `orders` rows onto the hash-join build side and driving peak RSS to 67.93 GiB.

Q04 hit the symmetric half of the trap: 57M filtered `orders` rows semi-joining 3.7B filtered `lineitem` rows. Lacking a native right semi-join operator, the engine couldn't build on the smaller left input; it fell back to pushing a truncated `16 MiB` Bloom filter (~2.35 bits per key across 57M keys, yielding 40%–80% false positives under a fixed hash count), leaking billions of `lineitem` rows into the build side, where the `256 MiB` bitset cap rejected the `715.3 MiB` integer bitset and forced a generic hash set that burned 54.35 GiB and 25.02 s. Q10 and Q22 hit a variant of the same trap: once `17.88 MiB` missed the parallel exact bitset, integer semi-join filtering dropped into an old single-threaded overloaded Bloom builder, wasting several seconds on one core and leaking 7 GiB of extra rows downstream, while Q03 stalled on a single-threaded unique-integer key scan across 146M keys.

Replacing fixed constants with pool-proportional budgets and parallel, cache-local fallbacks brought the whole group down together:

1. Runtime filter budgets now scale proportionally with the query memory pool; when an exact bitset doesn't fit, the builder steps down to a parallel cache-blocked Bloom filter, shrinking bits-per-key smoothly under tight memory rather than dropping to zero or falling back to one core. Paired with byte-aware local inner-join build-side flipping, Q07's peak RSS dropped 3.0× to 22.65 GiB while wall time beat DuckDB in its pair (0.94×), and Q03, Q05, Q10, Q12, and Q22 all flipped from `1.14×–1.34×` losses into `0.76×–0.95×` wins.
2. Adding a native right semi-join operator lets Q04 build on the 57M `orders` rows with a ~7 MiB atomic matched-row bitmap while streaming 3.7B `lineitem` rows past it with zero `lineitem` materialization; Q04 peak RSS fell 12.5× to 4.35 GiB and wall time dropped to 8.77 s (vs 14.06 s for DuckDB in the final pair, 0.62×).
3. Moving upstream build-side join keys on multi-hop join chains to a compact spill-safe layout cut Q08's peak RSS from 30.40 GiB on round two down to 5.87 GiB (matching DuckDB's 5.71 GiB) and nearly halved Q21's peak RSS again from 34.03 GiB to 18.47 GiB.

### Q16 and the 8.84× `COUNT(DISTINCT)` cliff

The wildest runtime outlier on round one was Q16. It reads just 1.80 GiB from disk and tied DuckDB at 0.97× at SF100, yet at SF1000 it suddenly took 34.64 s against 3.92 s for DuckDB in that round (8.84× slower), ate 20.06 GiB of RAM, and kept an average of only 6.5 of 16 physical cores busy.

Two separate blind spots piled onto the same query. Whenever bounded-memory spill protection was enabled, our grouping operator reacted to any `DISTINCT` aggregate by hoarding all 118M raw input rows in memory (~10 GiB) alongside 445,000 per-group hash sets across 16 threads (~20 GiB), then dropping into single-threaded merge evaluation the moment memory crossed its high-water mark. At the same time, Q16's compound `p_brand <> ...`, `p_type NOT LIKE ...`, and `NOT IN` subquery filter chain stopped dictionary metadata propagation cold, leaving low-cardinality brand and type columns as variable-width strings all the way through aggregation.

We replaced single-column `COUNT(DISTINCT)` with a streaming two-stage radix-partitioned hash deduplication — eliminating duplicate `(group, value)` pairs batch by batch inside L2-friendly partitions with zero raw-row hoarding before counting per group — propagated dictionary codes across compound filters and `NOT IN` nodes, and parallelized UTF-8 dictionary encoding with a fast width pre-scan. In the final run, Q16 fell to 3.68 s (a 9.4× speedup, beating DuckDB's paired 4.93 s at 0.75×), and peak RSS dropped to 4.52 GiB, under a third of DuckDB's 14.58 GiB.

## Moving 1 TB to S3 across multiple workers: three different walls

Once a single 16-core machine ran 1 TB cleanly off local NVMe, we pointed stateless worker clusters straight at the same 770 Parquet files in S3 Standard.

Moving to multi-node S3 changed three things at once: random reads went from ~100 µs on NVMe to multi-millisecond HTTP `Range` GETs, join runtime filters had to cross stage boundaries over the network, and overlapping upstream and downstream stages shared one worker's memory pool. On our first `4 × i8g.xlarge` S3 run (16 physical cores total, 32 GiB RAM per node), each change broke something.

### Cross-stage filters: an 8 MiB wire cap and bad filters evicting good ones

Even after single-node runtime filter budgets scaled with the memory pool, cross-stage filters serialized over the network still carried an `8 MiB` wire cap (at ~2.2 bits/key under a fixed hash count, an overloaded Bloom filter rapidly loses selectivity past ~31M keys) and kept only one filter slot per target column — picking the survivor by raw key count rather than how many rows it actually rejected.

At 1 TB, those two assumptions flooded the network. Q05 pushed 281.9 GiB of raw shuffle data across four small nodes (212.0 GiB on the wire after adaptive compression) and spilled 271.2 GiB to local disk, taking 317.5 s; Q03 shuffled 131.0 GiB and spilled 120.7 GiB; Q21 hit our 420 s timeout. Q09 was the clearest example: `lineitem` received two cross-stage filters from separate dimension stages. The `l_partkey` filter rejected 94.55% of rows (passing 5.45%); moments later, an `l_suppkey` filter arrived that passed ~99% of rows, carried a higher raw key count, and overwrote the selective `l_partkey` filter — dumping 151.2 GiB onto the shuffle network that should have been dropped at the scan.

We raised the cross-stage filter ceiling to `128 MiB` backed by lock-free shared-atomic Bloom construction, switched target columns to multi-slot filter sets ordered by observed rejection rate with short-circuit evaluation, and extended cross-stage pushdown into co-partitioned right-hand scans. Raising that ceiling immediately exposed another hardcoded constant hiding in RPC transport: the first time two workers finished a stage together and returned `128 MiB` filter payloads side by side (`2 × 128 MiB + 3.8 KiB` envelope), they exceeded an old `256 MiB` process-wide RPC receive pool on the coordinator. Charging stage replies directly against the owning query's memory pool — and scaling the fallback process receive pool with host RAM — cut shuffle volume sharply across the final `4 × i8g.xlarge` rerun (24 GiB query pool per worker): Q05 raw shuffle fell 13.5× to 20.9 GiB (spill 271.2 → 11.4 GiB, wall time 317.5 → 65.2 s, 4.9× faster); Q03 shuffle fell 11.4× to 11.5 GiB (spill 120.7 → 2.4 GiB, 104.5 → 51.4 s); Q04 shuffle dropped from 29.4 to 2.2 GiB with zero spill; Q09 shed 96.2 GiB of shuffle traffic (151.2 → 55.0 GiB, 204.5 → 135.5 s); and timed-out Q21 finished in 103.7 s with verified output parity.

### Tens of thousands of serial `PageIndex` reads on S3

Another pair of numbers from that first S3 run looked flat-out broken. Q06 and Q19 both scan the 164.8 GB `lineitem` table with negligible shuffle; Q06 finished in 22.2 s, while Q19 — shuffling just 20 MiB — dragged on for 229.6 s, over ten times slower.

Object-store request logs pointed to two interactions specific to high-latency storage. Q19 filters by a disjunctive `OR` bundle that barely aligns with page min/max bounds, pruning 0% of pages; yet on every row group across 128 files (48,900 row groups total), the scanner issued queue-depth-1 serial GETs for both the compact `ColumnIndex` and the much bulkier `OffsetIndex` of every filter column, burning roughly two hundred seconds in round-trip handshakes across tens of thousands of tiny reads. Compounding the stall, pessimistic static selectivity on compound predicates predicted `< 1` surviving row per row group, convincing the prefetcher to hold projected output columns out of its coalesced lookahead batch for lazy fetching — which degraded into synchronous per-row-group `Range` reads when every row group actually produced surviving rows.

We closed both static assumptions with online feedback: `PageIndex` probing now reads `ColumnIndex` first, touches `OffsetIndex` only when pages actually prune, and trips a circuit breaker after 16 consecutive row groups yield 0% page pruning; similarly, once observed row survival crosses threshold, live scan feedback promotes withheld output columns back into subsequent coalesced prefetch windows and scales the prefetch byte quota in lockstep. Three scheduling changes landed alongside them: separating compute threads from the async I/O runtime, yielding scan cursors cooperatively every `2.5 ms` batch quantum, and using a ready-first work-stealing queue to consume already-prefetched row groups ahead of slow S3 shards. On the final `4 × i8g.xlarge` rerun, Q19 dropped from 229.6 s to 37.4 s (6.1× faster, zero spill).

### Why Q18 passed on S3 object-store shuffle and OOMed on Direct TCP

That brings us back to the opening anomaly. Q18 moves roughly 33.6 GiB across stages: on round one under the default half-RAM worker pool (15.4 GiB, reported as `16.51 GB` in the error log), S3 object-store shuffle finished it in 199.9 s with zero spill, whereas Direct TCP streaming shuffle ran out of memory halfway through.

The stage lifetimes explain it. Under S3 object-store shuffle, Stage 1 writes every partition file to S3, exits, and frees every byte of its memory before Stage 2 starts; the two stages run strictly back to back, each using the worker's entire memory pool alone. Under pipelined Direct TCP shuffle, Stage 1 and Stage 2 overlap in time to skip the storage round trip: Stage 1's streaming partial hash aggregation holds nearly half the pool batching groups while Stage 2's final hash aggregation builds into the same pool and inbound network traffic allocates shuffle decode buffers on top. Although the external stream decoder charged the shared memory pool, an allocation refusal there wasn't wired into the operator-level spill arbiter — only an interface boundary separated them, leaving the decoder to die out of memory right next to gigabytes of spillable hash partitions nobody asked to flush.

Elevating the spill arbiter to the local job level wired overlapped upstream and downstream operators, inbound shuffle decode buffers, and spilled-partition replay buffers into one shared eviction loop: memory pressure on any path can now wake stateful aggregations or joins in the same job to spill (with coalesced replay stepping down to single-chunk reads under pressure), backed by a `64 MiB` per-thread cap on streaming partial aggregation and proactive flushing once pool headroom dips below `25%`.

On the final `4 × i8g.xlarge` regression (with the per-worker pool raised to 24 GiB, where Direct TCP finished all 22 queries in 1,410.85 s), rerunning Q18 produced a revealing contrast. Direct TCP completed safely in 411.9 s by writing 39.9 GiB of local spill; on the exact same four small workers, S3 Standard object-store shuffle — because its two stages never share the 24 GiB pool at the same instant — finished in 122.4 s with 0.00 GiB of local spill, beating Direct TCP by 3.37×. When worker memory is tight relative to overlapped aggregation stages, object storage acts as an elastic stage-isolation buffer. How that trade-off flips once per-node memory and core count scale up is what the next experiment measures.

## Scaling 4 → 8 → 16 nodes on S3: Direct TCP vs object-store shuffle

Running distributed analytics entirely through object storage has come back into fashion: no worker-to-worker connections, every shuffle stage written to buckets (often S3 Express One Zone), in exchange for stateless task retries and clean stage boundaries.

Because GooseDB implements both per-link adaptive Direct TCP shuffle (covered in [our previous post](/blog/2026/shuffle-compression)) and pure S3 object-store shuffle inside the same execution engine, we measured both side by side across `4 → 8 → 16` AWS `i8g.2xlarge` workers (8 physical Graviton4 cores, 64 GiB RAM, 52 GiB query memory pool, ~11.9 Gbps measured sustained inter-node bandwidth) reading the exact same 1 TB Parquet dataset directly from S3 Standard. At 16 nodes (128 cores / 1 TiB RAM), per-core data volume sits at `~8 GB/core` nominal (`1.80 GiB/core` compressed Parquet).

| Cluster size (direct S3 Standard) | Physical cores / RAM | Q01 (6B-row scan) | Per-query median (Direct TCP) | 22-query total (Direct TCP / local spill) | 22-query total (S3 Object Shuffle / GET ops) |
|---|---:|---:|---:|---:|---:|
| `4 × i8g.2xlarge` | 32 cores / 256 GiB | 21.41 s | 28.27 s | 742.94 s (46.9 GiB) | 957.89 s (31.6k GETs) |
| `8 × i8g.2xlarge` | 64 cores / 512 GiB | 11.10 s | 14.47 s | 409.26 s (1.0 GiB) | 591.77 s (46.0k GETs) |
| `16 × i8g.2xlarge` | 128 cores / 1 TiB | 7.40 s | 10.71 s | **307.20 s (0.0 GiB)** | 516.73 s (101.1k GETs) |

<ScaleClusterCurveWidget>

Figure 2. Measured scaling across 4 (32 cores), 8 (64 cores), and 16 (128 cores) AWS `i8g.2xlarge` (Graviton4) workers reading TPC-H SF1000 (1 TB, 770 Parquet shards) directly from S3 Standard. The first two views compare Direct TCP adaptive shuffle (solid blue), pure S3 object-store shuffle (dashed orange), and ideal `1/N` linear scaling from the 4-node baseline (dashed gray); switch to "S3 Request Fan-out" to inspect how `GET` requests climb against flat `PUT` counts while total read volume stays constant (~129 GiB).

</ScaleClusterCurveWidget>

Going from 4 to 8 nodes (32 → 64 cores), Direct TCP cuts 22-query total wall time from 742.94 s to 409.26 s (`742.94 / 409.26 = 1.82×`, 91% linear scaling efficiency), drops the per-query median from 28.27 s to 14.47 s (1.95×, 98% efficiency), and takes Q01's 6-billion-row S3 scan from 21.41 s down to 11.10 s (1.93×, 96% efficiency). Doubling aggregate cluster RAM from 256 to 512 GiB also eliminates nearly all local spill from the 4-node run (46.89 GiB down to 1.00 GiB on Q09 alone), giving Q18 a super-linear 2.12× speedup (100.64 → 47.54 s) where Direct TCP retakes the lead over same-cluster S3 object-store shuffle (49.68 s).

Scaling from 8 to 16 nodes (128 cores / 1 TiB) brings the Direct TCP 22-query total down to 307.20 s (5.1 minutes end to end, 2.42× over 4 nodes / 60% linear efficiency, and 4.59× faster than the 16-core `4 × i8g.xlarge` baseline of 1,410.85 s) with 0.00 GiB spilled across every query; Q01 drops to 7.40 s (2.89× over 4 nodes / 72% efficiency, scanning and aggregating 811 million rows per second off S3 Standard), and compute-lighter Q06 finishes in 5.96 s (1.01 billion rows per second). The suite-wide step from 8 to 16 nodes bends to 1.33× for a visible reason in the per-query distribution: with 128 Parquet shards per large table, each worker at 16 nodes owns just 8 files per table, and over half the suite now finishes in 3–11 s (median 10.71 s), where fixed multi-stage S3 first-byte round trips and stage barriers occupy a larger share of runtime — most visibly on Q20's multi-stage semi-join chain (28.84 s at 8 nodes vs 29.15 s at 16), while compute- and shuffle-heavy queries keep scaling down (from 4 to 16 nodes, Q18 speeds up 3.45× to 29.18 s, Q12 2.93× to 10.10 s, Q22 2.84× to 3.29 s, Q21 2.66× to 26.45 s, and Q09 2.60× to 25.74 s).

Comparing Direct TCP and pure S3 object-store shuffle on the identical clusters shows the crossover just as clearly. At 4 nodes, S3 object shuffle finishes all 22 queries in 957.89 s with zero local spill — a 28.9% premium over Direct TCP, and still 14.8% faster on Q18 thanks to stage memory isolation (85.74 vs 100.64 s); on scan-bound Q01 (7.52 vs 7.40 s at 16 nodes) and Q06 (6.11 vs 5.96 s), the two modes are practically tied. As cluster width grows, however, pure object-store shuffle falls progressively further behind Direct TCP: `+28.9%` at 4 nodes widens to `+44.6%` at 8 nodes (591.77 vs 409.26 s) and `+68.2%` at 16 nodes (516.73 vs 307.20 s).

The "S3 Request Fan-out" view in Figure 2 shows why. Across 4, 8, and 16 nodes, total compressed shuffle bytes read back from S3 stay flat (128.5 → 128.6 → 129.5 GiB), and coalesced writer `PUT` calls rise by just 8.4% (26,533 → 27,245 → 28,765); consumer `GET` requests, by contrast, jump 3.21× from 31,550 to 46,009 to 101,145, shrinking the average S3 read from `4.17 MiB` (`128.49 GiB / 31,550`) down to `1.31 MiB` (`129.49 GiB / 101,145`). Slicing the same intermediate volume across `N` producers and `N` consumers trends toward `O(N²)` smaller partition fetches: at 16 nodes, six-table Q09 alone issues 17,195 S3 GETs (taking 67.44 s vs Direct TCP's 25.74 s), while under S3 shuffle Q10 (11,433 GETs, 43.87 → 66.10 s from 8 to 16 nodes) and Q22 (5,691 GETs, 19.39 → 30.06 s) actually run slower on 16 nodes than on 8. At S3 Standard's public `us-east-1` rates (`$0.005` per 1,000 PUTs, `$0.0004` per 1,000 GETs), one 22-query S3-shuffle run on 16 nodes spends `$0.184` on shuffle requests alone (`28,765 / 1,000 × $0.005 + 101,145 / 1,000 × $0.0004`), roughly 40% of that run's 8.6-minute (516.73 s) Spot compute bill (`~$0.45`). Direct TCP finishes in 5.1 minutes (`~$0.27` Spot compute) and pays none of it.

## What the headline leaves out

On single-node 1 TB, GooseDB still trails DuckDB 2.0.1 on two of the 22 queries. The larger loss is Q08 (34.18 s vs 27.23 s, 1.26×): peak memory is down to 5.87 GiB (vs 5.71 GiB) and physical NVMe reads are 13.6% lower (77.6 vs 89.8 GiB), but multi-join probing burns 28.2 extra core-seconds of CPU (456.9 vs 428.7 core-s) at lower average core concurrency (`456.9 / 34.18 = 13.4` active cores vs DuckDB's `428.7 / 27.23 = 15.7`), combining for the 6.95 s wall-time gap. Our hash aggregation already uses 256-way L2-resident lock-free radix partitions, whereas single-node hash join still probes a single flat power-of-two table whose random-access cache and TLB misses bite harder across tens of millions of keys. The smaller loss is Q20 (20.50 s vs 19.40 s, 1.06×), where GooseDB uses less RAM (1.46 vs 2.51 GiB) and 17.6% less disk I/O (61.6 vs 74.7 GiB) while spending 28.1 extra core-seconds in filter and semi-join probing (301.5 vs 273.4 core-s). On single-node memory, GooseDB's suite-wide peak (59.39 vs 96.94 GiB) and heavy queries (Q18, Q21, Q13) sit far below DuckDB, yet Q07 still takes 22.65 GiB against DuckDB's 10.79 GiB and Q03, Q05, Q10, and Q12 run 0.6–1.2 GiB higher, leaving room to tighten join-ordering risk penalties when exact NDVs are absent.

Two scope boundaries apply as well. Part 1 covered all 121 TPC-H and TPC-DS queries at SF100; at SF1000, we took the 22 TPC-H queries end to end from cold local NVMe to 16-node S3 clusters first, with the 99-query TPC-DS 1 TB suite queued up next. Our object-store shuffle baseline also runs straight on standard S3 over a free VPC Gateway Endpoint rather than lower-latency S3 Express One Zone directory buckets: Express buckets would trim first-byte latency off those hundred thousand small partition GETs (while adding directory-bucket storage and request fees of their own), though scaling pure object-store shuffle cleanly to wider clusters ultimately calls for two-tier shuffle coalescing inside the engine to merge `O(N²)` small fetches back into coarse reads.

A `16 MiB` filter cap, an `8 MiB` wire slot, and a `1024`-descriptor soft limit survived hundreds of 100 GB runs without a sound. Ten times the rows snapped all three. TPC-H's 22 queries are the well-mannered half of analytical benchmarks; when the 99 TPC-DS queries move to 1 TB, other constants will snap too.

<p class="blog-foot">All measurements ran on unshared AWS Spot instances in <code>us-east-1</code> under Ubuntu 24.04 (Linux 7.0, swap disabled) with GooseDB compiled for Graviton4 <code>neoverse-v2</code>. Both single-node and distributed suites queried the exact same TPC-H SF1000 dataset (770 Zstandard Parquet files totaling 231.0 GiB / 248,038,134,579 bytes, 5,999,989,709 <code>lineitem</code> rows, row-group size <code>122,880</code>, Q11 fraction <code>1e-7</code> per spec). Single-node benchmarks ran on <code>1 × i8g.4xlarge</code> (16 physical cores, 128 GiB RAM, local Nitro Gen3 NVMe on XFS, default <code>ulimit -Sn = 1024</code>), comparing out-of-the-box GooseDB against DuckDB <code>2.0.1</code> at 16 threads and a 96 GiB memory limit in fresh processes after <code>posix_fadvise(DONTNEED)</code> and <code>mincore()</code> verified zero resident pages across one alternating back-to-back pair per query. Multi-node scaling and shuffle comparisons ran on same-AZ <code>4 / 8 / 16 × i8g.2xlarge</code> clusters (8 physical cores, 64 GiB RAM, 52 GiB query memory pool, ~11.9 Gbps measured sustained inter-node bandwidth) reading the same 770 Parquet files directly from S3 Standard over a regional S3 Gateway Endpoint, with every single-node and distributed output verified row by row against DuckDB 2.0.1 (<code>1e-9</code> absolute, <code>1e-10</code> relative tolerance).</p>
