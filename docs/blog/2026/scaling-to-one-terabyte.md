---
title: "Performance, part 2: scaling 1 TB from one machine to an S3 cluster"
date: 2026-12-11
order: 8
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "12 min read"
tags: [benchmarks, distributed, performance, execution]
summary: "Scaling from SF100 to 1 TB (TPC-H SF1000, 6 billion lineitem rows across 770 Parquet shards): dissecting the single-node and distributed cliffs past tenfold scale, beating DuckDB 2.0.1 at 393.05 s vs 492.84 s on cold local NVMe, and clearing all 22 queries straight off cold S3 Standard across 16 bare Spot workers in 5 minutes 7 seconds for 27 cents."
translation: /zh/blog/2026/scaling-to-one-terabyte
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Does shuffle compression still pay for itself?"
  link: /blog/2026/shuffle-compression
---

In [part 1](/blog/2026/single-node-performance), a single 16-core AWS `i8g.4xlarge` ran all 121 TPC-H and TPC-DS queries at SF100 (100 GB) in 93.8 s against 156.4 s for DuckDB 2.0.1, winning all 367 cold-cache pairs. With vectorized operators, hash-table layouts, and `io_uring` direct reads already in place, scaling the exact same engine tenfold onto TPC-H SF1000 (1 TB, six billion `lineitem` rows across 770 Zstandard Parquet shards totaling 231.0 GiB) looks on paper like wall times should simply scale by ten.

An unadapted SF100 baseline breaks that assumption on the first pass. Out of 22 queries, Q08 and Q09 abort with `Too many open files` before producing a row; Q16 — a 1.80 GiB scan that sat at 0.97× of DuckDB at SF100 — jumps to 34.64 s against 3.92 s, nearly nine times slower; Q07 climbs to 67.93 GiB of peak RSS while DuckDB on the same host uses 10.82 GiB. Point multiple stateless workers at those 770 files in S3 Standard, and Q18 adds an even sharper anomaly: slower S3 object-store shuffle finishes cleanly with zero spill, whereas faster Direct TCP streaming shuffle aborts out of memory mid-query.

Every one of those failures comes down to the same structural rule in the engine: **every cap needs a next step down.** Tracing how those cliffs emerge across single-node execution, remote S3 scanning, and pipelined distributed shuffle shows how one stateless binary moves from failing on file descriptors to clearing 1 TB of cold S3 data across 16 bare Spot nodes in five minutes.

## How a 1.88 MiB miss snowballs into 68 GiB of RAM

The shallowest break sits at the file-descriptor layer. At SF100 each table spans only a handful of files, so keeping descriptors open for the life of a scan never approaches OS limits. At SF1000, four large tables split into 128 shards each force seven-table Q08 to touch all 770 files, and adaptive local I/O paths occasionally hold buffered and `O_DIRECT` descriptors simultaneously, exhausting Linux's default `ulimit -n = 1024` soft limit. Placing a bounded Clock second-chance descriptor pool underneath the random-access file layer — pinning active `pread` and `io_uring` submissions by reference count and evicting or reopening idle descriptors transparently — decouples open OS handles from shard count completely.

Far more consequential are the memory spikes: 67.93 GiB on Q07 and 54.35 GiB on Q04 (where DuckDB uses 5.17 GiB in the same pair and runs 2.25× faster). The two queries share almost no SQL structure, yet both profiles stall against the same `16 MiB` constant.

The key-span arithmetic at SF1000 lays out the chain. `customer` has 150 million rows, so a zero-false-positive existence bitset over `c_custkey` requires `1.5e8 / 8 = 18.75 MB`. In binary units that is `17.88 MiB` — exceeding the hardcoded `16 MiB` runtime-filter budget by `1.88 MiB`. On the other side, `o_orderkey` spans 6 billion values sparsely, requiring `750 MB` (`715.3 MiB`) for a range bitset, well above an existing `256 MiB` existence-bitset ceiling.

That `1.88 MiB` miss triggers a cascade. On Q07, the physical plan builds `customer ⋈ nation` (~12M surviving rows) first in order to push a runtime filter down and prune 92% of the 1.5 billion `orders` rows. Once `17.88 MiB` misses the `16 MiB` budget, the old fallback abandons pushdown altogether and leaves all 1.5 billion `orders` rows unpruned. Over in the optimizer, a harmonic-number uncertainty penalty on multi-way joins lacking exact NDVs (`H(1.5e8) ≈ 19.4×`; see [cardinality estimation](/blog/2026/cardinality-estimation)) prices the filtered join subtree higher than a raw scan of `orders`, placing all 1.5 billion unpruned `orders` rows onto the hash-join build side and driving peak RSS to 67.93 GiB.

Q04 hits the symmetric half of the trap: 57M filtered `orders` rows semi-joining 3.7B `lineitem` rows. Without a native right semi-join operator, the engine cannot build on the smaller table; instead it pushes a truncated `16 MiB` Bloom filter (~2.35 bits per key across 57M keys, yielding 40%–80% false positives under a fixed hash count) that leaks billions of `lineitem` rows into the build side, where the `256 MiB` ceiling rejects the `715.3 MiB` integer bitset and falls back to a generic hash set consuming 54.35 GiB and 25.02 s. Q10 and Q22 hit a related branch of the same limit: once `17.88 MiB` misses the parallel exact bitset, integer semi-join filtering drops into a single-threaded overloaded Bloom builder, creating a single-core bottleneck while leaking unpruned rows downstream.

Multiplying `16 MiB` and `256 MiB` by 32 does not fix the underlying design. In part 1 at SF100, Q04's integer bitset needed `71.5 MiB`, barely missing an earlier `64 MiB` cap, and raising that cap to `256 MiB` looked like ample headroom; tenfold data turned `71.5 MiB` into `715.3 MiB` and hit the exact same wall again. Inflating static byte ceilings merely shifts the cliff from 1 TB to 10 TB while penalizing 2–4 GiB multi-tenant containers, where an auxiliary bitmap claiming a few hundred megabytes forces the primary hash table to spill early. Bounded fast paths earn their keep; the defect was detaching their ceilings from the query memory pool and omitting an intermediate rung before single-threaded or unpruned execution.

With a complete degradation ladder in place, runtime filter budgets scale proportionally with the query memory pool, stepping down from an exact bitset to a parallel cache-blocked Bloom filter and shrinking bits-per-key smoothly under tight memory rather than dropping to zero or one core. Combined with byte-aware local inner-join side flipping and compact spill-safe retention for upstream build-side keys on multi-hop join chains, Q07 peak RSS drops 3.0× to 22.65 GiB, Q08 falls to 5.87 GiB, and Q21 drops by nearly half to 18.47 GiB.

Q04 shows the cleanest structural gain. Adding a native right semi-join operator moves the build onto the 57M `orders` rows behind a ~7 MiB atomic matched-row bitmap while streaming 3.7B `lineitem` rows past it without materializing a single row: peak RAM drops from 54.35 GiB to 4.35 GiB (12.5× lower), and wall time falls from 25.02 s to 8.77 s.

Q16's 8.84× regression likewise stems from a cliff fallback paired with blocked metadata propagation. Under bounded-memory spill protection, the old grouping operator reacted to any `DISTINCT` aggregate by materializing all 118M raw input rows in memory (~10 GiB) alongside 445,000 per-group hash sets across 16 threads, dropping into single-threaded merge evaluation once memory crossed its high-water mark — while Q16's compound `NOT LIKE` and `NOT IN` filter chain blocked dictionary propagation and forced variable-width strings through aggregation. Replacing single-column `COUNT(DISTINCT)` with streaming two-stage radix-partitioned deduplication — eliminating duplicate `(group, value)` pairs batch by batch inside L2-friendly partitions with zero raw-row hoarding — and propagating dictionary codes across compound filters brings Q16 from 34.64 s down to 3.68 s and cuts peak RSS from 20.06 GiB to 4.52 GiB.

## Single-node 1 TB: 393 s vs 493 s

With those fallback rungs in place, full cold-cache pairing across all 22 queries on a 16-core `i8g.4xlarge` lands as follows (setup and reproduction details in the footnote):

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

Single-node 1 TB settles at 393.05 s against 492.84 s: 0.80× total wall time and 0.80× per-query geometric mean (1.25× faster), holding steady near the 0.75× TPC-H ratio at SF100 on the same instance type (31.8 vs 42.3 s), while burning 27.6% less CPU and reading 17.3% fewer physical bytes off NVMe (192.5 GiB saved) with zero spill. Heavy-query memory efficiency widens at 1 TB: DuckDB reaches 96.94 GiB on Q21 (spilling slightly), 80.94 GiB on Q18, and 57.52 GiB on Q13, while GooseDB finishes those three in 18.47 GiB (5.2× less), 10.62 GiB (7.6× less), and 23.97 GiB (2.4× less).

Cloud benchmarking at 1 TB also highlights an important measurement property: across separate Spot instance allocations of the identical `i8g.4xlarge` SKU, an untouched DuckDB 2.0.1 binary drifted from 415.69 s to 492.84 s on the 22-query sum (an 18.6% swing driven by underlying NVMe and host-level variance). Back-to-back pairing on the same host cancels drift within a run; comparisons across separate allocations must compare within-round ratios rather than subtracting raw seconds across hosts.

<ScaleSingleNodeWidget>

Figure 1. Per-query comparison across all 22 TPC-H SF1000 queries on one 16-core AWS `i8g.4xlarge` (cold NVMe). The default view sorts by wall-time ratio against DuckDB 2.0.1 (dashed line at 1.0× = tie; 20 wins, 2 losses). Switch to "Peak RSS" to compare memory watermarks, or "1 TB Cliff Before/After" to inspect convergence from the unadapted baseline (orange) to the final build (blue).

</ScaleSingleNodeWidget>

Two queries on the right edge of Figure 1 sit above the 1.0× tie line. Q20 (20.50 vs 19.40 s, 1.06×, close enough on a single cold pair to sit near normal run-to-run jitter) uses less memory and 17.6% less disk I/O while spending 28.1 extra core-seconds in filter and semi-join probing. The clear deficit is Q08 (34.18 vs 27.23 s, 1.26×): memory (5.87 vs 5.71 GiB) and physical NVMe reads (13.6% lower) are already on par or ahead, but unlike 256-way radix-partitioned hash aggregation, single-node hash-join probing still queries one flat power-of-two table, where random-probe cache and TLB misses across tens of millions of keys add 28.2 core-seconds of CPU (456.9 vs 428.7) and lower average active concurrency (`13.4` vs `15.7` cores). Q07's memory watermark (22.65 vs 10.79 GiB) likewise leaves room to tighten join-ordering risk penalties when exact NDVs are absent.

## Moving to S3: an 8 MiB wire cap and 48,900 row groups

Placing those exact 770 Parquet files into an S3 Standard bucket in `us-east-1` and scanning them across four stateless `i8g.xlarge` nodes (4 cores and 32 GiB RAM each — still 16 physical cores total) over a free regional VPC Gateway Endpoint changes three physical invariants at once: random-read latency jumps from ~100 µs on local NVMe to multi-millisecond HTTP `Range` GETs, runtime filters must serialize across network stage boundaries, and pipelined upstream and downstream stages overlap inside the same worker memory pool.

The first two shifts immediately surface two distributed bottlenecks.

The first sits in cross-stage runtime filters. Even after local filter budgets scaled with the memory pool, filters serialized across stages retained an `8 MiB` wire cap (at ~2.2 bits/key under a fixed hash count, an overloaded Bloom filter loses selectivity past ~31M keys) and kept only a single slot per target column, replacing entries by raw key count rather than actual rejection rate.

Q09 exposes that replacement rule starkly: `lineitem` first receives an `l_partkey` filter rejecting 94.55% of rows; an `l_suppkey` filter passing ~99% of rows arrives from another branch with a higher raw key count and overwrites the selective filter, sending 151.2 GiB onto the network that should have been dropped at the scan. Q05 pushes 281.9 GiB of raw shuffle data across the four workers, spills 271.2 GiB to disk, and takes 317.5 s; Q21 hits the 420 s timeout.

Raising the cross-stage filter ceiling to `128 MiB` with lock-free shared-atomic Bloom construction, switching target columns to multi-slot filter sets ordered by observed rejection rate with short-circuit evaluation, and pushing cross-stage filters into co-partitioned right-hand scans immediately uncovers a coupled transport constant one layer down: two workers returning `128 MiB` filter payloads simultaneously (`2 × 128 MiB + 3.8 KiB` frame header) exceed a `256 MiB` process-wide RPC receive pool on the coordinator. Charging stage replies directly to the owning query's memory pool and scaling the fallback receive pool with host RAM collapses network traffic on `4 × i8g.xlarge`: Q05 raw shuffle drops 13.5× from 281.9 GiB to 20.9 GiB (317.5 → 65.2 s), Q09 sheds 96.2 GiB of shuffle traffic, and Q21 finishes in 103.7 s.

The second bottleneck shows up between two full scans of the 164.8 GB `lineitem` table with negligible shuffle: Q06 finishes in 22.2 s, while Q19 — shuffling just 20 MiB — takes 229.6 s.

Object-store request logs pinpoint local-NVMe access assumptions running against high-latency S3. Q19's disjunctive `OR` predicate barely aligns with page min/max bounds and prunes 0% of pages, yet across 48,900 row groups in 128 files the scanner issues nearly a hundred thousand queue-depth-1 serial GETs for `ColumnIndex` and `OffsetIndex` structures, spending roughly two hundred seconds waiting on round-trip handshakes. At the same time, static selectivity predicts `< 1` surviving row per row group on compound predicates and withholds projected output columns from coalesced prefetching for lazy reads, degrading into synchronous per-row-group `Range` fetches when every row group actually produces surviving rows.

Closing both static loops with online feedback resolves the stall: two-phase `PageIndex` probing reads lightweight `ColumnIndex` bounds first and trips a circuit breaker after 16 consecutive row groups yield 0% page pruning, while live survival tracking promotes withheld output columns back into coalesced prefetch windows and scales prefetch byte quotas dynamically. Paired with separating compute threads from the async I/O runtime, yielding scan cursors every `2.5 ms` batch quantum, and stealing prefetched row groups ahead of slow S3 shards via a ready-first queue, Q19 on `4 × i8g.xlarge` drops from 229.6 s to 37.4 s (6.1× faster).

## The Q18 paradox: slow S3 shuffle passes, fast Direct TCP crashes

The third shift — overlapped stages sharing one worker memory pool — produces a counter-intuitive failure on Q18 (~33.6 GiB of shuffle data).

Under the default half-RAM worker pool (15.4 GiB, logged as `16.51 GB`), toggling the shuffle backend yields opposite outcomes: pure S3 object-store shuffle completes Q18 in 199.9 s with zero spill, whereas faster Direct TCP streaming shuffle aborts out of memory mid-query.

Stage lifetimes explain the divergence. Under S3 object-store shuffle, Stage 1 writes all intermediate partition files to S3, tears down its operators, and frees every byte of memory before Stage 2 begins; the two stages execute serially in time, each holding the worker memory pool alone. Under pipelined Direct TCP shuffle, Stage 1 and Stage 2 overlap in memory to eliminate the storage round trip: Stage 1's streaming partial hash aggregation holds nearly half the pool batching groups, Stage 2's final hash aggregation builds into the same pool, and inbound network traffic allocates decode buffers on top. Although the external stream decoder charges the shared memory pool, an allocation refusal there was not wired to the operator-level spill arbiter — gigabytes of spillable hash partitions sat untouched behind an interface boundary while the network decoder failed allocation outside.

Elevating the spill arbiter to the local job level connects overlapped stages, inbound shuffle decode buffers, and spilled-partition replay buffers into one shared eviction loop (stepping coalesced replay down to single-chunk reads under pressure), backed by a `64 MiB` per-thread cap on streaming partial aggregation and proactive flushing below `25%` pool headroom.

Re-evaluating Q18 on `4 × i8g.xlarge` with a 24 GiB per-worker query pool (where Direct TCP completes all 22 queries in 1,410.85 s) exposes a genuine architectural trade-off under tight memory: Direct TCP finishes safely in 411.9 s by spilling 39.9 GiB to local disk, while S3 Standard object-store shuffle — time-multiplexing the two stages so they never share the 24 GiB pool simultaneously — finishes in 122.4 s with 0.00 GiB of local spill, outperforming Direct TCP by 3.37×.

On memory-constrained aggregation nodes, object storage acts as an elastic, zero-local-spill stage buffer. That result speaks directly to a central design question in cloud query engines: if routing every shuffle stage through object storage (for instance, S3 Express One Zone) eliminates worker-to-worker connections, simplifies task retries, and wins Q18 by 3.37× under tight memory, does a distributed engine still need Direct TCP shuffle as clusters scale out?

Scaling the cluster across wider node counts answers that question quantitatively.

## Scaling to 16 nodes and 128 cores: where the two shuffle curves split

The scale-out testbed uses AWS `i8g.2xlarge` workers (8 physical Graviton4 cores, 64 GiB RAM, 52 GiB query memory pool, ~11.9 Gbps measured sustained inter-node bandwidth) reading the same 770 Parquet files directly from S3 Standard across 4 nodes (32 cores / 256 GiB), 8 nodes (64 cores / 512 GiB), and 16 nodes (128 cores / 1 TiB), running all 22 queries through both per-link adaptive Direct TCP shuffle (see [shuffle compression](/blog/2026/shuffle-compression)) and pure S3 Standard object-store shuffle at each tier.

| Cluster size (direct S3 Standard) | Physical cores / RAM | Q01 (6B-row scan) | Per-query median (Direct TCP) | 22-query total (Direct TCP / local spill) | 22-query total (S3 Object Shuffle / GET ops) |
|---|---:|---:|---:|---:|---:|
| `4 × i8g.2xlarge` | 32 cores / 256 GiB | 21.41 s | 28.27 s | 742.94 s (46.9 GiB) | 957.89 s (31.6k GETs) |
| `8 × i8g.2xlarge` | 64 cores / 512 GiB | 11.10 s | 14.47 s | 409.26 s (1.0 GiB) | 591.77 s (46.0k GETs) |
| `16 × i8g.2xlarge` | 128 cores / 1 TiB | 7.40 s | 10.71 s | **307.20 s (0.0 GiB)** | 516.73 s (101.1k GETs) |

<ScaleClusterCurveWidget>

Figure 2. Measured scaling across 4 (32 cores), 8 (64 cores), and 16 (128 cores) AWS `i8g.2xlarge` (Graviton4) workers reading TPC-H SF1000 (1 TB, 770 Parquet shards) directly from S3 Standard. The first two views compare Direct TCP adaptive shuffle (solid blue), pure S3 object-store shuffle (dashed orange), and ideal `1/N` linear scaling from the 4-node baseline (dashed gray); switch to "S3 Request Fan-out" to inspect how `GET` requests diverge from flat `PUT` counts while total read volume stays constant (~129 GiB).

</ScaleClusterCurveWidget>

The crossover happens on the first step from 4 to 8 nodes.

At `4 × i8g.2xlarge`, Direct TCP still spills 9.63 GiB on Q18 (100.64 s), allowing zero-spill S3 object shuffle to retain a single-query edge on Q18 (85.74 s) while trailing by 28.9% across the 22-query total (957.89 vs 742.94 s). Doubling to 8 nodes (64 cores / 512 GiB) eliminates nearly all local spill under Direct TCP (46.89 GiB down to 1.00 GiB on Q09 alone), giving Q18 a super-linear 2.12× speedup (100.64 → 47.54 s) that overtakes S3 shuffle (49.68 s); across all 22 queries, Direct TCP drops from 742.94 s to 409.26 s (`1.82×`, 91% linear scaling efficiency), cuts the per-query median nearly in half (28.27 → 14.47 s, 98% efficiency), and brings Q01's 6-billion-row S3 scan from 21.41 s down to 11.10 s (`1.93×`, 96% efficiency).

Sixteen nodes, 307.20 s. Cold S3 beats local NVMe (393.05 s).

At 128 cores and 1 TiB of RAM (~8 GB nominal data or 1.80 GiB compressed Parquet per core), Direct TCP executes all 22 1-TB queries straight off cold S3 Standard in 5 minutes and 7 seconds without a byte of local disk caching, 0.00 GiB spilled anywhere, and a 10.71 s per-query median. Q01 scans and aggregates six billion `lineitem` rows from S3 in 7.40 s (811 million rows per second), and compute-lighter Q06 finishes in 5.96 s, exceeding one billion rows per second.

The suite-wide step from 8 to 16 nodes bends to 1.33× (2.42× / 60% linear efficiency over 4 nodes) because 128 shards per large table leave only 8 files per worker at 16 nodes, and more than half the queries now complete in 3–11 s where fixed multi-stage S3 first-byte round trips and stage synchronization barriers take a larger share (Q20's multi-stage semi-join chain flattens at 28.84 → 29.15 s, while compute- and shuffle-heavy queries continue scaling down: Q18 to 29.18 s, Q09 to 25.74 s, Q21 to 26.45 s).

On the identical 16-node cluster, pure S3 object-store shuffle bends the opposite way, falling behind Direct TCP by `+28.9%` at 4 nodes, `+44.6%` at 8 nodes (591.77 s), and `+68.2%` at 16 nodes (516.73 s). Switching Figure 2 to "S3 Request Fan-out" exposes the exact same physical law observed on local SSDs in [the prefetch analysis](/blog/2026/prefetch): **the byte volume didn't budge; the request count tripled.**

From 4 to 16 nodes, compressed shuffle bytes read back from S3 remain flat around 129 GiB (128.5 → 128.6 → 129.5 GiB), and coalesced writer `PUT` calls rise by only 8.4% (26,533 → 28,765); consumer `GET` calls jump 3.21× from 31,550 to 101,145, shrinking the average S3 read from `4.17 MiB` down to `1.31 MiB`. Partitioning the same intermediate volume across `N` producers and `N` consumers generates `O(N²)` finer fetches: at 16 nodes, six-table Q09 alone issues 17,195 S3 GETs (taking 67.44 s vs Direct TCP's 25.74 s), while Q10 (11,433 GETs, 43.87 → 66.10 s) and Q22 (5,691 GETs, 19.39 → 30.06 s) run slower on 16 nodes under S3 shuffle than on 8. At public `us-east-1` S3 Standard rates (`$0.005` per 1,000 PUTs, `$0.0004` per 1,000 GETs), those requests add `$0.184` (`28,765 / 1,000 × $0.005 + 101,145 / 1,000 × $0.0004`) to a single 22-query S3-shuffle pass — roughly 40% of that run's 8.6-minute Spot compute cost (`~$0.45`), whereas Direct TCP incurs zero middleware request fees. Using S3 Express One Zone directory buckets would reduce first-byte latency on those hundred thousand small GETs (at directory-bucket storage and request rates), but `O(N²)` partition fan-out is object-store shuffle's own scaling cap — requiring a next step down via two-tier shuffle coalescing inside the engine.

## Five minutes, twenty-seven cents, and zero lingering state

Stepping back from individual query timings, that 16-node run illustrates what a pure stateless execution architecture looks like across its full lifecycle.

Sixteen `i8g.2xlarge` Spot instances boot with blank local disks, zero warmed page cache, no external caching cluster, no metadata daemon, and no pre-staged directory buckets — each instance loads only the single static `goose` binary pointed at 770 ordinary S3 Standard Parquet files. Once the workers register, Direct TCP clears all 22 1-TB queries in 5 minutes and 7 seconds, streaming six billion `lineitem` rows straight from cold object storage through memory at peaks past a billion rows per second, spilling zero bytes to disk, and matching reference outputs row for row. Immediately afterward, the same cluster completes the 8-minute-37-second full S3-shuffle comparison, verifies zero leftover objects under the shuffle prefix, and terminates all sixteen instances (`17.1` minutes and roughly 89 cents end to end from boot to teardown, of which the 5-minute-7-second Direct TCP sweep across 1 TB consumes 27 cents of Spot compute). When the instances terminate, zero persistent compute nodes and zero bytes of scratch state remain in the cloud account.

From a bounded file-descriptor pool on one host, pool-proportional runtime filter ladders, and two-stage streaming radix deduplication, to rejection-ordered multi-slot cross-stage filters, two-phase `PageIndex` circuit breaking, job-wide spill arbitration, and adaptive memory-to-memory TCP shuffle — once every internal ceiling degrades onto a smooth next rung instead of a cliff, the exact same stateless binary runs heavy 1 TB joins and aggregations in a fraction of the peak memory on local NVMe and chews through a cold terabyte on raw S3 in five minutes for twenty-seven cents on ephemeral compute.

TPC-H's 22 queries remain the well-behaved half of analytical benchmarks. Next up for the same stateless architecture: all 99 queries of TPC-DS at 1 TB directly on S3.

<p class="blog-foot">All measurements ran on unshared AWS Spot instances in <code>us-east-1</code> under Ubuntu 24.04 (Linux 7.0, swap disabled) with GooseDB (single-node <code>2d54a38d</code>, distributed <code>65fdeaad</code>) compiled for Graviton4 <code>neoverse-v2</code>. Both single-node and distributed suites queried the exact same TPC-H SF1000 dataset (770 Zstandard Parquet files totaling 231.0 GiB / 248,038,134,579 bytes, 5,999,989,709 <code>lineitem</code> rows, row-group size <code>122,880</code>, Q11 fraction <code>1e-7</code> per spec). Single-node benchmarks ran on <code>1 × i8g.4xlarge</code> (16 physical cores, 128 GiB RAM, local Nitro Gen3 NVMe on XFS, default <code>ulimit -Sn = 1024</code>), comparing out-of-the-box GooseDB against DuckDB <code>2.0.1</code> at 16 threads and a 96 GiB memory limit in fresh processes after <code>posix_fadvise(DONTNEED)</code> and <code>mincore()</code> verified zero resident pages across one alternating back-to-back pair per query (pairing harness documented in the <a href="/benchmarks/reproduce">Reproduce guide</a>). Multi-node scaling and shuffle comparisons ran on same-AZ <code>4 / 8 / 16 × i8g.2xlarge</code> clusters (8 physical cores, 64 GiB RAM, 52 GiB query memory pool, ~11.9 Gbps measured sustained inter-node bandwidth) reading the same 770 Parquet files directly from S3 Standard over a regional S3 Gateway Endpoint, with every single-node and distributed output verified row by row against DuckDB 2.0.1 (<code>1e-9</code> absolute, <code>1e-10</code> relative tolerance).</p>
