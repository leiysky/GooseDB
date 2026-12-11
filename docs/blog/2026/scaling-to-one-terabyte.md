---
title: "Performance, part 2: scaling 1 TB from one machine to an S3 cluster"
date: 2026-12-11
order: 8
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "13 min read"
tags: [benchmarks, distributed, performance, execution]
summary: "Taking the engine that just swept all 121 SF100 queries onto 1 TB (SF1000, 6 billion lineitem rows across 770 Parquet shards): from a morning round-one crash to beating DuckDB 2.0.1 at 393.05 s vs 492.84 s on one machine, then spinning up 16 bare Spot workers past midnight to clear all 22 queries straight off cold S3 Standard in 5 minutes 7 seconds for 27 cents."
translation: /zh/blog/2026/scaling-to-one-terabyte
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Does shuffle compression still pay for itself?"
  link: /blog/2026/shuffle-compression
---

The afternoon we wrapped up [part 1](/blog/2026/single-node-performance), we were feeling pretty good about ourselves. On a 16-core AWS `i8g.4xlarge`, GooseDB had just swept all 121 TPC-H and TPC-DS queries at SF100 in 93.8 s against 156.4 s for DuckDB 2.0.1 across all 367 cold-cache pairs. With the vectorized operators, hash tables, and `io_uring` direct reads dialed in, multiplying TPC-H by ten to 1 TB (SF1000, six billion `lineitem` rows) looked like a matter of watching wall times scale by roughly ten.

Just after nine in the morning, we generated the 770 Zstandard Parquet shards (231.0 GiB on disk) and hit Enter on that same `i8g.4xlarge`.

Round one broke immediately. Out of 22 queries, Q08 and Q09 died with `Too many open files` before returning a single row. Q16, a 1.80 GiB scan that had nearly tied DuckDB at SF100 (0.97×), dragged on for 34.64 s against DuckDB's 3.92 s, almost nine times slower. Worse, Q07 ballooned to 67.93 GiB of RAM while DuckDB on the very same machine used 10.82 GiB.

When we got one machine running cleanly that afternoon, uploaded those 770 files to S3 Standard, and pointed a multi-node cluster at them, Q18 handed us an even weirder puzzle: running over slower S3 object-store shuffle passed cleanly with zero spill, whereas switching to faster Direct TCP streaming shuffle blew through the worker memory limit and died mid-query.

Put the day's wreckage side by side and every failure points to the same rule: **every cap needs a next step down.** Here is the story in the order things broke, from crashing on file descriptors in the morning to spinning up sixteen empty Spot VMs past midnight and clearing 1 TB of cold S3 data in five minutes.

## How a 1.88 MiB miss snowballs into 68 GiB of RAM

We pulled the shallowest thorn first. Q08 and Q09 crashed on Linux's default soft limit (`ulimit -n = 1024`) for a simple reason: at SF100 each table fit into a few files, so holding open descriptors until a scan finished never mattered. At SF1000, four large tables at 128 shards apiece meant seven-table Q08 touched all 770 files, and adaptive local I/O paths occasionally held both buffered and `O_DIRECT` descriptors at once, exhausting a thousand slots right away. Slipping a bounded Clock second-chance descriptor pool underneath the random-access file layer, pinning active `pread` and `io_uring` slots by reference count and evicting idle handles on demand, fixed it in half an hour.

What made us stop and call a huddle were the memory spikes: 67.93 GiB on Q07 and 54.35 GiB on Q04 (where DuckDB needed 5.17 GiB in the same pair and beat us by 2.25×). The two SQL queries look nothing alike, yet both profiles dead-ended against the exact same `16 MiB` constant.

A quick scratchpad check over SF1000 key spans explains the chain. `customer` has 150 million rows, so a zero-false-positive existence bitset across `c_custkey` takes `1.5e8 / 8 = 18.75 MB`. In binary units that comes to `17.88 MiB`, missing our hardcoded `16 MiB` runtime-filter budget by `1.88 MiB`. Meanwhile `o_orderkey` spans 6 billion values sparsely, needing `750 MB` (`715.3 MiB`) for a range bitset, well above an old `256 MiB` existence-bitset ceiling.

That `1.88 MiB` miss knocked over the first domino. On Q07, the execution plan expected to build `customer ⋈ nation` (~12M surviving rows) first and push a runtime filter down to prune 92% of the 1.5 billion `orders` rows. When `17.88 MiB` exceeded `16 MiB`, the old fallback abandoned pushdown altogether and left all 1.5 billion `orders` rows untouched. Over in the optimizer, a harmonic-number uncertainty penalty on multi-way joins lacking exact NDVs (`H(1.5e8) ≈ 19.4×`; see [our earlier post on cardinality estimation](/blog/2026/cardinality-estimation)) priced the filtered join branch higher than a raw scan of `orders`, shoving all 1.5 billion unpruned `orders` rows onto the hash-join build side and driving peak RSS to 67.93 GiB.

Q04 stepped into the mirror image of the trap: 57M filtered `orders` rows semi-joining 3.7B `lineitem` rows. Lacking a native right semi-join operator, the engine couldn't flip the build side onto the smaller table; instead it pushed a truncated `16 MiB` Bloom filter (~2.35 bits per key across 57M keys, 40%–80% false positives under a fixed hash count) that leaked billions of `lineitem` rows into the build side, where the `256 MiB` cap rejected the `715.3 MiB` integer bitset and forced a generic hash set burning 54.35 GiB and 25.02 s. Q10 and Q22 had it worse: once `17.88 MiB` missed the parallel exact bitset, integer semi-join filtering slipped into an old single-threaded overloaded Bloom builder, leaving fifteen cores waiting while one core stitched a bitmap together.

Somebody inevitably asked in chat: why not multiply `16 MiB` and `256 MiB` by 32 and call it a day?

We resisted — we'd just tried that trick days earlier. In part 1 at SF100, Q04's integer bitset needed `71.5 MiB`, barely missing a `64 MiB` cap, so we raised the cap to `256 MiB` thinking we had plenty of headroom; ten times the data later, `71.5 MiB` became `715.3 MiB`, and the exact same wall was standing right in front of us again. Multiplying hardcoded constants by 32 only pushes the cliff from 1 TB to 10 TB while punishing 2–4 GiB multi-tenant containers today, where an auxiliary bitmap grabbing a few hundred megabytes forces the main hash table to spill early. Bounded fast paths are worth keeping; what broke was tying their ceilings to fixed byte constants detached from the query memory pool, with no intermediate rung between the fast path and single-threaded or unpruned execution.

We built out those missing rungs: runtime filter budgets now scale proportionally with the query memory pool, stepping down from an exact bitset to a parallel cache-blocked Bloom filter and shrinking bits-per-key smoothly under tight memory rather than dropping to zero or one core. Paired with byte-aware local inner-join side flipping and compact spill-safe retention for upstream build-side keys on multi-hop join chains, Q07 peak RSS dropped 3.0× to 22.65 GiB, Q08 fell to 5.87 GiB, and Q21 dropped by nearly half to 18.47 GiB.

Q04 was the satisfying one. With a native right semi-join operator, the build moved onto the 57M `orders` rows behind a ~7 MiB atomic matched-row bitmap, and 3.7B `lineitem` rows streamed past without materializing a single row: peak RAM dropped from 54.35 GiB to 4.35 GiB (12.5× less), and wall time fell from 25.02 s to 8.77 s.

That left Q16's 8.84× stall. Whenever bounded-memory spill protection was active, our grouping operator reacted to any `DISTINCT` aggregate by hoarding all 118M raw input rows in memory (~10 GiB) alongside 445,000 per-group hash sets across 16 threads, dropping into single-threaded merge evaluation as soon as memory crossed its high-water mark, while Q16's compound `NOT LIKE` and `NOT IN` filter chain blocked dictionary propagation and forced variable-width strings through grouping. Replacing single-column `COUNT(DISTINCT)` with streaming two-stage radix-partitioned deduplication — eliminating duplicate `(group, value)` pairs batch by batch inside L2-friendly partitions with zero raw-row hoarding — and propagating dictionary codes across compound filters brought Q16 from 34.64 s down to 3.68 s and cut its memory from 20.06 GiB to 4.52 GiB.

## Single-node rematch: 393 s vs 493 s

With the rungs welded in, we reran the full cold-cache pairing on the same 16-core `i8g.4xlarge` spec (full setup and reproduction details in the footnote).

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

What started as a morning wreck settled at 393.05 s against 492.84 s: 0.80× total wall time and 0.80× per-query geometric mean (1.25× faster), right in line with our 0.75× TPC-H ratio at SF100 on the same instance type (31.8 vs 42.3 s), burning 27.6% less CPU and reading 17.3% fewer physical bytes off NVMe (192.5 GiB saved) with zero spill. Heavy-query memory efficiency stands out even more at 1 TB: DuckDB reaches 96.94 GiB on Q21 (spilling slightly), 80.94 GiB on Q18, and 57.52 GiB on Q13, while GooseDB clears those three in 18.47 GiB (5.2× less), 10.62 GiB (7.6× less), and 23.97 GiB (2.4× less).

One field note from running 1 TB benchmarks on cloud Spot capacity: across separate Spot allocations during these iterations, the exact same untouched DuckDB 2.0.1 binary drifted from 415.69 s to 492.84 s on the 22-query total (an 18.6% swing from host NVMe and noisy-neighbor variance). Running back-to-back pairs on the same host keeps within-round ratios clean, though across separate allocations you should always compare paired ratios rather than subtracting raw seconds across hosts.

<ScaleSingleNodeWidget>

Figure 1. Per-query comparison across all 22 TPC-H SF1000 queries on one 16-core AWS `i8g.4xlarge` (cold NVMe). The default view sorts by wall-time ratio against DuckDB 2.0.1 (dashed line at 1.0× = tie; 20 wins, 2 losses). Switch to "Peak RSS" to compare memory watermarks, or "1 TB Cliff Before/After" to see how the initial round-one failures (orange) pulled onto the final curve (blue).

</ScaleSingleNodeWidget>

Two dots on the far right of Figure 1 still sit above the 1.0× tie line. Q20 (20.50 vs 19.40 s, 1.06×, close enough on a single cold pair to sit near normal run-to-run jitter) uses less memory and 17.6% less disk I/O while spending 28.1 extra core-seconds in filter and semi-join probing. The clear loss is Q08 (34.18 vs 27.23 s, 1.26×): memory (5.87 vs 5.71 GiB) and NVMe reads (13.6% lower) are already on par or ahead, but unlike our 256-way radix-partitioned hash aggregation, single-node hash-join probing still hits one flat power-of-two table, burning 28.2 extra core-seconds (456.9 vs 428.7) at lower active concurrency (`13.4` vs `15.7` cores) as random-probe cache and TLB misses multiply at 1 TB. Q07's memory watermark (22.65 vs 10.79 GiB) also leaves room to trim our join-ordering risk penalty when exact NDVs are missing.

## Moving to S3: hitting a wire cap and 48,900 row groups

Once single-node 1 TB was solid, we uploaded those exact 770 Parquet files to an S3 Standard bucket in `us-east-1` that afternoon and booted `4 × i8g.xlarge` (four 4-core, 32 GiB nodes, still 16 physical cores in total) reading over a free regional VPC Gateway Endpoint.

On the first pass, the network and S3 taught us two lessons back to back.

The first was hiding in cross-stage runtime filters. Even though local filter budgets now scaled with the memory pool, filters serialized across stages still carried an old `8 MiB` wire cap (at ~2.2 bits/key with a fixed hash count, an overloaded Bloom filter loses selectivity past ~31M keys) and kept only one slot per target column, picking the survivor by raw key count instead of rejection rate.

Q09 turned that bug into slapstick. `lineitem` first received an `l_partkey` filter that cleanly rejected 94.55% of rows; moments later, an `l_suppkey` filter arrived from another branch passing ~99% of rows, carried a higher raw key count, and overwrote the good filter, dumping 151.2 GiB onto the network that should have died at the scan. Q05 fared worse, pumping 281.9 GiB of raw shuffle traffic across the four small boxes, spilling 271.2 GiB to disk, and taking 317.5 s, while Q21 hit our 420 s timeout.

We raised the cross-stage filter ceiling to `128 MiB` with lock-free shared-atomic Bloom construction, kept multi-slot filter sets ordered by observed rejection rate with short-circuit evaluation, and pushed cross-stage filters into co-partitioned right-hand scans. Running that build in the cloud promptly exposed one more hidden constant one layer down: the first time two workers finished a stage together and returned `128 MiB` filter frames side by side (`2 × 128 MiB + 3.8 KiB` header), they blew past an old `256 MiB` process-wide RPC receive pool on the coordinator. Charging stage replies to the owning query's memory pool and scaling the fallback receive pool with host RAM settled the network down: on `4 × i8g.xlarge`, Q05 raw shuffle fell 13.5× from 281.9 GiB to 20.9 GiB (317.5 → 65.2 s), Q09 shed 96.2 GiB of shuffle traffic, and timed-out Q21 finished in 103.7 s.

The second lesson came from a pair of numbers that made no sense together: Q06 and Q19 both scan the 164.8 GB `lineitem` table with almost zero shuffle, yet Q06 took 22.2 s while Q19, shuffling just 20 MiB, stalled for 229.6 s — ten times slower.

S3 request logs caught the scanner bringing local-NVMe habits onto high-latency object storage. Q19's disjunctive `OR` filter barely aligns with page min/max bounds and prunes 0% of pages, yet across 48,900 row groups in 128 files the scanner issued nearly a hundred thousand queue-depth-1 serial GETs for `ColumnIndex` and `OffsetIndex` structures, burning roughly two hundred seconds in round-trip handshakes alone. Meanwhile, pessimistic static selectivity predicted `< 1` surviving row per row group and held output columns out of coalesced prefetching for lazy reads, degrading into synchronous per-row-group `Range` fetches when every row group actually produced rows.

Adding online feedback to both paths broke the stall: two-phase `PageIndex` probing checks lightweight `ColumnIndex` bounds first and trips a circuit breaker after 16 consecutive row groups yield 0% page pruning, while live survival tracking promotes withheld output columns back into coalesced lookahead windows and scales prefetch byte quotas on the fly. Combined with separating compute threads from the async I/O runtime, yielding scan cursors every `2.5 ms` batch quantum, and stealing prefetched row groups ahead of slow S3 shards via a ready-first queue, Q19 on `4 × i8g.xlarge` dropped from 229.6 s to 37.4 s (6.1× faster).

## The Q18 paradox: slow S3 shuffle passes, fast Direct TCP crashes

What set up the multi-node architectural showdown was the weirdest failure from that initial S3 bring-up.

Q18 shuffles roughly 33.6 GiB across stages. On round one under the default half-RAM worker pool (15.4 GiB, logged as `16.51 GB`), we toggled the shuffle backend out of curiosity: pure S3 object-store shuffle ran Q18 cleanly in 199.9 s with zero spill, whereas switching back to normally faster Direct TCP streaming shuffle ran out of memory halfway through.

Put the two stage lifetimes on a timeline and the reason is obvious.

Under S3 object-store shuffle, Stage 1 writes all intermediate partition files to S3, tears down its operators, and returns every byte of RAM to the pool before Stage 2 starts; each stage gets the entire worker pool to itself. Under pipelined Direct TCP shuffle, Stage 1 and Stage 2 overlap in memory to skip the storage round trip: Stage 1's streaming partial hash aggregation holds nearly half the pool batching groups, Stage 2's final hash aggregation builds into the same pool, and the NIC keeps pushing inbound decode frames on top. Worse, while the external stream decoder charged the shared memory pool, an allocation refusal there wasn't wired to the operator-level spill arbiter: gigabytes of spillable hash partitions were sitting right next door behind an interface wall while the network decoder starved outside.

Elevating the spill arbiter to the local job level connected overlapped stages, inbound shuffle decode buffers, and spilled-partition replay buffers into one shared eviction loop (stepping coalesced replay down to single-chunk reads under pressure), backed by a `64 MiB` per-thread cap on streaming partial aggregation and proactive flushing below `25%` pool headroom.

Rerunning Q18 on the final `4 × i8g.xlarge` setup (24 GiB query pool per worker, where Direct TCP finished all 22 queries in 1,410.85 s) produced a striking comparison. Direct TCP completed safely in 411.9 s by spilling 39.9 GiB to local disk. On the exact same four memory-tight nodes, S3 Standard object-store shuffle — because its two stages never share the 24 GiB pool at the same instant — finished Q18 in 122.4 s with 0.00 GiB of local spill, beating Direct TCP by 3.37×.

On small, memory-constrained aggregation nodes, S3 acted as an elastic, zero-local-spill stage buffer. That result landed right in the middle of a popular cloud argument: if writing every intermediate shuffle stage to object storage (such as S3 Express One Zone) eliminates worker-to-worker connections, simplifies task retries, and even wins Q18 by 3.37× when RAM is tight, does a distributed engine still need Direct TCP shuffle at all?

Four small nodes couldn't settle that question. Scaling the cluster up did.

## Scaling to 16 nodes and 128 cores: where the two shuffle curves split

After nightfall we switched to AWS `i8g.2xlarge` workers (8 physical Graviton4 cores, 64 GiB RAM, 52 GiB query memory pool, ~11.9 Gbps measured sustained inter-node bandwidth), still reading the exact same 770 Parquet files straight out of S3 Standard, and doubled the cluster from 4 nodes (32 cores / 256 GiB) to 8 nodes (64 cores / 512 GiB) and then 16 nodes (128 cores / 1 TiB), running all 22 queries through both per-link adaptive Direct TCP shuffle (covered in [our previous post](/blog/2026/shuffle-compression)) and pure S3 Standard object-store shuffle at every tier.

| Cluster size (direct S3 Standard) | Physical cores / RAM | Q01 (6B-row scan) | Per-query median (Direct TCP) | 22-query total (Direct TCP / local spill) | 22-query total (S3 Object Shuffle / GET ops) |
|---|---:|---:|---:|---:|---:|
| `4 × i8g.2xlarge` | 32 cores / 256 GiB | 21.41 s | 28.27 s | 742.94 s (46.9 GiB) | 957.89 s (31.6k GETs) |
| `8 × i8g.2xlarge` | 64 cores / 512 GiB | 11.10 s | 14.47 s | 409.26 s (1.0 GiB) | 591.77 s (46.0k GETs) |
| `16 × i8g.2xlarge` | 128 cores / 1 TiB | 7.40 s | 10.71 s | **307.20 s (0.0 GiB)** | 516.73 s (101.1k GETs) |

<ScaleClusterCurveWidget>

Figure 2. Measured scaling across 4 (32 cores), 8 (64 cores), and 16 (128 cores) AWS `i8g.2xlarge` (Graviton4) workers reading TPC-H SF1000 (1 TB, 770 Parquet shards) directly from S3 Standard. The first two views compare Direct TCP adaptive shuffle (solid blue), pure S3 object-store shuffle (dashed orange), and ideal `1/N` linear scaling from the 4-node baseline (dashed gray); switch to "S3 Request Fan-out" to watch `GET` requests diverge from flat `PUT` counts while total read volume stays constant (~129 GiB).

</ScaleClusterCurveWidget>

The lead flipped on the first step from 4 to 8 nodes.

At `4 × i8g.2xlarge`, Direct TCP still spilled 9.63 GiB on Q18 (100.64 s), letting zero-spill S3 object shuffle hold onto a narrow Q18 win (85.74 s) while trailing by 28.9% across all 22 queries (957.89 vs 742.94 s). Doubling to 8 nodes (64 cores / 512 GiB) wiped out nearly all local spill under Direct TCP (46.89 GiB down to 1.00 GiB on Q09 alone), giving Q18 a super-linear 2.12× jump (100.64 → 47.54 s) that overtook S3 shuffle (49.68 s); across the full 22-query suite, Direct TCP dropped from 742.94 s to 409.26 s (`1.82×`, 91% linear scaling efficiency), cut the per-query median nearly in half (28.27 → 14.47 s, 98% efficiency), and pulled Q01's 6-billion-row S3 scan from 21.41 s down to 11.10 s (`1.93×`, 96% efficiency).

Sixteen nodes, 307.20 s. Cold S3 had beaten local NVMe (393.05 s).

At 128 cores and 1 TiB of RAM (~8 GB nominal data or 1.80 GiB compressed Parquet per core), Direct TCP cleared all 22 1-TB queries straight out of cold S3 Standard in 5 minutes and 7 seconds without a single byte cached on local disk, 0.00 GiB spilled anywhere, and a 10.71 s per-query median. Q01 scanned and aggregated six billion `lineitem` rows from S3 in 7.40 s (811 million rows per second), and compute-lighter Q06 finished in 5.96 s, crossing one billion rows per second.

The suite-wide step from 8 to 16 nodes bends to 1.33× (2.42× / 60% linear efficiency over 4 nodes) for a reason visible in the query distribution: 128 shards per large table leave just 8 files per worker at 16 nodes, and over half the queries now finish in 3–11 s where fixed multi-stage S3 first-byte round trips and stage barriers dominate (Q20's multi-stage semi-join chain flattens at 28.84 → 29.15 s, while heavy hitters keep dropping: Q18 down to 29.18 s, Q09 to 25.74 s, Q21 to 26.45 s).

On that same 16-node cluster, the dashed orange S3 object-store shuffle curve bent the other way, trailing Direct TCP by `+28.9%` at 4 nodes, `+44.6%` at 8 nodes (591.77 s), and `+68.2%` at 16 nodes (516.73 s). Switch Figure 2 to "S3 Request Fan-out" and the reason sits right on the chart, following the exact same law we hit on local SSDs in [our prefetch post](/blog/2026/prefetch): **the byte volume didn't budge; the request count tripled.**

From 4 to 16 nodes, compressed shuffle bytes read back from S3 stayed flat around 129 GiB (128.5 → 128.6 → 129.5 GiB), and coalesced writer `PUT` calls rose by only 8.4% (26,533 → 28,765); consumer `GET` calls surged 3.21× from 31,550 to 101,145, chopping the average S3 read from `4.17 MiB` down to `1.31 MiB`. Slicing the same intermediate data across `N` producers and `N` consumers breeds `O(N²)` smaller partition fetches: at 16 nodes, six-table Q09 alone fired 17,195 S3 GETs (taking 67.44 s vs Direct TCP's 25.74 s), while Q10 (11,433 GETs, 43.87 → 66.10 s) and Q22 (5,691 GETs, 19.39 → 30.06 s) actually ran slower on 16 nodes under S3 shuffle than on 8. At public `us-east-1` S3 Standard rates (`$0.005` per 1,000 PUTs, `$0.0004` per 1,000 GETs), those requests add `$0.184` (`28,765 / 1,000 × $0.005 + 101,145 / 1,000 × $0.0004`) to one 22-query S3-shuffle run, roughly 40% of that run's 8.6-minute Spot compute bill (`~$0.45`), whereas Direct TCP pays zero middleware fees. Swapping in S3 Express One Zone directory buckets would trim first-byte latency off those hundred thousand small GETs (at directory-bucket storage and request prices), but that `O(N²)` partition fan-out is object-store shuffle's next cap — and it will need its own step down via two-tier shuffle coalescing inside the engine.

## Five minutes and twenty-seven cents

The terminal log from tonight's final 16-node run ends at `00:28` local time.

At `00:10:49`, the harness requested sixteen bare `i8g.2xlarge` Spot instances in `us-east-1d`. Nothing was pre-warmed on their local disks, no external cache cluster was attached, and no directory buckets were provisioned; every machine simply received the single `goose` binary and the URI of an ordinary S3 Standard bucket holding 770 Parquet files. Two minutes later all sixteen workers checked in. Over the next 5 minutes and 7 seconds, Direct TCP ran all 22 1-TB queries end to end, sweeping six billion `lineitem` rows out of cold S3 at peaks past a billion rows per second, spilling zero bytes to disk, and matching DuckDB 2.0.1 row for row on every query. The same cluster immediately ran the 8-minute-37-second full 22-query S3-shuffle comparison, verified zero leftover objects in the shuffle prefix, and at `00:28` printed `CONFIRMED TERMINATED` across all sixteen instances (`elapsed = 17.1m`). The whole 17-minute session — boot, both 22-query passes, and teardown included — cost about 89 cents; the 5 minutes and 7 seconds that actually cleared 1 TB over Direct TCP burned 27 cents of Spot compute.

From the morning's first single-node crash to `00:28` past midnight took under fifteen hours. That morning, the same codebase couldn't open 770 files on one machine without hitting `EMFILE`, took thirty-five seconds on a 1.8 GiB `COUNT(DISTINCT)` query, and hit nearly 68 GiB of RAM joining `orders`. By midnight, with the engine fixes in place, sixteen rented empty VMs spun up, chewed through a terabyte of cold object-store Parquet in five minutes for twenty-seven cents, and handed themselves back to AWS with zero idle instances and zero scratch files left behind. If there is a single moment when building a stateless query engine feels worth the trouble, watching that final `CONFIRMED TERMINATED` line roll by is probably it.

It was half past midnight when we closed the terminal. TPC-H's 22 queries have always been the well-mannered half of analytical benchmarks, and at 1 TB they're finally in the bag. Next, TPC-DS at 1 TB goes into S3, and its 99 nastier queries are where the real fun starts.

<p class="blog-foot">All measurements ran on unshared AWS Spot instances in <code>us-east-1</code> under Ubuntu 24.04 (Linux 7.0, swap disabled) with GooseDB (single-node <code>2d54a38d</code>, distributed <code>65fdeaad</code>) compiled for Graviton4 <code>neoverse-v2</code>. Both single-node and distributed suites queried the exact same TPC-H SF1000 dataset (770 Zstandard Parquet files totaling 231.0 GiB / 248,038,134,579 bytes, 5,999,989,709 <code>lineitem</code> rows, row-group size <code>122,880</code>, Q11 fraction <code>1e-7</code> per spec). Single-node benchmarks ran on <code>1 × i8g.4xlarge</code> (16 physical cores, 128 GiB RAM, local Nitro Gen3 NVMe on XFS, default <code>ulimit -Sn = 1024</code>), comparing out-of-the-box GooseDB against DuckDB <code>2.0.1</code> at 16 threads and a 96 GiB memory limit in fresh processes after <code>posix_fadvise(DONTNEED)</code> and <code>mincore()</code> verified zero resident pages across one alternating back-to-back pair per query (pairing harness documented in the <a href="/benchmarks/reproduce">Reproduce guide</a>). Multi-node scaling and shuffle comparisons ran on same-AZ <code>4 / 8 / 16 × i8g.2xlarge</code> clusters (8 physical cores, 64 GiB RAM, 52 GiB query memory pool, ~11.9 Gbps measured sustained inter-node bandwidth) reading the same 770 Parquet files directly from S3 Standard over a regional S3 Gateway Endpoint, with every single-node and distributed output verified row by row against DuckDB 2.0.1 (<code>1e-9</code> absolute, <code>1e-10</code> relative tolerance).</p>
