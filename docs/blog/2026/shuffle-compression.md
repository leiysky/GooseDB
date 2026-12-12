---
title: "Does shuffle compression still pay for itself?"
date: 2026-12-10
order: 7
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "10 min read"
tags: [distributed, performance, benchmarks]
summary: "On a 10 Gbps AWS i8g cluster, always-on LZ4 shuffle compression slowed 121 SF100 queries by 6.4%; on 38 Gbps c7gn, it slowed 8 heavy queries by 21.4%. Deriving the 279 MB/s/core break-even line and verifying per-link adaptive compression across five live AWS topologies."
translation: /zh/blog/2026/shuffle-compression
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "Single-node performance, part 1: 121 queries vs DuckDB at SF100"
  link: /blog/2026/single-node-performance
next:
  text: "Performance, part 2: scaling 1 TB from one machine to an S3 cluster"
  link: /blog/2026/scaling-to-one-terabyte
---

On a four-node AWS `i8g.xlarge` cluster in one availability zone (16 physical cores total, measured at 9.93 Gbps), running all 121 TPC-H and TPC-DS SF100 queries with LZ4 shuffle compression turned on took 182.64 s. Turning it off took 171.68 s — compression cost us 10.96 s (+6.4%) for nothing. On a two-node `c7gn.2xlarge` cluster (37.70 Gbps) running eight shuffle-heavy queries from a warm page cache, always-on LZ4 slowed down every single one of them, stretching 50.26 s into 61.00 s (+21.4%). The NIC already outruns LZ4.

In distributed query engines, "always LZ4-compress cross-node shuffle" is one of those defaults nobody bothers to question. LZ4 is fast, columnar intermediates compress well, and saving network bandwidth has always felt cheaper than a little extra CPU. This post puts real numbers from live cloud clusters into that trade-off, draws the break-even line, and walks through five AWS multi-node topologies — including a real burst-credit cliff where one node dropped to 2.33 Gbps mid-run and per-link adaptive compression beat both always-on and always-off — before ending with the two symmetric bugs we hit while building it.

## Start with the constants, then draw the line

The habit of treating compression as free grew up on gigabit Ethernet and spinning disks. Put common codecs next to modern cloud links in one table and that intuition starts to wobble. The first five rows come from published lzbench numbers on the Silesia corpus (mainstream x86 single core); the GooseDB row is our own LZ4 measurement across all 121 SF100 queries on AWS `i8g.xlarge` (Graviton4).

| Codec / Link | Typical ratio r | Single-core compress R_comp | Single-core decompress R_decomp | Combined single-core R_codec |
|---|---:|---:|---:|---:|
| zlib / gzip `-1` | ~2.74× | ~95–105 MB/s | ~390–400 MB/s | ~78 MB/s |
| Zstd `-3` (default) | ~2.9–3.2× | ~200–340 MB/s | ~1,500+ MB/s | ~180–280 MB/s |
| Zstd `-1` | ~2.89× | ~510–530 MB/s | ~1,550–1,700 MB/s | ~390 MB/s |
| Snappy | ~2.08× | ~520–550 MB/s | ~1,500–1,750 MB/s | ~400 MB/s |
| LZ4 (published) | ~2.10× | ~675–740 MB/s | ~3,850–4,500 MB/s | ~590–630 MB/s |
| LZ4 (GooseDB SF100 on Graviton4) | 2.42× | 636 MB/s | 1,880 MB/s (marginal) | 475 MB/s |
| Ref: throttled 2.3 Gbps baseline (TCP) | — | — | — | 291 MB/s (2.33 Gbps) |
| Ref: 10 Gbps same-AZ VPC (TCP) | — | — | — | 1,241 MB/s (9.93 Gbps) |
| Ref: 38 Gbps network-optimized (TCP) | — | — | — | 4,713 MB/s (37.70 Gbps) |

The combined codec rate is `R_codec = 1 / (1/R_comp + 1/R_decomp)`, folding sender compression and receiver decompression into a single equivalent single-core speed. Our row comes straight from that four-node `i8g.xlarge` 121-query always-on run: 67.42 GB of raw shuffle frames compressed to 27.90 GB (mean ratio `r = 2.42×`, cutting `1 − 1/r = 58.6%` of wire bytes), burning 105.96 core-s on compression (`67,422 / 105.96 ≈ 636 MB/s`) and adding `67.08 − 31.22 = 35.86` marginal core-s on the decode side (`67,422 / 35.86 ≈ 1,880 MB/s`), which lands at `R_codec = 475 MB/s`. Recomputing independently from the eight-node `i8g.large` 121-query run gives `r = 2.43×`, `R_comp = 641 MB/s`, `R_decomp = 1,853 MB/s`, and `R_codec = 476 MB/s` — two separate clusters agreeing within 0.5%. Individual queries spread far around that mean: high-entropy workloads like Q22 (1.60×), Q08 (1.72×), and DS04 (1.84×) barely budge, while repetitive low-cardinality columns push DS38 to 4.02×, DS39 to 4.80×, and DS59 to 9.43×.

Read the table from the bottom up. LZ4 is already in the fastest tier of general-purpose codecs, yet at 636 MB/s per core it runs at half the wire speed of a same-AZ 10G NIC and less than a seventh of a 37.7 Gbps network-optimized link. Default Zstd sits at a quarter to a fifth; gzip `-1` can't even saturate a single gigabit port on one core.

That's enough to write down the break-even inequality. Let each worker have c physical cores and effective network bandwidth B, with compression ratio `r = V_raw / V_encoded`, saving fraction `1 − 1/r` of the bytes. When the worker's cores are already saturated by query execution, codec CPU turns straight into wall time `Δt_cpu = V / (c × R_codec)`, while the network saves at most `Δt_net = V × (1 − 1/r) / B`. Compression comes out ahead only when `Δt_cpu < Δt_net`. Divide both sides by c and you get one clean rule:

```text
B / c < R_codec × (1 − 1/r) ≈ 279 MB/s/core (~2.23 Gbps/core)
```

**Whether compression pays off comes down to one race: each core's share of the NIC (B/c) versus how fast that core can run the codec.** A four-core `i8g.xlarge` on 9.93 Gbps gets 310 MB/s per core, just past the 279 MB/s/core line. A two-core `i8g.large` on the same 9.93 Gbps gets 621 MB/s per core, more than double the cutoff, and an eight-core `c7gn.2xlarge` at 37.70 Gbps sits at 589 MB/s per core.

Invert the inequality to find the minimum compression ratio required to break even at a given per-core bandwidth:

```text
r*(B/c) = 1 / (1 − (B/c) / R_codec)      (only solvable when B/c < R_codec)
```

| Effective bandwidth per core B/c | Minimum break-even ratio r* | Against Graviton4 SF100 (mean 2.42×, range 1.60×–9.43×) |
|---|---:|---|
| 73 MB/s/core (`i8g.xlarge` throttled to 2.33 Gbps) | 1.18× | Virtually every columnar query comes out ahead |
| 150 MB/s/core (~1.2 Gbps/core) | 1.46× | Most queries benefit; only high-entropy data borders the line |
| 279 MB/s/core (~2.23 Gbps/core) | 2.42× | Suite-wide break-even; lower-ratio heavy queries (like DS04 at 1.84×) already fall behind |
| 310 MB/s/core (`i8g.xlarge` at 9.93 Gbps) | 2.87× | Above the suite mean; most shuffle-heavy queries don't pay for themselves |
| 589–621 MB/s/core (`c7gn` / `i8g.large`) | No solution | `B/c > R_codec (475)` — even a zero-byte compressor wouldn't break even |

That bottom row hides a neat boundary. Once `B/c` passes `R_codec` (475 MB/s/core), someone could hand you a magic compressor that shrinks every frame to zero bytes and, as long as it costs as much CPU as LZ4, it would still be a losing trade on `c7gn.2xlarge` and `i8g.large`.

<ShuffleBreakevenWidget>
Breakeven phase diagram: effective per-core bandwidth <code>B/c</code> versus minimum break-even ratio <code>r*</code>. Compression wins in the blue region above the curve and loses below it or past the vertical zero-byte wall (<code>R_codec</code>). Switch codecs or hover/scrub any point on the plot to inspect the tipping point.
</ShuffleBreakevenWidget>

One common objection is worth answering inline: what about compressing in parallel across multiple threads? That depends on whether the node has idle cores. Parallel compression breaks the 636 MB/s single-core send cap and trims per-batch latency — our workers already compress across edges concurrently — but it doesn't conjure extra core-seconds out of thin air. When the CPU is busy, total codec core-seconds are conserved and the inequality already accounts for all c cores; more threads just mean more threads competing with operators for the same time slices. Conversely, when a slow link or slow disk leaves cores idle, parallel compression drops into spare cycles at almost zero wall-clock cost, flipping the trade immediately.

Check the Amdahl ceiling against our opening four-node `i8g.xlarge` run and the arithmetic holds up. Uncompressed, the four nodes sent 64.37 GB over the wire; always-on LZ4 cut that to 26.70 GB, saving `(64.37 − 26.70) / 4 ≈ 9.42 GB` per node. Even if 100% of those bytes sat exposed on the critical path of a 1,241 MB/s link, they could save at most `9,420 / 1,241 ≈ 7.6 s`. Meanwhile, the codec burned `105.96 + 35.86 = 141.82` extra core-s, which spread perfectly across 16 cores is `141.82 / 16 ≈ 8.9 s`. Even the idealized model predicts a `8.9 − 7.6 = 1.3 s` net penalty, and reality came in at 10.96 s — because on a 10G link most network transfer overlaps with compute anyway, leaving much of that 7.6 s off the critical path while the 141.82 core-s come straight out of operator CPU.

## How the default grew old

Between roughly 2005 and 2015, as Hadoop, early Spark, and the first cloud warehouses locked in their defaults, "always compress shuffle" was right for the hardware of the day. Data centers ran tree topologies with 1 Gbps top-of-rack ports and 4:1 to 10:1 oversubscription up to the aggregation switches. An all-to-all shuffle jammed the cross-rack spine immediately, leaving fat 32-to-64-core servers with a few hundred Mbps of real throughput — tens of MB/s per core, an order of magnitude below 279 MB/s/core. Leaving compression off made no sense.

Early public clouds reinforced the same choice. VPC virtual switches and tunneling ran on host CPUs, single-flow throughput struggled past 1–2 Gbps, and RTT jittered whenever neighbors got noisy. The virtual network was already taxing your cores; LZ4's slice barely registered.

Over the last decade, one curve moved and the other didn't. Data centers shifted to flat Leaf-Spine fabrics with ECMP, pulling east-west oversubscription close to 1:1. Offload cards like AWS Nitro moved VPC encapsulation, routing, security groups, and pacing off the host CPU onto dedicated silicon, delivering steady 10–38 Gbps and 0.1–0.4 ms same-AZ RTT without touching application cores. Measured by bisection bandwidth, networks grew 10–100×.

The codec curve barely budged: single-core LZ4 ran at 500–700 MB/s a decade ago and runs at 636 MB/s on Graviton4 today. Still, not every cloud instance has crossed the 279 MB/s/core threshold. Check sustained baselines on standard large compute or general-purpose instances — say 16 physical cores sharing 12.5 Gbps (~98 MB/s/core) or 64 cores sharing 30 Gbps (~59 MB/s/core) — and many still sit below the line under sustained heavy shuffle. What pushes `B/c` over it are two configurations that have become routine in the cloud: network-optimized families (`c7gn` holds 390–590 MB/s/core sustained at every size), and small-to-medium instances riding their burst-credit window (2–4 core nodes regularly hit 10 Gbps / 310–621 MB/s/core on interactive runs, then fall off a cliff to ~2 Gbps sustained the moment burst credits run dry).

Inside the same cloud, the same availability zone, even the same instance before and after its burst bucket empties, effective `B/c` swings across the break-even line by a full order of magnitude. **Any static default — on or off — gets the other half of the cloud wrong, so the decision has to happen per peer link at runtime.**

## Costs the average hides

Average bandwidth alone understates what compression costs on a fast network, starting with latency. Block compression is store-and-forward: the sender has to encode a full columnar batch into contiguous memory and compress the whole block before writing to the socket, and the receiver has to read the full compressed frame and decompress it before emitting the first row downstream. For a 1 MB shuffle batch, `1 / 636 + 1 / 1,880 ≈ 1.57 + 0.53 ≈ 2.1 ms` — 5 to 17× the 0.12–0.44 ms same-AZ RTT. Short interactive queries that finish in tens of milliseconds feel that immediately: the codec takes longer than the wire.

Complex TPC-DS queries chain four to eight shuffle stages, and every stage barrier waits on the slowest worker. If codec threads steal enough cycles on one node to stretch a stage by a few dozen milliseconds, every other node sits idle at the barrier and the tail compounds across stages.

Two further second-order costs are mechanism inferences we didn't isolate with hardware counters. First, cache: LZ4 maintains a 16–64 KB hash table and turns "encode → socket" into extra memory passes right while hash-join build tables and aggregation maps are fighting for L2/L3, likely evicting hot lines and depressing operator IPC. Second, memory: uncompressed and compressed buffers coexist at both ends, and a worker running close to its memory cap can get nudged over the spill threshold by those extra concurrent buffers.

To be fair, second-order effects flip in compression's favor on slow links. On a 2 Gbps throttled link or cross-AZ path, many-to-one fan-in triggers TCP incast and NIC pacing queues; cutting wire bytes by 58% shaves off queueing tails well beyond what simple bandwidth division predicts.

## When one node hits the throttle wall, both static switches lose

To test cross-AZ traffic, we spun up a 2+2 cross-AZ cluster of four `i8g.xlarge` nodes (two in each AZ, 0.65–0.84 ms cross-AZ RTT) and ran the 11 heaviest shuffle queries. AWS handed us a better experiment than anything we could have rigged by hand: one node had already burned through its ENA burst credits before the run, clamping every stream from 1 to 8 flows flat at 2.33 Gbps (73 MB/s/core, deep below the 279 MB/s/core line), while the other three nodes kept their full 10 Gbps (310 MB/s/core, above it).

Those 11 queries settled the static-switch debate on the spot:

| Policy (2+2 cross-AZ, 1 node at 2.33 Gbps + 3 nodes at 10 Gbps) | 11-query total | vs. Off | vs. Always-On | Wire bytes | Compress CPU (core-s) |
|---|---:|---:|---:|---:|---:|
| Off | 79.27 s | — | +11.8% | 35.83 GB | 0.00 |
| Always-On LZ4 | 70.92 s | −10.5% | — | 14.99 GB | 61.71 |
| **Per-link adaptive** | **67.09 s** | **−15.4%** | **−5.4%** | **25.06 GB** | **29.76** |

Adaptive mode beat Off by 12.18 s (−15.4%) and beat Always-On by another 3.83 s (−5.4%), winning 10 of the 11 queries against both static modes at once (the sole exception was DS23, 4.54 s vs. 4.50 s — 40 ms off Always-On). The mechanism shows straight up in the counters: Always-On compressed every edge across all four nodes (61.71 core-s), wasting CPU on the fast 10 Gbps edges between the three healthy nodes; adaptive mode compressed only the edges touching the throttled 2.33 Gbps node, cutting compression CPU in half to 29.76 core-s and landing wire traffic squarely in the middle at 25.06 GB.

DS04 and DS11 make the sharpest case. Because DS04 compresses poorly (1.84×), Always-On actually ran slower than Off (6.05 s vs. 5.63 s) — the CPU wasted on the three fast nodes outweighed the bytes saved on the one slow node. Adaptive compressed only the slow edges and finished in 5.50 s, beating both. DS11 did the exact same thing: Off 3.63 s, Always-On 3.70 s, adaptive 3.48 s. And on the heaviest query, DS67, adaptive dropped time from 14.71 s (Off) and 13.59 s (Always-On) down to 12.47 s — dragging a 2.33 Gbps crippled node across two AZs and still matching our healthy same-AZ four-node cluster (12.53 s).

<ShuffleQuerySplitWidget>
Per-query evidence on both sides of the tipping point: the default 2+2 cross-AZ view (1×2.33G + 3×10G) highlights DS04 (+7.4% → −2.4%) and DS11 (+1.8% → −4.1%) flipping from regressions to wins alongside 10/11 double-wins; switch to 38G <code>c7gn</code> warm cache to see Always-On slow 8/8 queries while Auto stays flat at 0.00 core-s.
</ShuffleQuerySplitWidget>

The design sounds like fifty lines of code: each worker tracks effective throughput per peer, sends raw on fast edges, and switches on LZ4 on slow ones. Easy enough so far? In practice we walked straight into two symmetric traps.

### Trap 1: misclassifying a fast link as slow

Our first version divided the end-to-end duration of the first shuffle exchange to a peer into its byte count. That first request carried the TCP handshake and slow-start ramp, so its apparent throughput looked nowhere near 10G line rate. The link got stamped "slow" after the first batch and dutifully compressed LZ4 for the rest of the query. The fix was excluding startup and small-transfer distortion, updating peer rate estimates only from steady-state transfers past a minimum byte threshold.

### Trap 2: misclassifying a slow link as fast on cold start

The moment we discarded startup samples, the mirror-image bug appeared. On a freshly started cluster running its first heavy shuffle, no peer has history yet, so every edge starts uncompressed while waiting for enough bytes to measure. If the peer sits behind a throttled link, the first wave of several hundred megabytes slams straight into the bandwidth wall raw.

Rather than guessing from scratch in user space, we split the two kinds of slow links. For high-latency or cross-region paths, Linux's TCP stack already measures base latency during connection setup: reading the kernel's minimum RTT via `getsockopt(..., TCP_INFO)` (falling back to smoothed RTT) avoids handshake and scheduling jitter, and anything above 1.5 ms switches compression on before the first big wave goes out raw. For low-RTT links that are simply bandwidth-throttled — like the 0.65–0.84 ms node clamped to 2.33 Gbps by ENA burst exhaustion — the consumer measures directional throughput on the first steady-state chunk (at least 256 KiB) and piggybacks that rate back to the sender on the next pull request, flipping only the throttled edges to LZ4 while leaving the three 10 Gbps peers uncompressed.

## Five real clusters, one ledger

Here are all five live AWS clusters side by side. Every run uses the exact same engine binary (zero cross-build borrowing), every query passed row-by-row parity checks, and warm-up queries were kept outside the 11-query heavy set to avoid confounding them.

| AWS cluster topology (all 16 physical cores) | Measured BW & B/c | Suite | Off | Always-On | **Adaptive** | Adaptive compress CPU (core-s) |
|---|---|---|---:|---:|---:|---:|
| `8 × i8g.large` same-AZ (2 cores/node) | 9.93 Gbps (621 MB/s/core) | 121q | 167.35 s | 174.32 s (+4.2%) | **165.03 s** (−5.3% vs. Always) | 0.02 (99.98% off) |
| `4 × i8g.xlarge` same-AZ (4 cores/node) | 9.93 Gbps (310 MB/s/core) | 121q | 171.68 s | 182.64 s (+6.4%) | **172.49 s** (−5.6% vs. Always) | 0.76 (99.6% off) |
| `2 × i8g.2xlarge` same-AZ (8 cores/node) | 11.91 Gbps (50% loopback) | 11 heavy | 73.53 s | 84.80 s (+15.3%) | **76.64 s** (−9.6% vs. Always) | 9.52 (−82.2% vs. Always) |
| `4 × i8g.xlarge` 2+2 cross-AZ | 1×2.33G (73) + 3×10G (310) | 11 heavy | 79.27 s | 70.92 s (−10.5%) | **67.09 s** (−15.4% / −5.4%) | 29.76 (−51.8% vs. Always) |
| `2 × c7gn.2xlarge` warm cache (8 cores/node) | 37.70 Gbps (589 MB/s/core) | 8 heavy (0 disk) | 50.26 s | 61.00 s (+21.4%) | **49.67 s** (−18.6% vs. Always) | 0.00 (100% off) |

<ShuffleTrendWidget>
All five live AWS clusters ordered by effective per-core bandwidth: once past the 279 MB/s/core tipping point, Always-On LZ4 (orange) flips from −10.5% into +4.2% to +21.4% regressions, while Auto (blue) tracks the lower envelope (−15.4% on the mixed cluster, flat around 0% on fast links). Toggle to Compress CPU to compare the compute bill.
</ShuffleTrendWidget>

Scan down the table by per-core bandwidth and the simple model tracks reality right across the spectrum.

On `2 × c7gn.2xlarge` at 589 MB/s/core with disk reads stripped completely out of the picture, Always-On LZ4 slowed every single one of the eight queries: DS11 took 40.4% longer (4.83 s vs. 3.44 s), DS75 +39.2%, DS04 +37.6%, DS64 +30.4%, and Q18 +24.7%, losing 10.74 s (+21.4%) in total. Adaptive mode spent 0.00 s of compression CPU across all eight queries (plus Q10), finishing in 49.67 s — matching Off and beating Always-On by 18.6%.

Across the full 121-query cold suite on `8 × i8g.large` (621 MB/s/core, 80 Gbps aggregate) and `4 × i8g.xlarge` (310 MB/s/core), adaptive mode spent just 0.02 and 0.76 core-s on compression — effectively staying off 99.6%–99.98% of the time — and beat Always-On by 9.29 s and 10.15 s respectively.

Four representative heavy queries across topologies (parentheses show adaptive mode's remote wire bytes and compression CPU):

| Query | `8 × i8g.large` same-AZ | `4 × i8g.xlarge` same-AZ | `4 × i8g.xlarge` 2+2 cross-AZ | `2 × c7gn.2xlarge` warm |
|---|---|---|---|---|
| DS78 | 4.44 s (6.30 GB / 0.00 s) | 5.49 s (5.40 GB / 0.00 s) | 6.29 s (3.74 GB / 4.18 s) | 6.42 s (0.00 s) |
| Q09 | 5.79 s (5.09 GB / 0.00 s) | 5.55 s (4.30 GB / 0.00 s) | 6.73 s (3.15 GB / 3.85 s) | — |
| DS67 | 8.18 s (4.83 GB / 0.00 s) | 12.53 s (4.02 GB / 0.00 s) | 12.47 s (2.74 GB / 3.11 s) | — |
| DS04 | 4.25 s (2.94 GB / 0.00 s) | 4.67 s (2.37 GB / 0.00 s) | 5.50 s (1.84 GB / 2.13 s) | 5.41 s (0.00 s) |

Watch DS78 travel across clusters: 0.00 s of compression CPU on both same-AZ `i8g` clusters and on `c7gn`, then the moment it lands on the heterogeneous cross-AZ cluster it cuts wire volume from 5.40 GB to 3.74 GB using 4.18 core-s (less than half of Always-On's 9.06 core-s) and finishes in 6.29 s, ahead of both Off (8.24 s) and Always-On (6.59 s).

## What's still open

With compression accounted for, three remaining gaps stand out clearly.

First, the distributed overhead against one 16-core node on the same build (111.19 s on `i8g.4xlarge`) isn't compression anymore. Our `8 × i8g.large` run took 165.03 s, leaving a 53.84 s gap. Compression took 0.02 core-s, and shuffle encode plus decode totaled 75.69 core-s — about 4.7 s spread across 16 cores. The remaining ~49 s points to partition skew, stage contention inside isolated 2-core processes, and minor spill when memory gets carved into per-worker pools (both the four- and eight-node 121-query runs spilled 2.51 GB versus 0 on one machine). DS67's scaling across node counts hints at how much aggregate NIC bandwidth matters too: 19.80 s on `2 × 8c`, 12.53 s on `4 × 4c`, and 8.18 s on `8 × 2c`.

Second, adaptive mode still spent 9.52 core-s on `2 × i8g.2xlarge`, finishing 3.11 s behind Off (76.64 s vs. 73.53 s). The culprit is AWS EC2's 5 Gbps single-flow TCP cap: one TCP stream between two nodes tops out at 4.97 Gbps, requiring multiple flows to reach the instance's 11.91 Gbps ceiling. During bursts where Q18, DS23, DS64, or DS75 poured traffic down a single peer connection, that 5 Gbps per-flow ceiling briefly tripped compression (the other five heavy queries — Q10, DS04, DS11, DS67, and DS78 — stayed at 0.00 s). Opening parallel connections per peer on two-node topologies or widening hysteresis should recover those 3 seconds.

Third, everything here ran over direct worker-to-worker TCP. Once clusters grow larger or spill elastic shuffle onto object storage like S3 or S3 Express, request latency jumps by an order of magnitude and the math around per-core throughput and range coalescing resets completely. That's a post for another day.

## Postscript

When packing for a trip, plenty of people stuff their clothes into vacuum compression bags. If you're fighting for space on a train luggage rack, it's worth the trouble; if you're driving an empty minivan, kneeling on the living-room floor pumping air out of bags just delays departure. Shuffle edges inside a cloud cluster are no different — some are boarding a crowded train, and some are riding in the minivan.

Something that costs 6% on same-AZ 10G and 21% on a 38G network-optimized box can sit quietly in a codebase for years, because everything keeps working and almost nobody questions a twenty-year-old "common sense" default. Having done the arithmetic once, the next time a "practically free" switch wants to move onto the hot path, we'll put a stopwatch on both sides first.

<p class="blog-foot">All measurements ran on dedicated AWS `us-east-1` Spot instances using the same GooseDB binary across five cluster topologies: `8 × i8g.large` (2 cores / 16 GiB each), `4 × i8g.xlarge` (4 cores / 32 GiB each, one same-AZ cluster and one 2+2 cross-AZ cluster), `2 × i8g.2xlarge` (8 cores / 64 GiB each, all Graviton4 with local NVMe), and `2 × c7gn.2xlarge` (Graviton3 network-optimized, timed from isolated per-query warm page cache to eliminate disk reads). The dataset is local Zstandard Parquet TPC-H (22 queries) and TPC-DS (99 queries) at SF100, calibrated before every run with ping and multi-stream 60–90 s sustained iperf3 tests (never instant peaks). All three arms (Off, Always-On, Adaptive) passed row-by-row output parity verification on every cluster; Q10 was excluded from the zero-disk `c7gn` eight-query total because its uncompressed run triggered a single EBS read.</p>
