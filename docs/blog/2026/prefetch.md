---
title: "Why prefetch made our queries slower"
date: 2026-12-07
order: 1
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "10 min read"
tags: [performance, execution, storage]
summary: "A five-version prefetch PR that looked like free overlap on paper, why 17 queries regressed in a full 121-query re-check, and how NVMe page-cache behavior broke textbook assumptions."
translation: /zh/blog/2026/prefetch
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "The Ultimate Query Engine, in 2026"
  link: /blog/2026/why-we-build-goosedb
next:
  text: "How do we know it actually got faster?"
  link: /blog/2026/benchmark-faster
---

This PR went through five versions before we closed it ourselves. In the last one, Q01, the query that stood to gain the most, got 3.1 ms faster. Q01 takes 2.36 seconds.

By the textbook, this PR was free money. Run a background thread that prefetches, reading the next chunk while the CPU works on the current one. This post is about the gap between theory and measurement: state the theory properly, show the numbers, then explain why reality didn't play along. Spoiler: **the theory was fine. Its assumptions weren't.**

## In theory, prefetch is free

Prefetch is double buffering. Say each chunk takes T_io to read and T_cpu to process. Done serially, a chunk costs the sum. Read the next chunk while computing on this one, and the two overlap, so you only pay for the larger:

<div class="blog-formula">serial ≈ T_io + T_cpu　→　prefetch ≈ max(T_io, T_cpu)</div>

As long as T_io ≤ T_cpu, the I/O disappears entirely. That result quietly assumes two things: the disk has spare capacity, so the extra reads don't make T_io longer, and there's actually some I/O wait to hide.

Now for practice. The rule for a regression: cold reads, old and new builds alternated in 3 pairs, median taken. Any query more than 3% slower fails.

- v1: Q01 5.41% faster, DS78 3.69% faster, 35–50% fewer `pread` calls. But Q09 was 2.00% slower and used 2.83% more CPU
- v3: across all 121 queries, 17 got consistently slower. Q12 was 15.01% slower while its CPU barely moved (+0.2%). The throttle capped demand reads (the reads a thread is actually waiting on) at 8 in flight, where 16 threads used to read in parallel
- v4: demand reads no longer throttled. Now Q09 was 13.75% slower
- Diagnosis: with prefetch depth set to 0, DS07 was still 11.07% slower. The culprit was an “adjacent-column coalesced read” that had slipped into the same PR. Q09's extra 516 ms really was the background prefetch fighting for disk and cores
- v5: both fixed. DS04 still 3.26% slower, Q01 only 3.1 ms faster. Closed, no v6

Five versions in, **not one made individual queries reliably faster.** Neither assumption held, as it turned out. Time to take the disk apart.

## In theory, an SSD is a parallel machine

Our test box has one local NVMe SSD. Start on the software side. NVMe gives each core a pair of ring buffers, a submission queue (SQ) and a completion queue (CQ). The driver writes a read command into the SQ and rings the doorbell. When the drive is done, it writes the result into the CQ and raises an interrupt. The number of commands submitted but not yet completed at any moment is the QD.

Now the drive side. Commands arrive at the controller, where the FTL (Flash Translation Layer) maps each LBA to a physical location. Data is spread across several channels. Each channel has a few dies hanging off it, and each die is split into planes. In this parallel model, **a single die isn't fast at reading a page. An SSD is fast because lots of dies read at once.** A large request is split into pages and spread across channels and dies, so the higher the QD, the more dies are working at once.

<PrefetchSsdWidget>

Figure 1. Drag QD and block size to see how requests get split up and spread across the dies. 8 channels × 4 dies and 16 KiB pages are illustrative, not this drive's real layout. Bandwidth is estimated with Little's law (below): QD1 latency comes from fio on the data region (interpolated between measured sizes), capped only by the measured bandwidth ceiling of about 3.1 GB/s. The IOPS limit isn't modeled, so small-block, high-QD numbers are optimistic. Anything above QD 16 is extrapolated.

</PrefetchSsdWidget>

The model makes a testable prediction. 1 MiB is 256 times the data of 4 KiB, but its latency should come nowhere near 256 times.

We checked with fio (`O_DIRECT` to bypass the page cache, `libaio`, random reads, one job at QD1), reading regions that actually hold SF100 parquet data: 8 files, 27.53 GiB in all. 4 KiB averaged 67.5 µs and 1 MiB 378 µs. **256 times the data, 5.6 times the latency.**

Reality did set one trap first. Our first run hit the raw device and got 44 µs for 4 KiB, with the average below p50 at every size. That looked too good to be true, and it was. Some blocks had never been written (or had been trimmed). The FTL looks them up in its mapping table, finds nothing, and hands back a page of zeros without touching NAND. If you benchmark an SSD, read real data.

<PrefetchLatencyWidget>

Figure 2. Log-log axes. The blue line is fio's measured QD1 average latency on the data region; the dashed line extrapolates linearly from 4 KiB by data size. Hover or drag to see avg / p50 / p99 for each size.

</PrefetchLatencyWidget>

So where did the missing two orders of magnitude go? Two places:

- Fixed overhead: every command goes through submission, the FTL lookup, a die page read, the transfer back and the completion interrupt. For a small request that's nearly all of the latency, whatever the byte count
- Internal parallelism: 1 MiB is split into many pages that dies on different channels read at the same time, so it takes about as long as the slowest path, not the sum of all the pages

That's why single-job QD1 bandwidth climbs with block size, from 0.059 GB/s at 4 KiB to 2.60 GB/s at 1 MiB, ever closer to filling the disk.

## In theory, more QD means more bandwidth

The humblest result in queueing theory is Little's law<sup class="cite"><a href="#ref-1">[1]</a></sup>: the average number of requests in a system equals throughput times the average time each request spends there. In disk terms:

<div class="blog-formula">bandwidth ≈ QD × block size / latency</div>

Read naively, raising QD just lights up more dies, latency stays put, and bandwidth goes up. What the formula doesn't tell you is where the ceiling is. Once every die is busy, bandwidth stops, and the only term left to move is latency.

fio acts this out for us. With 512 KiB blocks and QD1 per thread, 8 threads already reach 3.145 GB/s. With 16 threads it's still 3.145 GB/s. Bandwidth doesn't budge, but average latency goes from 1.32 ms to 2.65 ms, exactly double. This drive tops out at about 3.1 GB/s. **Past saturation, extra QD just turns into queueing.**

<PrefetchSaturationWidget>

Figure 3. Left: bandwidth. Right: average latency (each chart has its own y axis). From 8 to 16 threads, bandwidth stays flat and latency doubles. At 1 thread, Little's law comes out a bit higher than measured, because fio's clat (completion latency) leaves out the user-space time between two I/Os.

</PrefetchSaturationWidget>

One more number for your pocket: at 4 KiB and QD1, a single stream completes only 14,462 reads per second (0.059 GB/s). It'll be back at the end.

## In practice, neither assumption held

With that yardstick, back to the two assumptions. We measured block-layer and `pread64` distributions for DS75 and Q01, and each broke one.

DS75 broke the first: the disk had no spare capacity. 16 workers issued 18,390 `pread64` calls totaling 2.90 GiB, median 108.5 KiB, with 78% of the bytes in large 256 KiB–1 MiB reads. At the block layer the disk actually read 4.72 GiB, 1.63 times what user space asked for, with 134 KiB average requests and 0.456 ms average await. Little's law puts QD at about 6.6. The whole query averaged 1.99 GB/s over 2.54 s, comfortably below the ceiling, but not all of that is scan. Sampled in 100 ms windows, 14 of the 21 windows with reads were at 2.5 GB/s or more and 12 (57%) were at 2.8–3.156 GB/s. **For almost 0.8 seconds in the middle of the scan (802 → 1,605 ms), it sat right at the 3.1 GB/s ceiling**: 3.135–3.156 GB/s, 23.2K–23.6K IOPS, 130–132 KiB average requests, estimated QD 10.7–11.0. Set QD to 11 and block size to 128K in Figure 1 and every die is already lit. Background prefetch now just competes with demand reads for the same queue, and T_io gets longer. v1 had been telling us this all along: DS75 was flat running alone on 16 threads, but 8.2% faster in the 4-thread concurrency test. With fewer threads, the disk finally had some room.

Q01 broke the second: there was no I/O wait to hide. About 14.2 of its 16 cores were busy decoding and aggregating. It issued 34,190 `pread64` calls totaling 3.86 GiB, median 52.6 KiB. The interesting part is latency. The `pread64` p50 was just 19 µs, far faster than anything fio measured on this disk (4 KiB, 67.5 µs average). Nothing that touches the disk is that fast, so: **the data was already in the page cache.**

We use plain buffered `pread`, not `O_DIRECT` like fio. Linux's readahead heuristic is simple: when it notices a file being read sequentially, it asynchronously pulls the following pages into the page cache, starting with a small window that grows up to `read_ahead_kb`. Q01's block layer read 4.09 GiB (only 1.06× amplification), with 132.6 KiB average requests and QD about 2.35. The disk wasn't busy, the CPU was, and the kernel had already hidden T_io. We'd reinvented the same wheel in user space, so of course it only saved 3.1 ms.

<PrefetchTimelineWidget>

Figure 4. Illustrative timeline, not measured durations. Blue is a demand read some thread is waiting on, orange is background prefetch (labeled pf when narrow; ✗ marks one that never gets used), gray is other threads' reads, dashed boxes are kernel readahead, and outlined boxes are CPU work.

</PrefetchTimelineWidget>

## The theory was right. The assumptions were wrong.

There's nothing wrong with the theory of prefetch. It just needs a disk with room to spare and a CPU sitting idle, waiting for data. We had neither. Next time we want to add a prefetcher, we'll check the assumptions first:

- Is the disk full? Work out QD × block size / latency with Little's law and compare it with the ceiling fio measures
- Is the CPU full? If every core is busy computing, nobody is around to use the I/O wait you saved
- Is the kernel doing readahead? Check whether `pread` latency is below the disk's fastest latency. If it is, the page cache is doing you a favor

Each takes a few minutes. We spent five versions. **Measure first, then optimize.** We've been saying that for years. We think we finally believe it.

## Afterword: what about turning readahead off?

One obvious-looking corollary was left. 39% of the bytes DS75 read from disk were kernel readahead that user space never asked for. The disk is full, so reading fewer bytes has to help, right? The bandwidth model says so. We ran it.

We set `read_ahead_kb` from 128 to 0 and ran the same 3 alternating pairs:

- DS75: 2,532.5 → 5,521.3 ms (+118%). Bytes read from disk did drop 36.7% (4.728 → 2.992 GiB), but the NVMe IO count went from 36,932 (134.2 KiB average) to 774,788 (4.0 KiB)
- Q01: 2,350.3 → 6,885.6 ms (+193%). Bytes went from 4.091 GiB to 3.917 GiB, and IOs from 32,400 (132.4 KiB) to 1,017,391 (4.0 KiB)

That's 2.2× and 2.9× slower. The bandwidth model counts bytes, not requests. With buffered I/O and readahead off, each 100–400 KiB `pread` gets split into synchronous 4 KiB page reads, one after another, and every one of them hits the 4K wall: 67.5 µs each at QD1, 59 MB/s per stream. We saved some bytes, and the IO count went up 21× and 31×. **It was never the bytes. It was the count.**

So getting rid of DS75's 1.63× read amplification without giving up large reads means going around the page cache and doing the work ourselves, with `O_DIRECT` or io_uring. As it happens, our cache layer, cache2, already supports io_uring. Next time we'll look at whether that road actually leads anywhere.

## Update (2026-12-10): it led somewhere — `io_uring` + `O_DIRECT` on AWS `i8g.4xlarge`

We built that path (`3ed2aecf`): a per-driver Linux `io_uring` local Parquet reader with 1-morsel lookahead and cold/warm adaptive `O_DIRECT` (`GOOSE_LOCAL_IO=auto`). On AWS `i8g.4xlarge` (Graviton4 16 physical cores, AWS Nitro Gen3 local NVMe saturating at **4.50 GiB/s** / 4,607 MiB/s at 512 KiB `nj=2`), bypassing the page cache on cold reads delivered both halves of what buffered `pread` could not — **large coalesced I/Os AND zero kernel readahead amplification**:

| Query (cold, `i8g.4xlarge`) | `pread` (`3e6885b8`) | `io_uring` + `O_DIRECT` (`3ed2aecf`) | Physical NVMe read |
|---|---:|---:|---:|
| `Q01` | 1.785 s | **1.470 s** (-17.6%) | 4,932 MB → **4,163 MB** (-15.6%) |
| `DS75` | 2.110 s | **1.869 s** (-11.4%) | 4,193 MB → **3,237 MB** (-22.8%) |
| `Q06` (`f9f801a6` A/B) | 1.179 s | **0.751 s** (-36.3%) | 4,836 MB → **3,791 MB** (-21.6%, 1.01× column bytes) |

Two details from `strace` and block-layer counters confirmed the model completely:

1. **Zero readahead amplification**: toggling `POSIX_FADV_RANDOM` on `DS75` under `io_uring + O_DIRECT` read the **exact same `3,237,433,344` bytes** from NVMe in both modes, while `pread64` calls on `Q01` dropped from `6,986` to `2` (footer only).
2. **One more Linux kernel trap**: in our first `auto` run on Linux 7.0 XFS, driver 0 probed `file_len / 2` with `preadv2(RWF_NOWAIT)` and got `EAGAIN` (cold) — which caused XFS to kick off asynchronous kernel readahead for that page, so drivers `1..15` probing microseconds later hit the freshly warmed page and fell back to `pread64`. Sharing a single per-scan strategy cache across all drivers fixed it (`preadv2 = 1`, `io_uring_setup = 16/16`), cutting the full 121-query SF100 cold suite on `i8g.4xlarge` from **111.2 s** (`111/121` vs DuckDB 2.0.1) to **93.8 s** (**`121/121`**, `0.600×` of DuckDB's `156.4 s`).

---

## References

<ol class="blog-refs">
<li id="ref-1">J. D. C. Little. <i>A Proof for the Queuing Formula: L = λW</i>. Operations Research 9(3):383–387, 1961.</li>
<li id="ref-2">J. Axboe. <i>fio — Flexible I/O Tester</i>. <a href="https://github.com/axboe/fio">github.com/axboe/fio</a></li>
</ol>
<p class="blog-foot">Test setup: Alibaba Cloud ecs.i4g.8xlarge (16 physical cores / 32 threads, local NVMe SSD, fio read ceiling ≈ 3.1 GB/s); 121 TPC-H + TPC-DS SF100 queries; cold reads, base/cand alternated in 3 pairs, median.</p>
