---
title: "Single-node performance, part 1: 121 queries vs DuckDB at SF100"
date: 2026-12-08
order: 6
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "10 min read"
tags: [benchmarks, performance, execution]
summary: "All 121 TPC-H and TPC-DS queries at SF100 on AWS i8g.4xlarge (Graviton4, 16 physical cores): 93.8 s vs 156.4 s for DuckDB 2.0.1, faster on all 121 queries and all 367 pairs, at roughly half the peak memory. Where the time goes, why the memory is lower, and what the headline leaves out."
translation: /zh/blog/2026/single-node-performance
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "One core out of sixteen: who is running?"
  link: /blog/2026/thread-heat
next:
  text: "Does shuffle compression still pay for itself?"
  link: /blog/2026/shuffle-compression
---

We ran all 22 TPC-H and all 99 TPC-DS queries at scale factor 100 on one 16-core AWS `i8g.4xlarge` machine (Graviton4 + AWS Nitro Gen3 local NVMe), GooseDB against DuckDB 2.0.1, cold cache, three alternating pairs per query. Summed over per-query medians, GooseDB took **93.8 s** and DuckDB took **156.4 s**. That's 1.67× faster overall, 40% less wall time.

*(Updated 2026-12-10 with AWS `i8g.4xlarge` Graviton4 measurements on commit `3ed2aecf`, including Linux `io_uring` + adaptive `O_DIRECT`. The earlier x86-64 Intel Xeon Platinum 8369B snapshots remain archived under `docs/.vitepress/data/sf100-history/archive-ecs-xeon-8369b/`.)*

This is part 1 of a two-part series, and it starts where every long journey does: with a single step, one machine. Part 2 is about what happens when you add more of them.

## The result

| | GooseDB | DuckDB 2.0.1 | GooseDB / DuckDB |
|---|---:|---:|---:|
| Total wall time, 121 queries | 93.8 s | 156.4 s | 0.60× |
| TPC-H (22) | 31.8 s | 42.3 s | 0.75× |
| TPC-DS (99) | 62.0 s | 114.1 s | 0.54× |
| Per-query geometric mean | | | 0.58× |
| Queries with a lower median | 121 / 121 | 0 / 121 | |
| Individual alternating pairs won | 367 / 367 | 0 / 367 | |
| Total CPU time | 1,178 core-s | 1,882 core-s | 0.63× |
| Peak RSS, geometric mean | | | 0.54× |
| Peak RSS, median across queries | 349 MiB | 708 MiB | |
| Queries at or below DuckDB's peak RSS | 117 / 121 | | |
| Result parity | 367 / 367 runs | | |

The ratios run from 0.07× (TPC-DS Q88, 0.26 s vs 3.47 s) to 0.97× (TPC-H Q16, 0.41 s vs 0.43 s). The full per-query table, with run history and sparklines, is on the [benchmarks page](/benchmarks/).

<PerfRatioWidget>

Figure 1. Every query's median wall time on GooseDB divided by its median on DuckDB, sorted from the biggest win to the smallest. The y axis is logarithmic, and the dashed line at 1.0 is where the two engines tie. Squares are TPC-H, circles are TPC-DS. Labeled points are the queries discussed in this post.

</PerfRatioWidget>


When we first moved this suite onto AWS `i8g.4xlarge` (`2928c9eb`), GooseDB took 117.4 s with 15 queries slower than DuckDB; removing an x86-only hash-probe fork and parallelizing integer Bloom builds (`3e6885b8`) brought that to 111.2 s with 10 slower; adding Linux `io_uring` + adaptive `O_DIRECT` with 1-morsel lookahead (`3ed2aecf`) dropped another 17.4 s to 93.8 s and swept all 121 queries. This post covers where the core margin comes from, not just the I/O layer.

## How we measured

The details of the method have [their own post](/blog/2026/benchmark-faster). The short version:

- **Machine**: AWS `i8g.4xlarge` (AWS Graviton4 / Neoverse-V2, 16 physical cores at 1 thread/core, 128 GiB RAM, AWS Nitro Gen3 local NVMe on XFS, Ubuntu 24.04 Linux 7.0, no swap)
- **Settings**: 16 threads and a 96 GiB memory limit on both sides, zero environment overrides (default `GOOSE_LOCAL_IO=auto`). DuckDB reads the Parquet files through views over `read_parquet`, with its temp directory disabled. Neither engine spilled a single byte on any query
- **Data**: TPC-H and TPC-DS SF100 as local Zstandard Parquet files
- **Cold cache**: before every run, all input files are evicted from the page cache with `posix_fadvise(DONTNEED)`, and `mincore()` confirms zero resident bytes. Every run is a fresh process
- **Pairs**: each query runs as three alternating pairs (GooseDB→DuckDB, DuckDB→GooseDB, GooseDB→DuckDB). We report the median; totals are sums of medians. Two noisier queries, TPC-DS Q67 and Q97, got five pairs
- **Timing**: from submitting the SQL to the last row arriving in Python, the same scope on both sides
- **Parity**: every run's output is compared row by row against the other engine (absolute tolerance 1e-9, relative 1e-10). All 367 pairs matched

Engines: GooseDB at commit `3ed2aecf`, DuckDB `2.0.1` from PyPI. The harness is in the repo, and the [reproduce guide](/benchmarks/reproduce) walks through running it.

## Less work, and now better I/O concurrency too

Divide each engine's total CPU time by its total wall time and you get the average number of active cores: **12.5 for GooseDB, 12.0 for DuckDB**. Before `io_uring`, GooseDB averaged fewer active cores than DuckDB because synchronous buffered `pread` stalled cold-scan threads; with `io_uring` + `O_DIRECT`, GooseDB keeps slightly more cores busy while still doing **37% less total CPU work** (1,178 vs 1,882 core-seconds). GooseDB used less CPU than DuckDB on 113 of the 121 queries.

The core edge is still how much work each query turns into: how many times a table is scanned, how many rows reach a hash table, how many bytes get decoded and copied along the way. Five queries show the main patterns.

<PerfWorkWidget>

Figure 2. The five queries below, median wall time and median CPU time (user + system across all threads) for each engine. The CPU bars shrink roughly in step with the wall-time bars: the time saved is work not done, not extra cores put to use.

</PerfWorkWidget>


### TPC-DS Q88: one scan instead of eight

<details class="blog-sql">
<summary>View SQL</summary>

```sql
SELECT *
FROM
  (SELECT count(*) h8_30_to_9
   FROM store_sales,
        household_demographics,
        time_dim,
        store
   WHERE ss_sold_time_sk = time_dim.t_time_sk
     AND ss_hdemo_sk = household_demographics.hd_demo_sk
     AND ss_store_sk = s_store_sk
     AND time_dim.t_hour = 8
     AND time_dim.t_minute >= 30
     AND ((household_demographics.hd_dep_count = 4
           AND household_demographics.hd_vehicle_count<=4+2)
          OR (household_demographics.hd_dep_count = 2
              AND household_demographics.hd_vehicle_count<=2+2)
          OR (household_demographics.hd_dep_count = 0
              AND household_demographics.hd_vehicle_count<=0+2))
     AND store.s_store_name = 'ese') s1,
  (SELECT count(*) h9_to_9_30
   FROM store_sales,
        household_demographics,
        time_dim,
        store
   WHERE ss_sold_time_sk = time_dim.t_time_sk
     AND ss_hdemo_sk = household_demographics.hd_demo_sk
     AND ss_store_sk = s_store_sk
     AND time_dim.t_hour = 9
     AND time_dim.t_minute < 30
     AND ((household_demographics.hd_dep_count = 4
           AND household_demographics.hd_vehicle_count<=4+2)
          OR (household_demographics.hd_dep_count = 2
              AND household_demographics.hd_vehicle_count<=2+2)
          OR (household_demographics.hd_dep_count = 0
              AND household_demographics.hd_vehicle_count<=0+2))
     AND store.s_store_name = 'ese') s2,
  (SELECT count(*) h9_30_to_10
   FROM store_sales,
        household_demographics,
        time_dim,
        store
   WHERE ss_sold_time_sk = time_dim.t_time_sk
     AND ss_hdemo_sk = household_demographics.hd_demo_sk
     AND ss_store_sk = s_store_sk
     AND time_dim.t_hour = 9
     AND time_dim.t_minute >= 30
     AND ((household_demographics.hd_dep_count = 4
           AND household_demographics.hd_vehicle_count<=4+2)
          OR (household_demographics.hd_dep_count = 2
              AND household_demographics.hd_vehicle_count<=2+2)
          OR (household_demographics.hd_dep_count = 0
              AND household_demographics.hd_vehicle_count<=0+2))
     AND store.s_store_name = 'ese') s3,
  (SELECT count(*) h10_to_10_30
   FROM store_sales,
        household_demographics,
        time_dim,
        store
   WHERE ss_sold_time_sk = time_dim.t_time_sk
     AND ss_hdemo_sk = household_demographics.hd_demo_sk
     AND ss_store_sk = s_store_sk
     AND time_dim.t_hour = 10
     AND time_dim.t_minute < 30
     AND ((household_demographics.hd_dep_count = 4
           AND household_demographics.hd_vehicle_count<=4+2)
          OR (household_demographics.hd_dep_count = 2
              AND household_demographics.hd_vehicle_count<=2+2)
          OR (household_demographics.hd_dep_count = 0
              AND household_demographics.hd_vehicle_count<=0+2))
     AND store.s_store_name = 'ese') s4,
  (SELECT count(*) h10_30_to_11
   FROM store_sales,
        household_demographics,
        time_dim,
        store
   WHERE ss_sold_time_sk = time_dim.t_time_sk
     AND ss_hdemo_sk = household_demographics.hd_demo_sk
     AND ss_store_sk = s_store_sk
     AND time_dim.t_hour = 10
     AND time_dim.t_minute >= 30
     AND ((household_demographics.hd_dep_count = 4
           AND household_demographics.hd_vehicle_count<=4+2)
          OR (household_demographics.hd_dep_count = 2
              AND household_demographics.hd_vehicle_count<=2+2)
          OR (household_demographics.hd_dep_count = 0
              AND household_demographics.hd_vehicle_count<=0+2))
     AND store.s_store_name = 'ese') s5,
  (SELECT count(*) h11_to_11_30
   FROM store_sales,
        household_demographics,
        time_dim,
        store
   WHERE ss_sold_time_sk = time_dim.t_time_sk
     AND ss_hdemo_sk = household_demographics.hd_demo_sk
     AND ss_store_sk = s_store_sk
     AND time_dim.t_hour = 11
     AND time_dim.t_minute < 30
     AND ((household_demographics.hd_dep_count = 4
           AND household_demographics.hd_vehicle_count<=4+2)
          OR (household_demographics.hd_dep_count = 2
              AND household_demographics.hd_vehicle_count<=2+2)
          OR (household_demographics.hd_dep_count = 0
              AND household_demographics.hd_vehicle_count<=0+2))
     AND store.s_store_name = 'ese') s6,
  (SELECT count(*) h11_30_to_12
   FROM store_sales,
        household_demographics,
        time_dim,
        store
   WHERE ss_sold_time_sk = time_dim.t_time_sk
     AND ss_hdemo_sk = household_demographics.hd_demo_sk
     AND ss_store_sk = s_store_sk
     AND time_dim.t_hour = 11
     AND time_dim.t_minute >= 30
     AND ((household_demographics.hd_dep_count = 4
           AND household_demographics.hd_vehicle_count<=4+2)
          OR (household_demographics.hd_dep_count = 2
              AND household_demographics.hd_vehicle_count<=2+2)
          OR (household_demographics.hd_dep_count = 0
              AND household_demographics.hd_vehicle_count<=0+2))
     AND store.s_store_name = 'ese') s7,
  (SELECT count(*) h12_to_12_30
   FROM store_sales,
        household_demographics,
        time_dim,
        store
   WHERE ss_sold_time_sk = time_dim.t_time_sk
     AND ss_hdemo_sk = household_demographics.hd_demo_sk
     AND ss_store_sk = s_store_sk
     AND time_dim.t_hour = 12
     AND time_dim.t_minute < 30
     AND ((household_demographics.hd_dep_count = 4
           AND household_demographics.hd_vehicle_count<=4+2)
          OR (household_demographics.hd_dep_count = 2
              AND household_demographics.hd_vehicle_count<=2+2)
          OR (household_demographics.hd_dep_count = 0
              AND household_demographics.hd_vehicle_count<=0+2))
     AND store.s_store_name = 'ese') s8 ;
```

</details>

Q88 is eight scalar subqueries cross-joined together. Each one counts `store_sales` rows joined to the same three dimension tables, under the same store and household filters, in a different half-hour window. Read literally, that's eight scans of the largest table in the benchmark.

We have an optimizer rule that merges scalar aggregates over the same scan into one scan, with each original aggregate getting its own `CASE WHEN` on whatever is specific to its branch. Q88 didn't trigger it, for a slightly silly reason: one of the shared household filters is written `hd_vehicle_count <= 4+2`. Until constants were folded, the eight branches didn't look identical to the rule. Folding constants first, then lifting the conditions shared by every branch into one filter that can be pushed down to the scan and joins, turns Q88 into one scan of `store_sales` with eight conditional counts.

Result: **0.26 s vs 3.47 s**, 3.1 vs 34.8 core-seconds, and 0.15 GiB peak memory (DuckDB: 0.69 GiB). TPC-DS Q28, six aggregate branches over `store_sales` with different quantity and price ranges, works the same way: 0.76 s vs 3.66 s.

### TPC-DS Q78: don't aggregate groups nobody will keep

<details class="blog-sql">
<summary>View SQL</summary>

```sql
WITH ws AS
  (SELECT d_year AS ws_sold_year,
          ws_item_sk,
          ws_bill_customer_sk ws_customer_sk,
          sum(ws_quantity) ws_qty,
          sum(ws_wholesale_cost) ws_wc,
          sum(ws_sales_price) ws_sp
   FROM web_sales
   LEFT JOIN web_returns ON wr_order_number=ws_order_number
   AND ws_item_sk=wr_item_sk
   JOIN date_dim ON ws_sold_date_sk = d_date_sk
   WHERE wr_order_number IS NULL
   GROUP BY d_year,
            ws_item_sk,
            ws_bill_customer_sk ),
     cs AS
  (SELECT d_year AS cs_sold_year,
          cs_item_sk,
          cs_bill_customer_sk cs_customer_sk,
          sum(cs_quantity) cs_qty,
          sum(cs_wholesale_cost) cs_wc,
          sum(cs_sales_price) cs_sp
   FROM catalog_sales
   LEFT JOIN catalog_returns ON cr_order_number=cs_order_number
   AND cs_item_sk=cr_item_sk
   JOIN date_dim ON cs_sold_date_sk = d_date_sk
   WHERE cr_order_number IS NULL
   GROUP BY d_year,
            cs_item_sk,
            cs_bill_customer_sk ),
     ss AS
  (SELECT d_year AS ss_sold_year,
          ss_item_sk,
          ss_customer_sk,
          sum(ss_quantity) ss_qty,
          sum(ss_wholesale_cost) ss_wc,
          sum(ss_sales_price) ss_sp
   FROM store_sales
   LEFT JOIN store_returns ON sr_ticket_number=ss_ticket_number
   AND ss_item_sk=sr_item_sk
   JOIN date_dim ON ss_sold_date_sk = d_date_sk
   WHERE sr_ticket_number IS NULL
   GROUP BY d_year,
            ss_item_sk,
            ss_customer_sk )
SELECT ss_sold_year,
       ss_item_sk,
       ss_customer_sk,
       round((ss_qty*1.00)/(coalesce(ws_qty,0)+coalesce(cs_qty,0)),2) ratio,
       ss_qty store_qty,
       ss_wc store_wholesale_cost,
       ss_sp store_sales_price,
       coalesce(ws_qty,0)+coalesce(cs_qty,0) other_chan_qty,
       coalesce(ws_wc,0)+coalesce(cs_wc,0) other_chan_wholesale_cost,
       coalesce(ws_sp,0)+coalesce(cs_sp,0) other_chan_sales_price
FROM ss
LEFT JOIN ws ON (ws_sold_year=ss_sold_year
                 AND ws_item_sk=ss_item_sk
                 AND ws_customer_sk=ss_customer_sk)
LEFT JOIN cs ON (cs_sold_year=ss_sold_year
                 AND cs_item_sk=ss_item_sk
                 AND cs_customer_sk=ss_customer_sk)
WHERE (coalesce(ws_qty,0)>0
       OR coalesce(cs_qty, 0)>0)
  AND ss_sold_year=2000
ORDER BY ss_sold_year,
         ss_item_sk,
         ss_customer_sk,
         ss_qty DESC,
         ss_wc DESC,
         ss_sp DESC,
         other_chan_qty,
         other_chan_wholesale_cost,
         other_chan_sales_price,
         ratio
LIMIT 100;
```

</details>

Q78 aggregates store, web and catalog sales separately by year, item and customer, then left-joins the store totals to the other two and keeps only rows where the web or catalog quantity is positive. The store-side aggregation is the expensive part: lots of rows, lots of groups.

That final filter rejects every row where both left joins failed to match. So a store group whose key doesn't appear on either the web or the catalog side can never reach the output, and there's no point aggregating it. We push a semi-filter on the group keys below the store-side hash aggregation: a row survives only if its key exists in at least one of the two other tables. This only applies when the engine can prove that dropping those groups early can't hide anything, such as an overflow error in a `SUM` the query would otherwise have raised.

Result: **2.19 s vs 3.51 s**, and 5.30 GiB peak vs 15.27 GiB, because most of those groups never get a slot in the hash table.

### TPC-H Q21: two EXISTS checks, one pass

<details class="blog-sql">
<summary>View SQL</summary>

```sql
SELECT
    s_name,
    count(*) AS numwait
FROM
    supplier,
    lineitem l1,
    orders,
    nation
WHERE
    s_suppkey = l1.l_suppkey
    AND o_orderkey = l1.l_orderkey
    AND o_orderstatus = 'F'
    AND l1.l_receiptdate > l1.l_commitdate
    AND EXISTS (
        SELECT
            *
        FROM
            lineitem l2
        WHERE
            l2.l_orderkey = l1.l_orderkey
            AND l2.l_suppkey <> l1.l_suppkey)
    AND NOT EXISTS (
        SELECT
            *
        FROM
            lineitem l3
        WHERE
            l3.l_orderkey = l1.l_orderkey
            AND l3.l_suppkey <> l1.l_suppkey
            AND l3.l_receiptdate > l3.l_commitdate)
    AND s_nationkey = n_nationkey
    AND n_name = 'SAUDI ARABIA'
GROUP BY
    s_name
ORDER BY
    numwait DESC,
    s_name
LIMIT 100;
```

</details>

Q21 asks for suppliers whose shipment was late on an order where another supplier also shipped (`EXISTS`), but no other supplier was late (`NOT EXISTS`). Both checks look at `lineitem` again, keyed by order. The straightforward plan builds two hash tables over `lineitem`, one per check.

Both checks key on the same order and compare the same supplier column, only with different filters. We fuse them into one build over one scan that keeps a small state per order: for "any line" and for "late lines only", it records whether exactly one supplier was seen or more than one. Both checks are then answered from that state, without a second hash table or a second scan of `lineitem`.

Result: **3.60 s vs 4.26 s**, 33.9 vs 54.7 core-seconds. (Early on it took 13 s, because a memory-admission check refused to build on the small side and the engine built on `lineitem` instead. That one was fixed a while ago.)

### TPC-H Q01: no plan trick available

<details class="blog-sql">
<summary>View SQL</summary>

```sql
SELECT
    l_returnflag,
    l_linestatus,
    sum(l_quantity) AS sum_qty,
    sum(l_extendedprice) AS sum_base_price,
    sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
    sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
    avg(l_quantity) AS avg_qty,
    avg(l_extendedprice) AS avg_price,
    avg(l_discount) AS avg_disc,
    count(*) AS count_order
FROM
    lineitem
WHERE
    l_shipdate <= CAST('1998-09-02' AS date)
GROUP BY
    l_returnflag,
    l_linestatus
ORDER BY
    l_returnflag,
    l_linestatus;
```

</details>

Q01 is the honest one. It scans `lineitem`, filters on one date, and computes eight aggregates over four groups. There's no join to reorder and no repeated scan to share. It's pure decode-and-arithmetic throughput, and for a long time it was the query we lost on: 2.34 s vs 2.03 s in our previous full run.

The changes that moved it were in the Parquet decoder and in aggregation. On the decode side, dictionary-encoded runs are gathered in batches and `Decimal128` values are decoded in a fused loop, instead of passing through an intermediate vector. On the aggregation side, expressions like `SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax))` with few groups are computed in a single pass over 64-bit values. The 128-bit path is still there, and the fast loop checks magnitude as it goes; any value too wide, a NULL, or an unexpected encoding sends the batch back to the general evaluator without touching the accumulators.

Result: **1.46 s vs 1.92 s**, 21.0 vs 26.6 core-seconds — down from 1.76 s on `3e6885b8` once Linux `io_uring` + `O_DIRECT` eliminated page-cache readahead stalls (see the [2026-12-10 follow-up on our prefetch post](/blog/2026/prefetch)).

### TPC-DS Q67: rollup over a big join

<details class="blog-sql">
<summary>View SQL</summary>

```sql
SELECT *
FROM
  (SELECT i_category,
          i_class,
          i_brand,
          i_product_name,
          d_year,
          d_qoy,
          d_moy,
          s_store_id,
          sumsales,
          rank() OVER (PARTITION BY i_category
                       ORDER BY sumsales DESC) rk
   FROM
     (SELECT i_category,
             i_class,
             i_brand,
             i_product_name,
             d_year,
             d_qoy,
             d_moy,
             s_store_id,
             sum(coalesce(ss_sales_price*ss_quantity,0)) sumsales
      FROM store_sales,
           date_dim,
           store,
           item
      WHERE ss_sold_date_sk=d_date_sk
        AND ss_item_sk=i_item_sk
        AND ss_store_sk = s_store_sk
        AND d_month_seq BETWEEN 1200 AND 1200+11
      GROUP BY rollup(i_category, i_class, i_brand, i_product_name, d_year, d_qoy, d_moy,s_store_id))dw1) dw2
WHERE rk <= 100
ORDER BY i_category NULLS FIRST,
         i_class NULLS FIRST,
         i_brand NULLS FIRST,
         i_product_name NULLS FIRST,
         d_year NULLS FIRST,
         d_qoy NULLS FIRST,
         d_moy NULLS FIRST,
         s_store_id NULLS FIRST,
         sumsales NULLS FIRST,
         rk NULLS FIRST
LIMIT 100;
```

</details>

Q67 is a `ROLLUP` over eight grouping columns, with a `rank()` window on top. It's DuckDB's slowest query in the suite and the most memory-hungry one for both engines.

Two things changed. The partial rollup now groups on dictionary codes rather than full string values, with multi-column keys packed into fixed-width integers. And the window operator now keeps one copy of its buffered input instead of duplicates, which lowers its peak memory. Earlier we had also removed a lock that most worker threads were waiting on (the [thread heat map](/blog/2026/thread-heat) is the tool for spotting that kind of thing).

Result: **3.24 s vs 6.81 s**, 36.9 vs 97.7 core-seconds, and 7.33 GiB peak vs 19.66 GiB.

## Why memory is about half

Across the 121 queries, the geometric mean of GooseDB's peak RSS over DuckDB's is 0.54×, and 117 of 121 queries peak at or below DuckDB. The biggest gaps:

| Query | GooseDB peak | DuckDB peak |
|---|---:|---:|
| TPC-DS Q14 | 0.47 GiB | 8.44 GiB |
| TPC-DS Q23 | 2.86 GiB | 15.53 GiB |
| TPC-DS Q78 | 5.30 GiB | 15.27 GiB |
| TPC-DS Q67 | 7.33 GiB | 19.66 GiB |
| TPC-H Q18 | 1.42 GiB | 7.36 GiB |
| TPC-DS Q95 | 0.58 GiB | 4.05 GiB |

<PerfMemoryWidget>

Figure 3. Median peak RSS per query, DuckDB on the x axis and GooseDB on the y axis, both logarithmic. Points below the solid line used less memory on GooseDB; below the dashed line, less than half. Four queries sit above the line, led by TPC-DS Q75, covered below.

</PerfMemoryWidget>


Most of it is the same story as the CPU: fewer rows reach the places that hold memory. Runtime join filters drop rows at the scan before they reach a hash table. Aggregating below a join means the hash table holds hundreds of thousands of groups instead of hundreds of millions of rows. The Q78 semi-filter and the Q88 fused scan above save memory for the same reason they save time.

The rest is about representation: holding less per row we do keep.

- **Don't store what you can recompute.** The partitioned hash aggregation used to stage an 8-byte hash for every row with a multi-column key. For fixed-width keys we now recompute the hash during the merge instead; on TPC-DS Q97 (55.3M rows) that staging was about 440 MB
- **Codes, not strings.** Grouping on dictionary codes and packed integer keys, as in Q67, keeps wide strings out of the hash tables
- **Exact-size bitsets.** For semi and anti joins on integer keys, membership is a bitset over the key range. TPC-H Q04's needed 71.5 MiB, just over a 64 MiB cap, so it fell back to a much larger general structure. Aligning the cap kept Q04 down to 0.47 GiB (DuckDB: 0.83 GiB)

## What the headline doesn't tell you

**Four queries still use more memory.** The main outlier is TPC-DS Q75, where GooseDB peaks at 3.91 GiB vs DuckDB's 2.56 GiB (three tiny queries — `DS15`, `DS10`, and `DS99` — sit 20–100 MiB above DuckDB, all under 0.40 GiB). On Q75, jemalloc retains recently freed pages under its default 5 s decay rather than immediately returning them to the OS. Making jemalloc decay faster isn't free: a 1 s decay previously slowed Q67 by 8.3%, and immediate purge slowed it by 84%, so we keep the default 5 s decay and track Q75's RSS openly.

**A few margins are still single-digit.** On `3ed2aecf`, GooseDB won all 121 medians and all 367/367 individual pairs with zero ties within 1%, but the closest query is TPC-H Q16 at 0.414 s vs 0.425 s (`0.969×`), followed by `DS30` (`0.932×`), `DS83` (`0.930×`), and `DS38` (`0.926×`).

**It's one machine, one dataset, one version of DuckDB.** Local NVMe, cold cache, 16 threads, enough memory that nothing spills. Object storage, a warm cache, or a smaller memory budget would each change the picture, and we haven't measured those here. DuckDB ran with its defaults apart from the thread count, memory limit and temp directory.

**We looked at these 121 queries very closely.** Every change above is a general rewrite or execution path, with semantic guards and differential correctness tests. But we found them by profiling these workloads, so expect the margin on queries we haven't studied to be smaller than 1.67×.

## Next: more than one machine

Everything here runs in one process on one box. GooseDB also runs the same plans across stateless workers, and the obvious next question is what happens to these numbers with 2, 4 or 8 of them, and at SF1000. Part 2 will cover that.

<p class="blog-foot">Test setup: AWS <code>i8g.4xlarge</code> (AWS Graviton4 / Neoverse-V2, 16 physical cores, 128 GiB RAM, AWS Nitro Gen3 local NVMe on XFS, Ubuntu 24.04 Linux 7.0, no swap). GooseDB <code>3ed2aecf</code> via <code>pygoose</code> (default <code>GOOSE_LOCAL_IO=auto</code>, zero environment overrides), DuckDB 2.0.1, both at 16 threads and a 96 GiB memory limit. TPC-H + TPC-DS SF100, local Zstandard Parquet, 121 queries; cold reads verified with <code>mincore()</code>; three alternating pairs per query (five for TPC-DS Q67 and Q97), medians reported; 367/367 runs result-identical, 0 bytes spilled. Earlier Intel Xeon Platinum 8369B snapshots are archived under <code>docs/.vitepress/data/sf100-history/archive-ecs-xeon-8369b/</code>. CPU time is the process's user + system time across all threads; peak RSS is the process high-water mark (<code>ru_maxrss</code>).</p>
