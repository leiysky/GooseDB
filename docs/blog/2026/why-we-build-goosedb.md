---
title: "The Ultimate Query Engine, in 2026"
date: 2026-12-07
order: 0
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "17 min read"
tags: [engineering, execution, storage, distributed]
summary: "Part 0 of the series · Prologue: from DuckDB and Big Data is Dead to the gap between single-node and 100 TB distributed engines, and the four questions we are trying to answer in one open-source engine."
translation: /zh/blog/2026/why-we-build-goosedb
outline: [2, 3]
aside: true
sidebar: false
prev: false
next:
  text: "Why prefetch made our queries slower"
  link: /blog/2026/prefetch
---

> Part 0 of the series · Prologue. The later posts (prefetching, benchmarking, the query heart monitor, cardinality estimation) each cover one piece. This one is about why we are building this engine at all, and what it might look like if we pull it off.

## Before we start

When DuckDB shipped its 0.1 "Preview Release" in 2019, it was a Volcano-style pull executor: each operator called `GetChunk` on its child and pulled one vector batch at a time<sup class="cite"><a href="#ref-1">[1]</a></sup>. Since then I have read most of its code and every one of its blog posts. I watched it switch from pull to push in 2021<sup class="cite"><a href="#ref-2">[2]</a></sup>, watched external sort, out-of-core hash join and external aggregation land one after another<sup class="cite"><a href="#ref-3">[3]</a></sup><sup class="cite"><a href="#ref-4">[4]</a></sup><sup class="cite"><a href="#ref-5">[5]</a></sup>, and watched it become shorthand for "you can do analytics on a laptop".

So it was with mixed feelings that I read, at the end of August, that DuckLabs was joining AWS<sup class="cite"><a href="#ref-6">[6]</a></sup>, and then, in early December, that DuckDB Scales would debut inside Amazon Athena, with the open-source version to follow in the first half of 2027<sup class="cite"><a href="#ref-7">[7]</a></sup>. The project is still MIT-licensed and still owned by the DuckDB Foundation, and that is worth being glad about. But the era of a small team in Amsterdam polishing it independently, with every new feature going to the community first, has probably ended, in this particular way.

What made DuckDB so compelling all these years was really a single judgment. In 2023 MotherDuck published "Big Data is Dead"<sup class="cite"><a href="#ref-8">[8]</a></sup>: most customers have less than 1 TB of data in total, and even heavy users have a median data size far below 100 GB; data grows much more slowly than compute does; "how many workloads really need more than 24 TB of memory or 445 CPU cores?" The conclusion: one machine is enough, and distributed systems are for the very few.

We want to carry that judgment further. From here on it is "we": first a look back at why the industry was so frustrating back then, then the other half of the answer that DuckDB Scales gives, then the gap we want to fill, and what using the engine might look like if we fill it.

## 1. The industry back then: every open-source option was missing a leg

Go back to 2018–2019. If you wanted to run one SQL query with joins and aggregations over a few dozen GB, on one machine, inside your own process, your open-source options looked roughly like this:

- **SQLite**: the de facto standard for embedded databases, but a row store with B-trees and an executor built for transactions. The DuckDB authors put it bluntly in their 2019 paper: SQLite's performance on analytical workloads is "very poor"<sup class="cite"><a href="#ref-9">[9]</a></sup>.
- **MonetDBLite**: the pioneer of putting a columnar analytical database inside the process, and proof that people wanted "embedded analytics". But it had global state, so only one database per process, and a corrupted database file or running out of memory would take the whole host program down with it<sup class="cite"><a href="#ref-10">[10]</a></sup>.
- **pandas**: the default tool of data science, but by its own author's rule of thumb you need 5 to 10 times as much RAM as the dataset; no query planning, eager evaluation, and limited multicore algorithms for large datasets<sup class="cite"><a href="#ref-11">[11]</a></sup>.
- **Presto, Spark**: they really could run big queries, but they were built for clusters: the JVM, a coordinator, the deployment cost. Using them to analyze one Parquet file on a laptop was using a sledgehammer to crack a nut<sup class="cite"><a href="#ref-12">[12]</a></sup>.
- **Arrow DataFusion**: the right direction, but when it was donated to Apache in 2019, the official description was that its capabilities were "limited"<sup class="cite"><a href="#ref-13">[13]</a></sup>.
- **ClickHouse**: astonishingly fast at single-table scans and aggregations, open-sourced in 2016<sup class="cite"><a href="#ref-14">[14]</a></sup>; but it was a server system, and back then it had one weakness it could not get around: joins.

### ClickHouse's joins

In the 2020 documentation, ClickHouse described its joins like this<sup class="cite"><a href="#ref-15">[15]</a></sup>:

- Hash join by default, **building the entire right-hand table into an in-memory hash table**. If the right table does not fit, the query runs out of memory.
- **No optimization of join order**: the join (looking up the right table) runs first, then the WHERE filter and the aggregation. Whichever side you write a table on is the side it executes on.
- In a distributed setting, a normal JOIN makes every server build the right table again by itself; `GLOBAL JOIN` computes the right table on the initiating node and broadcasts it to all nodes. The docs themselves warn you to "be careful when using GLOBAL".

Catching up took years. 19.15 in 2019 introduced an experimental partial merge join, and only 19.16 could flush parts of the right table to disk when memory ran short<sup class="cite"><a href="#ref-16">[16]</a></sup>. A grace hash join not bounded by memory arrived in 22.12, and the changelog at the time said it was "still in development" and "queries are not efficient yet"<sup class="cite"><a href="#ref-17">[17]</a></sup>. Automatically swapping the build side of a two-table join came in 24.12, multi-table join reordering in 25.9, and column statistics still had to be created by hand<sup class="cite"><a href="#ref-18">[18]</a></sup>. Only in 26.4, in 2026, are statistics created automatically by default, so that statistics-based join reordering finally works out of the box<sup class="cite"><a href="#ref-19">[19]</a></sup>.

This is not to mock ClickHouse. It chose an extreme direction (wide tables, single-table scans, pre-aggregation) and became the best in that direction. But for "casually running a complex analytical SQL query on one machine", every option in the open-source world of 2019 was missing a leg: it could not be embedded in a process, or could not do analytics, or could not do joins, or fell over as soon as memory got tight.

<PrologueTimelineWidget>

Figure 1: the same decade. Top: milestones in DuckDB's execution engine. Bottom: ClickHouse catching up on joins, from "the whole right table in memory" to "statistics created automatically, joins reordered by default", ten years later. Dates from the respective release notes (see references).

</PrologueTimelineWidget>

That is exactly the gap DuckDB filled.

## 2. DuckDB Scales: the other half of the same judgment

Scales is the DuckDB team's answer to "what about the small fraction of queries that one machine cannot handle"<sup class="cite"><a href="#ref-7">[7]</a></sup>. Its design is restrained:

- The coordinator cuts the optimized logical plan into stages. Each task is a self-contained SQL query over a set of input files, which a worker runs locally with single-node, multithreaded DuckDB.
- All data exchange between stages **goes through shared object storage** (S3 Express One Zone in the benchmarks). For an aggregation, each worker first aggregates partially and writes its results into buckets by a hash of the grouping key; the next stage does the final aggregation bucket by bucket. **Workers never talk to each other directly.**
- Fault tolerance comes from tasks being idempotent, executed at least once, with the first commit winning.
- So that small queries do not lose out, it **runs the whole query on a single-node DuckDB next to the coordinator at the same time**, starts the distributed plan only a few seconds later, and uses whichever finishes first. The team says explicitly that every query has a few hundred milliseconds of fixed overhead, which is why small queries stay on one machine.
- The official numbers at TPC-H SF100,000 (100 TB): Q1 takes 37.5 s, 21.1 s and 11.1 s on 64, 128 and 256 workers, about 84% scaling efficiency at 256 nodes.

It is a very "DuckDB" design: treat the single-node engine as a building block, keep the distributed layer as thin as possible, and exchange data in the dumbest and most reliable way available, by writing files. Its target customer is clear: 100 TB and up, the long-tail p99 queries.

We agree with the first half of this judgment: **the vast majority of queries should run to completion on one machine, in one process, and should pay nothing for distribution**. Where we part ways with Scales is the second half: when one machine really is not enough, how data should flow between machines, and how memory should be managed.

## 3. The gap between the two halves

DuckDB took the single machine as far as it goes, and Scales covers the long tail above 100 TB. But between those two points is a large territory nobody stands on, and it is exactly where most of the queries we run into every day fall:

- **The data is no longer local.** Most analytical data today sits in object storage, as Parquet or Iceberg. When a single-node engine reads it, the bottleneck is often not the CPU but whether it can saturate the object store's bandwidth.
- **"Doesn't fit" and "can't compute it fast enough" are two different problems.** When data does not fit in memory, the cheapest fix is to spill on the same machine; only when one machine truly cannot compute it fast enough do you need more machines. Pushing both problems onto "go distributed" is too expensive; pushing both onto "add memory" is not realistic.
- **Distributed should not be a different system.** Moving from a single-node database to a warehouse today usually means a different SQL dialect, different operations, and different ways of breaking.
- **The engine is a black box.** When a query is slow, usually all we can see is one total duration.

So this post is not going to describe what we have already built. That is for the later posts, with code and data. What this post is about is: if these gaps were filled, what would using it feel like?

## 4. Imagine an afternoon

Imagine an analyst, on a Tuesday afternoon.

They open a terminal on their laptop and write a five-table join with an aggregation against a 2 TB Iceberg table in object storage. No import, no cluster. The engine first takes a look at the data: most partitions will be filtered out, and only a few dozen GB actually need to be read, so it just runs on the laptop. While the scan waits on the network, the CPU does not sit idle; prefetching keeps the bandwidth full.

The build side of a join turns out bigger than expected, and memory runs out. There is no error, and no OOM takes the process down: the query just **gets a bit slower**. First it shrinks the chunks it processes at a time, then it hands partial results downstream early, and only at the end does it start spilling to local disk. In the progress view they see one join turn orange, with a note next to it: "spilling, about 40 s more".

The next day, the same SQL needs to run over a whole year of data. They change nothing and simply submit it to the team's service. This time the engine decides one machine cannot compute it fast enough, so it moves the plan onto twenty machines. It shuffles only where data really has to change machines, and machines agree on "how much can you still take" before sending data, so none of them gets overwhelmed. The query finishes in a tenth of the previous day's time, and the result matches to the last row.

Afterwards they open the query's "heart monitor": which operator, which core, which second was working, and which second was waiting. There is a two-second flatline where the tail of one large file is being read by a single core. That is a lead for the next optimization, not a mystery.

At no point in this afternoon do they have to answer "should this query run in a single-node database or in a warehouse?"

<PrologueScaleWidget>

Figure 2: illustrative, not measured. The numbers come from a toy model (2 GB/s per node, 64 GB of memory per machine) and only show the shape: as data grows, the same query should shift gears smoothly instead of hitting a wall at some point, or paying a distributed fixed cost from the start.

</PrologueScaleWidget>

## 5. Four questions that stand between us and that afternoon

Each part of that afternoon corresponds to a question we have not fully answered yet.

**1. Can single-node and distributed execution be one and the same model?**
Our bet: on one machine, no partitioning at all and no distributed cost of any kind, with morsel-driven scheduling keeping every core busy<sup class="cite"><a href="#ref-20">[20]</a></sup>; shuffles appear only when data really has to leave the machine. If this works, the line between "single-node database" and "distributed engine" disappears. If it does not, the trouble will most likely be at the boundary between the two modes: whether a query's performance falls off a cliff as it crosses that line.

> **Cautionary example.** Run Spark as `local[*]` on a laptop and it still goes through the whole cluster machinery: at every stage boundary it writes shuffle data as a large number of intermediate files on local disk<sup class="cite"><a href="#ref-21">[21]</a></sup>. The number of shuffle partitions defaults to a fixed 200 whether the data is 1 MB or 1 TB, and getting it right meant trial and error, one job at a time. AQE, which coalesces partitions based on the actual data size, only appeared with 3.0 in 2020, switched off by default, and was turned on by default in 3.2 in 2021<sup class="cite"><a href="#ref-22">[22]</a></sup>. Presto went to the other extreme: all in memory, fully pipelined, every stage scheduled at once, and genuinely fast. The price was no fault tolerance. In 2019 a user complained in an issue that when one of 100 workers was preempted, every query running at the time failed and had to be rerun from scratch<sup class="cite"><a href="#ref-23">[23]</a></sup>. In 2022 Trino added fault-tolerant execution: exchange data between stages is first written to S3, at the cost of slower short interactive queries, and it can only be turned on for the whole cluster<sup class="cite"><a href="#ref-24">[24]</a></sup>. The pendulum swung from "everything in memory" to "everything through object storage", and at both ends the user has to pick.

**2. Can a memory limit be a promise rather than a cliff?**
We want going over the memory limit to mean "gradually slower", not "fails immediately": each step cheaper than the next, with an error only as the very last step. The hard part is that every stateful operator has to give way under pressure, and giving way must never deadlock the system. In today's databases, OOM is still one of the most common reasons a query never finishes. If this works, how many queries never needed more machines in the first place?

> **Cautionary example.** Early Presto did not spill: go over the per-node or cluster memory limit and the query simply failed. The spilling added later is now labelled "legacy functionality" in Trino's documentation, which recommends the fault-tolerant execution above instead<sup class="cite"><a href="#ref-25">[25]</a></sup>. Spark, for its part, splits memory into several ledgers that cannot see each other: the JVM heap is divided into execution and storage, and off-heap there is a separate `memoryOverhead`, by default only 10% of executor memory, minimum 384 MiB<sup class="cite"><a href="#ref-26">[26]</a></sup>. Which one overflows decides how things end: on the heap it is an OOM, off the heap the resource manager kills the whole container. "Container killed by YARN for exceeding memory limits" is probably the single most familiar log line among big-data engineers.

**3. Can object storage be as fast as a local disk?**
If reading an Iceberg table in object storage were about as fast as reading files on a local SSD, the "import first, analyze later" step could go away. We think this is largely a scheduling problem: the data should already be on its way before the CPU needs it. The next post in the series is about exactly this.

> **Cautionary example 1: CSV lakes and JSON lakes.** "Dump the data into the lake and deal with it later", and what gets dumped is usually CSV and JSON. CSV does not even have a formal specification: RFC 4180 admits right at the start that the format "has never been formally documented", and every tool has its own delimiters, quoting, line endings and encodings<sup class="cite"><a href="#ref-27">[27]</a></sup>. Quoted newlines inside fields also make "split by line and parse in parallel" unsafe. No types, no statistics, no way to read just one column: every query parses every byte all over again. Spark reads CSV without type inference by default, so every column is a string; if you want types inferred, it has to scan the data one more time<sup class="cite"><a href="#ref-28">[28]</a></sup>. JSON is a bit better and has nesting, but every row repeats every field name, and numeric precision is up to the parser: RFC 8259 warns that integers beyond the range of IEEE doubles are not guaranteed to interoperate between implementations<sup class="cite"><a href="#ref-29">[29]</a></sup>. When Spark reads JSON, by default it scans all of the data to infer a schema<sup class="cite"><a href="#ref-30">[30]</a></sup>, and rows whose types do not match end up in a column called `_corrupt_record`. The "lake" ends up a swamp.
>
> **Cautionary example 2: Parquet.** Parquet was the right correction to the CSV lake: columnar, typed, with statistics. But it was born in the HDFS era of 2013, and many of its decisions carry the marks of that time. The metadata sits at the end of the file: to read a file, you first read the last 8 bytes to get the footer length, then read the footer, and only then read data<sup class="cite"><a href="#ref-31">[31]</a></sup>. On a local disk that is one extra seek; on object storage it is one extra round trip. The footer is Thrift-encoded and holds the metadata of every column in every row group, so even reading one column means decoding the whole footer, and the wider the table, the worse it gets. Page-level min/max statistics originally lived in each data page's header, interleaved with the data. The format's own documentation admits this meant a reader "had to access all pages in a column" to decide which pages to skip; a separately stored page index was added later, and it is optional<sup class="cite"><a href="#ref-32">[32]</a></sup>. A paper that systematically evaluated Parquet and ORC recommends, among other things, dictionary encoding by default, integer encodings that favor decoding speed over compression ratio, and making block compression optional<sup class="cite"><a href="#ref-33">[33]</a></sup>: none of which today's default implementations do.
>
> **Cautionary example 3: MergeTree fixed half of it.** It is hard to say ClickHouse's MergeTree was not inspired by Vertica (C-Store): data is stored by sort key, writes land as small sorted parts, and a background process keeps merging them into larger ones, which is very nearly Vertica's ROS plus the Tuple Mover. ClickHouse's own paper calls this the LSM-tree idea<sup class="cite"><a href="#ref-34">[34]</a></sup>. It fills in what Parquet lacks: one granule every 8,192 rows, and a sparse primary index plus mark files that let you jump straight to a granule<sup class="cite"><a href="#ref-35">[35]</a></sup>; small writes do not require rewriting a whole file either. But it brings new problems. Every INSERT creates a new part; write too often and merges cannot keep up, and you hit "Too many parts". The official advice is at most about one insert per second, either batching on the client or turning on asynchronous inserts<sup class="cite"><a href="#ref-36">[36]</a></sup>. Deduplication and updates are "eventual": ReplacingMergeTree only deduplicates during merges, and when a merge happens is not deterministic, so getting exact results requires `FINAL`<sup class="cite"><a href="#ref-37">[37]</a></sup>. Mutations such as `ALTER UPDATE/DELETE` rewrite whole parts. And most fundamentally: it is ClickHouse's own format, and no other engine can read it. Parquet, at least, is open.
>
> A format that is open, object-storage friendly, precisely skippable, and able to absorb small writes, all at once: nobody has built it yet.

<PrologueFormatsWidget>

Figure 3: our own assessment of common data formats; the reasoning and sources are in the text. The last row is the format we want and nobody has built yet.

</PrologueFormatsWidget>

**4. Can the engine be transparent?**
When a query is slow, we want to be able to see it like a heart monitor: which operator, which core, which second. If every "it got faster" can be proven and every "it got slower" can be pinpointed, performance tuning no longer runs on experience and guesswork.

> **Cautionary example.** With engines on the JVM, even the authors often cannot say why something is slow. Databricks is candid about it in the Photon paper: the old JVM-based engine had hit a performance ceiling, and once internal JIT limits such as method size triggered an optimization bailout, performance fell off a cliff; after moving to C++, with memory fully under their own control, performance also became easier to explain<sup class="cite"><a href="#ref-38">[38]</a></sup>. Meta took the same road, writing Velox in C++ to replace Presto's Java workers<sup class="cite"><a href="#ref-39">[39]</a></sup>. The two largest users of JVM engines both ended up putting a native engine underneath the JVM.

## 6. What we do not know yet

Being clear about what is unsolved matters more than being clear about what is done:

- **How big is the middle ground?** We are betting that "a few hundred GB to a few TB, a few to a few dozen machines" is a large and real need. Big Data is Dead tells us most data is small, and Scales tells us the largest part deserves special treatment; how thick the middle really is, we need real users to tell us.
- **Can one model avoid losing at both ends?** Every bit of DuckDB's single-node performance took eight years of polishing; Scales bought the most reliable fault tolerance at extreme scale with the simplest possible approach. Not losing at either end is a very high bar, and it may be the wrong goal.
- **Does transparency have a cost?** Recording a "heart monitor" for every query is not free. It only makes sense if the overhead is low enough to leave on by default.

## 7. If we pull it off

Big Data is Dead was right: most data fits on one machine, and most queries should not pay for distribution. DuckDB spent eight years proving how good a single-node engine can be, and Scales is their answer for the small remainder.

We want to put both halves into one engine. If we pull it off, users may never again have to work out "how big is my data" before deciding which system to use. They will just write SQL.

Whether we have pulled it off, it is too early to say. The posts that follow will answer with data, one at a time: how prefetching keeps scans over object storage fed, how to tell whether an optimization really made things faster, how to give a query a heart monitor, and how cardinality estimates came down from 1000× errors.

And we will keep it open source.

---

## References

<ol class="blog-refs">
<li id="ref-1">duckdb/duckdb v0.1.0 "0.1.0 Preview Release"(2019-06-27); <code>src/include/execution/physical_operator.hpp</code>："The execution model is a pull-based execution model. GetChunk is called on…" <a href="https://github.com/duckdb/duckdb/releases/tag/v0.1.0" target="_blank" rel="noopener noreferrer">https://github.com/duckdb/duckdb/releases/tag/v0.1.0</a></li>
<li id="ref-2">duckdb/duckdb #1583 "Move to push-based execution model" (2021-04-08) and PR #2393 (merged 2021-10-10, released in 0.3.1, 2021-11-16). <a href="https://github.com/duckdb/duckdb/pull/2393" target="_blank" rel="noopener noreferrer">https://github.com/duckdb/duckdb/pull/2393</a></li>
<li id="ref-3">L. Kuiper. "Fastest Table Sort in the West – Redesigning DuckDB's Sort." DuckDB blog, 2021-08-27. <a href="https://duckdb.org/2021/08/27/external-sorting" target="_blank" rel="noopener noreferrer">https://duckdb.org/2021/08/27/external-sorting</a></li>
<li id="ref-4">"Announcing DuckDB 0.6.0." DuckDB blog, 2022-11-14(out-of-core hash join). <a href="https://duckdb.org/2022/11/14/announcing-duckdb-060" target="_blank" rel="noopener noreferrer">https://duckdb.org/2022/11/14/announcing-duckdb-060</a></li>
<li id="ref-5">L. Kuiper. "No Memory? No Problem. External Aggregation in DuckDB." DuckDB blog, 2024-03-29. <a href="https://duckdb.org/2024/03/29/external-aggregation" target="_blank" rel="noopener noreferrer">https://duckdb.org/2024/03/29/external-aggregation</a></li>
<li id="ref-6">"DuckLabs to Join AWS, Projects to Remain Open Source." DuckDB blog, 2026-08-26. <a href="https://duckdb.org/2026/08/26/ducklabs-to-join-aws" target="_blank" rel="noopener noreferrer">https://duckdb.org/2026/08/26/ducklabs-to-join-aws</a></li>
<li id="ref-7">"DuckDB Scales and DuckDB in Amazon Athena." DuckDB blog, 2026-12-01. <a href="https://duckdb.org/2026/12/01/duckdb-scales" target="_blank" rel="noopener noreferrer">https://duckdb.org/2026/12/01/duckdb-scales</a>; DuckLabs press release <a href="https://ducklabs.com/press/ducklabs-introduces-duckdb-scales/" target="_blank" rel="noopener noreferrer">https://ducklabs.com/press/ducklabs-introduces-duckdb-scales/</a></li>
<li id="ref-8">J. Tigani. "Big Data is Dead." MotherDuck blog, 2023-02-07. <a href="https://motherduck.com/blog/big-data-is-dead/" target="_blank" rel="noopener noreferrer">https://motherduck.com/blog/big-data-is-dead/</a></li>
<li id="ref-9">M. Raasveldt, H. Mühleisen. "DuckDB: an Embeddable Analytical Database." SIGMOD 2019 (demo), pp. 1981–1984. doi:10.1145/3299869.3320212</li>
<li id="ref-10">M. Raasveldt, H. Mühleisen. "MonetDBLite: An Embedded Analytical Database." arXiv:1805.08520, 2018.</li>
<li id="ref-11">W. McKinney. "Apache Arrow and the '10 Things I Hate About pandas'." 2017-09-21. <a href="https://wesmckinney.com/blog/apache-arrow-pandas-internals/" target="_blank" rel="noopener noreferrer">https://wesmckinney.com/blog/apache-arrow-pandas-internals/</a></li>
<li id="ref-12">"Presto: Interacting with petabytes of data at Facebook." Facebook Engineering, 2013-11-06.</li>
<li id="ref-13">A. Grove. "DataFusion: A Rust-native Query Engine for Apache Arrow." Apache Arrow blog, 2019-02-04. <a href="https://arrow.apache.org/blog/2019/02/04/datafusion-donation/" target="_blank" rel="noopener noreferrer">https://arrow.apache.org/blog/2019/02/04/datafusion-donation/</a></li>
<li id="ref-14">"Yandex open-sources ClickHouse." 2016-06-15. <a href="https://clickhouse.com/blog/yandex-opensources-click-house" target="_blank" rel="noopener noreferrer">https://clickhouse.com/blog/yandex-opensources-click-house</a></li>
<li id="ref-15">ClickHouse docs, "JOIN Clause", v20.8. <a href="https://github.com/ClickHouse/ClickHouse/blob/v20.8.2.3-stable/docs/en/sql-reference/statements/select/join.md" target="_blank" rel="noopener noreferrer">https://github.com/ClickHouse/ClickHouse/blob/v20.8.2.3-stable/docs/en/sql-reference/statements/select/join.md</a></li>
<li id="ref-16">ClickHouse 2019 changelog (19.15.2.2 partial merge join; 19.16.2.2 right table spills to disk). <a href="https://clickhouse.com/docs/resources/changelogs/oss/2019" target="_blank" rel="noopener noreferrer">https://clickhouse.com/docs/resources/changelogs/oss/2019</a></li>
<li id="ref-17">"ClickHouse Release 22.12." 2022-12-19; 2022 changelog (note on PR #38191). <a href="https://clickhouse.com/blog/clickhouse-release-22-12" target="_blank" rel="noopener noreferrer">https://clickhouse.com/blog/clickhouse-release-22-12</a></li>
<li id="ref-18">"ClickHouse Release 25.9." 2025-10-01 (24.12 two-table reordering; 25.9 global join reordering). <a href="https://clickhouse.com/blog/clickhouse-release-25-09" target="_blank" rel="noopener noreferrer">https://clickhouse.com/blog/clickhouse-release-25-09</a></li>
<li id="ref-19">"How ClickHouse became fast at joins." 2026-06-04 (26.4 automatic statistics). <a href="https://clickhouse.com/blog/clickhouse-fast-joins" target="_blank" rel="noopener noreferrer">https://clickhouse.com/blog/clickhouse-fast-joins</a></li>
<li id="ref-20">V. Leis, P. Boncz, A. Kemper, T. Neumann. "Morsel-Driven Parallelism: A NUMA-Aware Query Evaluation Framework for the Many-Core Age." SIGMOD 2014, pp. 743–754. doi:10.1145/2588555.2610507</li>
<li id="ref-21">Apache Spark, "RDD Programming Guide — Shuffle operations" ("Shuffle also generates a large number of intermediate files on disk"); <code>spark.sql.shuffle.partitions</code> defaults to 200, see "Performance Tuning". <a href="https://spark.apache.org/docs/latest/rdd-programming-guide.html#shuffle-operations" target="_blank" rel="noopener noreferrer">https://spark.apache.org/docs/latest/rdd-programming-guide.html#shuffle-operations</a></li>
<li id="ref-22">SPARK-33679 "Enable spark.sql.adaptive.enabled true by default" (Spark 3.2.0, 2021-10); AQE first shipped in Spark 3.0 (2020-06, off by default). <a href="https://issues.apache.org/jira/browse/SPARK-33679" target="_blank" rel="noopener noreferrer">https://issues.apache.org/jira/browse/SPARK-33679</a></li>
<li id="ref-23">prestosql/presto issue #455 "Fault tolerance for long running queries" (2019). <a href="https://github.com/trinodb/trino/issues/455" target="_blank" rel="noopener noreferrer">https://github.com/trinodb/trino/issues/455</a>; see also R. Sethi et al. "Presto: SQL on Everything." ICDE 2019.</li>
<li id="ref-24">"Project Tardigrade delivers ETL at Trino speeds to early users." Trino blog, 2022-05-05; "Fault-tolerant execution", Trino docs. <a href="https://trino.io/blog/2022/05/05/tardigrade-launch" target="_blank" rel="noopener noreferrer">https://trino.io/blog/2022/05/05/tardigrade-launch</a></li>
<li id="ref-25">Trino docs, "Spill to disk" ("legacy functionality"; recommends fault-tolerant execution instead). <a href="https://trino.io/docs/current/admin/spill.html" target="_blank" rel="noopener noreferrer">https://trino.io/docs/current/admin/spill.html</a></li>
<li id="ref-26">Apache Spark, "Configuration" (<code>spark.executor.memoryOverhead</code>: executorMemory × 0.10, minimum 384 MiB). <a href="https://spark.apache.org/docs/latest/configuration.html" target="_blank" rel="noopener noreferrer">https://spark.apache.org/docs/latest/configuration.html</a></li>
<li id="ref-27">Y. Shafranovich. "Common Format and MIME Type for Comma-Separated Values (CSV) Files." RFC 4180, 2005("…has never been formally documented"). <a href="https://www.rfc-editor.org/rfc/rfc4180" target="_blank" rel="noopener noreferrer">https://www.rfc-editor.org/rfc/rfc4180</a></li>
<li id="ref-28">Apache Spark, "CSV Files" (<code>inferSchema</code> defaults to false; enabling it requires one extra pass over the data). <a href="https://spark.apache.org/docs/latest/sql-data-sources-csv.html" target="_blank" rel="noopener noreferrer">https://spark.apache.org/docs/latest/sql-data-sources-csv.html</a></li>
<li id="ref-29">T. Bray. "The JavaScript Object Notation (JSON) Data Interchange Format." RFC 8259, 2017, §6 Numbers. <a href="https://www.rfc-editor.org/rfc/rfc8259#section-6" target="_blank" rel="noopener noreferrer">https://www.rfc-editor.org/rfc/rfc8259#section-6</a></li>
<li id="ref-30">Apache Spark, "JSON Files" (<code>samplingRatio</code> defaults to 1.0; <code>columnNameOfCorruptRecord</code> defaults to <code>_corrupt_record</code>). <a href="https://spark.apache.org/docs/latest/sql-data-sources-json.html" target="_blank" rel="noopener noreferrer">https://spark.apache.org/docs/latest/sql-data-sources-json.html</a></li>
<li id="ref-31">Apache Parquet, "File Format" (footer at the end of the file: 4-byte footer length + magic "PAR1"). <a href="https://parquet.apache.org/docs/file-format/" target="_blank" rel="noopener noreferrer">https://parquet.apache.org/docs/file-format/</a></li>
<li id="ref-32">Apache Parquet, "Parquet Page Index: Layout to Support Page Skipping"("the reader had to access all pages in a column"). <a href="https://github.com/apache/parquet-format/blob/master/PageIndex.md" target="_blank" rel="noopener noreferrer">https://github.com/apache/parquet-format/blob/master/PageIndex.md</a></li>
<li id="ref-33">X. Zeng, Y. Hui, J. Shen, A. Pavlo, W. McKinney, H. Zhang. "An Empirical Evaluation of Columnar Storage Formats." PVLDB 17(2): 148–161, 2023. <a href="https://www.vldb.org/pvldb/vol17/p148-zeng.pdf" target="_blank" rel="noopener noreferrer">https://www.vldb.org/pvldb/vol17/p148-zeng.pdf</a></li>
<li id="ref-34">R. Schulze et al. "ClickHouse — Lightning Fast Analytics for Everyone." PVLDB 17(12), 2024. <a href="https://vldb.org/pvldb/vol17/p3731-schulze.pdf" target="_blank" rel="noopener noreferrer">https://vldb.org/pvldb/vol17/p3731-schulze.pdf</a>; for Vertica's Tuple Mover see A. Lamb et al. "The Vertica Analytic Database: C-Store 7 Years Later." PVLDB 5(12), 2012.</li>
<li id="ref-35">ClickHouse <code>src/Storages/MergeTree/MergeTreeSettings.cpp</code>(<code>index_granularity</code> 8192; <code>parts_to_throw_insert</code> 3000).</li>
<li id="ref-36">ClickHouse Knowledge Base, "Too many parts". <a href="https://clickhouse.com/docs/knowledgebase/exception-too-many-parts" target="_blank" rel="noopener noreferrer">https://clickhouse.com/docs/knowledgebase/exception-too-many-parts</a></li>
<li id="ref-37">ClickHouse docs, "ReplacingMergeTree". <a href="https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree" target="_blank" rel="noopener noreferrer">https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree</a></li>
<li id="ref-38">A. Behm et al. "Photon: A Fast Query Engine for Lakehouse Systems." SIGMOD 2022. doi:10.1145/3514221.3526054</li>
<li id="ref-39">P. Pedreira et al. "Velox: Meta's Unified Execution Engine." PVLDB 15(12), 2022.</li>
</ol>
