---
title: "1/16 个核，是谁在跑"
date: 2026-12-08
order: 5
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "5 分钟阅读"
tags: [execution, engineering, performance]
summary: "CPU 总曲线只能告诉你一段时间里只用了 1/16 个核，说不出是谁在忙。flow 回放新加了一张线程 × 时间的热力图，用 TPC-H Q9 修复前后两份真实 trace 看它怎么直接指出那段单线程平线。"
translation: /blog/2026/thread-heat
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "join order 里烦人的基数估算"
  link: /zh/blog/2026/cardinality-estimation
next:
  text: "单机性能 Part 1：SF100 上的 121 道题 vs DuckDB"
  link: /zh/blog/2026/single-node-performance
---

在前面的[《给查询装上心电图》](/zh/blog/2026/query-heart-monitor)里，Q9 的 CPU 曲线上有一段平线：CPU busy 停在 6% 左右，差不多正好是 1/16。16 个核里只有一个在干活。

总曲线能告诉你“有多忙”，但说不出是谁在忙、在替谁忙。那一次我们是读代码、猜，再验证，才把它定位到聚合准备阶段的一次单线程扫描。这次我们想让图直接回答这个问题，于是 flow 回放多了一张逐线程的 CPU 热力图。下面用两份真实 trace，把同一条 Q9 在修复前后各画一遍。

## 一行一个线程

采样器在每一帧的 worker 行里多写一个 `threads` 数组。每个线程一项：线程名、这一帧里的 CPU busy，以及它此刻在替哪个算子干活。CPU busy 的取值是 0 到 1，1 表示占满一个核。`op` 在线程空闲时是 null。

```json
{"t_ms":3831,"op":null,"cpu_busy":0.0623,"threads":[
  {"id":"main","cpu_busy":0.9968,"op":"n12"},
  {"id":"goose-worker-0","cpu_busy":0.0,"op":null}, …]}
```

热力图就是把这些数摊开：

- 行是线程。最上面一行是 `main`，虚线下面是 `goose-worker-0` 到 `goose-worker-15`，标签缩写成 w0 到 w15
- 列是帧，这两份 trace 都是 20 ms 一帧
- 颜色是 CPU busy：灰蓝是空闲，往琥珀、橙、红走，越接近占满一个核
- 两帧间隔超过 1.5 × `sample_ms` 算断档，画成斜线，不插值。这两份 trace 的最大帧间隔是 22 ms 和 23 ms，没有断档

线程上报的 `op` 还会反过来染到 DAG 的算子卡片上。在完整回放里，有线程在跑的算子会变暖，并挂一个“16t”这样的角标，表示此刻有几个线程在替它干活。如果只有 main 一个线程在跑、其余全闲，卡片会单独用琥珀色标出来。

## 修复前：一行热，十六行冷

<ThreadHeatWidget>

图 1　TPC-H Q9（SF100）的两份真实 trace，20 ms 一帧，页面直接读取 <code>/samples/flow/</code> 下的 JSONL，没有任何插值。两份共用一条时间轴，所以“修复后”那条更短。点击或拖动热力图可以选中某个线程和时刻，下方读数显示这个线程在跑的算子，以及此刻有线程在跑的算子和线程数。虚线框是连续 10 帧以上只有 main 在跑的区间，由页面根据数据自动标出。

</ThreadHeatWidget>

先看修复前，也就是 PR #251 合入之前。前 3.8 秒是正常的并行：0.14 到 2.82 秒，每一帧都有 16 行热着，在扫 lineitem；3.35 到 3.81 秒，又是 16 个线程一起在建 orders 的哈希表。

然后从 3,831 ms 到 5,236 ms，一共 71 帧、1,405 ms，画面变成一行热、十六行冷。main 的 CPU busy 在 0.965 到 0.997 之间，中位数 0.997，`op` 一直是 n12 HashAggregate。16 个 goose-worker 在这 71 帧里的 CPU busy 全是 0.0，pool reserved 一直停在 8.85 GB。换回总曲线，这段就是 0.060 到 0.062 的一条平线。

热力图把“1/16”拆成了一句完整的话：main 一个线程，在 HashAggregate 名下，跑满了一个核，其他线程都在等。

要注意 `op` 标的是线程在替哪个算子干活，不是在跑哪个函数。n12 名下的这段活儿，是聚合准备阶段调用 `Lookup::unique_integer_type()`，单线程扫一遍 orders 那张 1.5 亿行的哈希表，检查 join key 是不是唯一。更便宜的结构检查，比如是不是按这个 key 分组，却排在它后面。PR #251 把这次扫描推迟到结构检查通过之后；Q9 过不了结构检查，也就不再扫。

## 修复后：平线没了

切到“修复后”或“上下对比”。同一条 Q9，16 个 worker 在 3,813 ms 建完 orders 的哈希表，下一帧（3,834 ms）就进了 probe，15 个 worker 已经在扫 partsupp。整份 trace 里，只有 main 在跑的帧最多连续 1 帧。

进程墙钟从 5,976.1 ms 降到 4,562.0 ms，少了 1,414 ms（−23.7%），和那段 1,405 ms 的平线差不多一样长。trace 也从 295 帧变成了 224 帧。

## 采样本身花多少

20 ms 一帧、带逐线程数据，在同一台跑分机上，Q9 开采样和不开相比是 −0.07%，开着反而略快一点。也就是说，在这个粒度上测不出采样带来的变慢。

## 录一份自己的 trace

采样默认关闭，两个环境变量都设了才会开：

```sh
GOOSE_FLOW_SAMPLE_MS=20 GOOSE_FLOW_SAMPLE_OUT=q9.flow.jsonl goose sql < q9.sql
```

逐线程数据只在本地执行、而且能读到线程 CPU 时钟的平台上才有（64 位 Linux 和 macOS），否则 `threads` 字段直接省略，热力图也不显示。录好之后打开 [执行流回放](/zh/benchmarks/flow)，把 `.jsonl` 拖到页面上，或者点“加载 .jsonl”。

总曲线告诉你哪里不对，热力图告诉你是谁。这两份 trace 也都在回放页的预置里，可以直接对照着看。

<p class="blog-foot">采样数据：<code>goose-flow-v0</code>，TPC-H SF100 Q9，ECS 跑分机（16 核），memory pool 不设上限，<code>GOOSE_FLOW_SAMPLE_MS=20</code>，每帧带逐线程数据（PR #255）。修复前为 #251 合入之前的代码（e99c5c41），修复后为合入 #251 之后。帧数、时间点、CPU busy 和 pool reserved 都由页面内嵌的两份 JSONL 直接计算；墙钟为同一次运行记录的进程墙钟。采样开销：同一台机器，Q9，20 ms 采样开对关。热力图和算子卡片热度见 PR #262。</p>
