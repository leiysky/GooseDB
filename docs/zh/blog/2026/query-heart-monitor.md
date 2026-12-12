---
title: "给查询装上心电图"
date: 2026-12-07
order: 3
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "11 分钟阅读"
tags: [execution, engineering, performance]
summary: "EXPLAIN ANALYZE 只给出总面积，看不到执行过程中的脉搏：累计计数器采样格式的设计、采样开销实测，以及在真实 TPC-H Q1/Q9 trace 里顺手抓到一个单线程 bug。"
translation: /blog/2026/query-heart-monitor
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "怎么判定真的变快了"
  link: /zh/blog/2026/benchmark-faster
next:
  text: "join order 里烦人的基数估算"
  link: /zh/blog/2026/cardinality-estimation
---

有一天我们冒出一个小 thought：能不能把数据在计算过程中的流向和流量画出来？哪个算子在什么时间点流过了多少数据，内存里又攒了多少。

我们的第一反应是，这不就是 `EXPLAIN ANALYZE` 嘛。Q9 有 15 个算子，每条边上的行数和字节数我们都能对到个位，严格守恒，一个字节都不差。后来真把 trace 画出来才发现，`EXPLAIN ANALYZE` 给你的是面积，不是心电图。今天就来聊一聊这张“心电图”：采样格式是怎么定的，为什么要存累计值，采样本身花了多少钱，以及 TPC-H Q1 和 Q9 两张真实 trace 里，教科书和现实对不上的那几处。

## EXPLAIN ANALYZE 只给你面积

先把理论摆出来。观察一条查询，教科书给了两件武器：执行前有 cost model 估，执行后有 `EXPLAIN ANALYZE` 量。两者给出的都是总量，每个算子吐了多少行、多少字节、花了多久。

换成数学的说法，如果把某条边上的流量记成 r(t)，`EXPLAIN ANALYZE` 报的是 ∫r(t)dt，也就是整条查询时间上的积分。积分是好东西，守恒检查全靠它，但它把形状丢了。一条中间心跳停了 3 秒的查询，和一条匀速跑完的查询，积分可以一模一样（剧透：我们在开发机上跑的 Q9 就是前者）。

所以我们要的是 r(t) 本身，也就是按时间去采样。

## goose-flow-v0 长啥样

格式很朴素，就是一份 JSONL，每 100 ms 采一帧：

- 第一行是 header：`format`、`synthetic`、`query_hash`（FNV-1a 摘要，不存 SQL 原文）、`commit`、`sample_ms`、`workers`，以及整份 plan（节点、children、所属 pipeline）
- 算子行：每个“算子 × worker”一行，记累计的 `rows_in / rows_out / bytes_in / bytes_out`
- worker 行（`op: null`）：`mem_bytes`、`disk_bytes`、`s3_bytes_read`、`cpu_busy`，外加可选的 `prefetch_bytes`

```json
{"t_ms":3805,"worker":"w0","op":"n9","kind":"HashJoin(lineitem)",
 "rows_in":34557354,"rows_out":14301537,"bytes_in":2444111436,"bytes_out":1274049199}
```

默认是关着的，`GOOSE_FLOW_SAMPLE_MS` 和 `GOOSE_FLOW_SAMPLE_OUT` 两个环境变量都设了才会开。只设了前一个，就打一行 warn 然后不采，免得随手一设，当前目录里就多出一堆文件。

有个口径要先说清楚：`mem_bytes` 是查询 MemoryPool 的预留量，我们叫它 pool reserved，包括哈希表、聚合状态、排序 / exchange / spill 的缓冲，但不含流式扫描的解码缓冲，更不是进程 RSS。待会儿 Q1 解码了 56.8 GB，pool reserved 峰值却只有 3.05 MB，原因就在这里。

剩下两个设计选择值得单独拿出来说：计数器只存累计值，速率由前端拿相邻两帧相减；两帧间隔超过 1.5 × `sample_ms`，就当成断档，画成斜线纹理，绝不插值。

## 为什么只存累计值？

回想一下 Nyquist–Shannon 采样定理<sup class="cite"><a href="#ref-1">[1]</a></sup>：100 ms 采一次，采样频率是 10 Hz，能无失真还原的信号最高只到 5 Hz。可算子吐数据是一批一批的，r(t) 在毫秒级上就是一串方波，频率远高于 5 Hz。如果每一帧直接去读“此刻的速率”（也就是 gauge），等于拿 10 Hz 去采一个高频信号，结果就是 aliasing：可能稳稳地读到 0，也可能读到平均值的十几倍。

累计计数器相减就不一样了。(C(t₂) − C(t₁)) / (t₂ − t₁) 是 r(t) 在这个窗口上的精确平均，信号处理里管这个叫 boxcar 滤波，先低通、再采样，正好就是 anti-aliasing 该做的事。它丢掉的只是 100 ms 以内的细节，**窗口平均是精确的，字节一个不丢。**

丢帧的时候差别更明显。gauge 缺了一个点，只能拿两边插值去猜；计数器等下一帧一减，这 200 ms 一共流过多少照样精确。即便如此我们也不插值，而是画成斜线，老老实实告诉读者这里两帧隔了多久，至于中间是怎么分布的，我们不知道。

<HeartCounterWidget>

图 1　示意，数据是合成的：一个算子每隔一段时间吐一批，每批持续 20 ms，平均 1 GB/s（虚线）。灰色是真实速率，橙色是每 100 ms 读一次瞬时速率，蓝色台阶是累计计数器相减。默认间隔正好 100 ms，瞬时采样每次都落在两批之间，于是读到的全是 0。拖一拖间隔，再点一下“漏掉一帧”看看。

</HeartCounterWidget>

## 心电图本身也要钱

物理学家早就提醒过我们，测量会扰动被测的对象，数据库也一样。设计稿上给采样定了一条硬杠：打开 100 ms 采样之后，Q1 和 Q9 的墙钟时间增加不能超过 1%。

第二版在 ECS 上冷读、交替跑 3 对，关着的时候确实零开销（Q1 +0.26%，Q9 −0.51%），打开以后 Q1 是 −0.25%，Q9 却慢了 1.25%（+52.3 ms，CPU +1.65%），3 对里 3 对都慢。我们给自己定的规矩很直接：先找到开销来源，好修的话就修了再合。

原因找到了两处：

- 同一批数据在每条边上被算了两次 `decoded_bytes()`，上游算一次记 `bytes_out`，下游入口再算一次记 `bytes_in`，Q9 有 15 个算子，白算了一倍
- 字符串列算字节时逐行做两次 enum 分发再加一次 `is_null`

修法也很朴素。ParquetScan 为了内存预算本来就算过一次 `decoded_bytes()`，直接把这个数透传给下游；`match` 提到循环外面，走紧循环。第三版 Q9 开启采样的开销变成 +0.01%（+0.34 ms，CPU −0.02%），Q1 是 −0.18%，关闭态和基线持平。**最便宜的测量，是复用已经算过的数。**

## Q1：一根粗管子

先看简单的。Q1 只有 4 个算子，ParquetScan(lineitem) → HashAggregate → Project → Sort，trace 一共 2.30 秒、24 帧（进程墙钟 2.35 秒）。

scan 一共读了 591,599,349 行，压缩后 4.13 GB 的 parquet 解码成了 56.79 GB 的列数据，膨胀了 13.7 倍。全程平均每秒解码 24.7 GB，最快的一个 100 ms 窗口到了 25.1 GB/s，整段扫描 CPU busy 稳在 0.90–0.91。这 56.8 GB 全部流进 HashAggregate，出来只剩 4 行、512 字节。

这时候 pool reserved 的峰值只有 3.05 MB。教科书说 hash aggregation 的内存和分组数成正比，跟输入大小无关，Q1 只有 4 个分组，所以几 MB 是对的（理论和现实难得握手言和一次）。作为对照，同一次运行的进程 RSS 峰值是 315.9 MiB（约 331 MB），差了两个数量级，pool reserved 和 RSS 根本不是一回事。

不过 Q1 也给我们出了一道小题。这份 trace 里有 5 帧，HashAgg 的 `rows_in` 比上游 scan 的 `rows_out` 还大，乍一看是流量凭空多出来了。我们数了一下，三帧正好多 4,096 行，刚好一个 batch；一帧多 8,192 行，两个 batch；还有一帧多 2,381 行，不到一个 batch。

原因是采样线程是一个计数器接一个计数器去读的，同一帧里的数并不是同一时刻的。下游比上游读得晚，这中间又流过去了一两个 batch。分布式系统的老读者会想起 Chandy–Lamport 和一致性快照。好在我们的计数器都是单调的，问题简单得多：按拓扑序先读下游、再读上游，就能保证下游永远不超过上游。目前前端的做法是把单输入算子的瞬时入速截到不超过上游，最后一帧仍然严格守恒。**同一帧里的计数，不是同一时刻的计数。**

## Q9：膨胀、收缩，还有一段平线

Q9 就热闹多了：15 个算子，7 条 pipeline，5 个 hash join，trace 一共 4.13 秒（进程墙钟 4.18 秒）。下面这张图用的是跑分机上冷读的真实 JSONL，43 帧全部内嵌在页面里，没有任何插值或美化。

<HeartQ9ReplayWidget>

图 2　Q9 在跑分机上的真实 trace（SF100，冷读）。边宽按对数刻度画字节流速（10 MB/s 到 10 GB/s，最细有下限），每条边的速率都是上游算子 <code>bytes_out</code> 相邻两帧相减。底部蓝色面积是 pool reserved，橙线是 CPU busy，点击或拖动它就能跳到对应时刻。悬停节点可以看算子 id 和累计输出。

</HeartQ9ReplayWidget>

先说第一个和理论完全吻合的地方。教科书讲 pipeline breaker：hash join 的 build 侧必须完整物化之后，probe 才能开始，所以 plan 会在 breaker 处被切成若干条 pipeline，按依赖顺序执行。Q9 的 probe pipeline 是 partsupp 一路 join 过 part、supplier、lineitem、orders，再经 Project 进 HashAgg，它得等 5 张 hash table 全部建好。trace 上看得清清楚楚：part 在 0.1–0.2 秒，nation 和 supplier 挤在同一帧，lineitem 从 0.2 秒扫到 2.90 秒，orders 在 3.20–3.41 秒，probe 直到 3.61 秒才开始，4.13 秒结束。4.13 秒里，真正“流”起来的只有最后半秒。

顺带一提，part、nation、supplier 这几张小表都在一两帧之内就建完了。按 Nyquist 的说法，比 200 ms 还短的事件，10 Hz 的采样是看不出形状的，它们在图上只会是一个点。

再说膨胀。cost model 估 join 的输出行数，用的是“probe 行数 × 平均匹配数”。TPC-H 的 partsupp 是 SF × 80 万行，lineitem 大约 SF × 600 万行，所以每个 (partkey, suppkey) 平均对应 7.5 行 lineitem。trace 里 probe 侧进 lineitem join 的是 4,351,914 行，出来 32,636,547 行，正好 ×7.50，理论在行数上一点没错。

但字节不是这么算的。同一个 join，字节从 213.6 MB 变成了 2.91 GB，×13.6，因为行数多了 7.5 倍，每一行又拼上了 lineitem 的列，变宽了。图里 3.8 秒那一帧最直观：partsupp 输出 244 MB/s，进 lineitem join 的 probe 是 376 MB/s，出来就是 5.12 GB/s；再 join 完 orders 是 4.89 GB/s，Project 把用不上的列砍掉，剩 2.13 GB/s；最后 HashAgg 把这一切收成 175 行、6.5 KB。cost model 数的是行，可内存带宽按字节收钱，**理论和现实的差距，就藏在每一行有多宽里。**

然后是内存。在 lineitem 扫描的那几秒里，pool reserved 几乎和 lineitem 吐出来的字节同步增长，2.80 秒的时候一个是 2.46 GB，一个是 2.33 GB。lineitem 扫完之后，它一阶一阶地往上跳：2.48 → 3.49 → 4.91 → 7.90 GB（中间短暂回落过一次），3.51 秒到顶，之后稳在 7.30 GB 一直撑到 probe 结束，才一口气归零。扫描结束、计数器都不动、内存却还在涨，看起来就是在建 hash table 本身。

这其实就是 Little's law<sup class="cite"><a href="#ref-2">[2]</a></sup>，L = λW，只是把“请求”换成了“字节”：常驻内存 = 流入速率 × 停留时间。build 侧的数据很早就进来了，却要一直待到最后一行 probe 走完，W 几乎就是查询剩下的全部时间，所以这条曲线只会上台阶，不会下来。hash join 的内存账单，是按住了多久收钱的。

最后是那段平线。它不在上面这张图里，因为我们第一次看到它，是在一台开发机上。那台机器的内存配置不一样，直接数组（direct table）的上限只有 256 MiB，装不下 orders 约 2.4 GB 的 key 跨度，于是 orders 的哈希表退回成了哈希索引。在那份 trace 上，从 8.80 到 11.81 秒，整整 3.01 秒，CPU busy 只有 6%，没有任何一个计数器在动，pool reserved 也纹丝不动地停在 8.85 GB。在 `EXPLAIN ANALYZE` 的积分里，这 3 秒会被平摊进某个算子的耗时，根本看不出来。可在心电图上它非常扎眼，而且 6% 恰好是 1/16：16 个核里只有一个在干活，另外 15 个在等。

有了这个线索就好查了。orders 的哈希表建完、主流水线的 16 个 driver 启动之前，聚合的准备阶段会单线程地问两遍 orders 表：它的 join key 是不是唯一的？在哈希索引上，每一遍都要走完 1.5 亿个条目，外加约 2100 万次冲突链跳转，各花 1.5 秒左右。而两次的答案最后都被扔掉了：Q9 并不按这个 key 分组，orders 也不输出任何字符串列。

到了跑分机上，内存池很大而且有明确的上限，orders 用的是 O(1) 寻址的直接数组，这一步几乎不花时间。上图里 lineitem 在 2.9 秒扫完，到 3.6 秒 probe 开始，中间只隔了 0.7 秒：orders 扫描、建表都在这里，pool reserved 涨到 7.90 GB 再回落到 7.30 GB，CPU busy 没有一帧低于 0.5，离 1/16 远得很；接下来 3.6 到 4.13 秒的 probe 和聚合，CPU busy 稳在 0.94–0.95。整张图里找不到平线。

这件事给我们的教训是：同一条查询，换一种内存配置，就可能把一个 bug 藏得严严实实。修法是把那几个便宜的结构检查（是不是按这个 key 分组、有没有字符串列）挪到前面，只有答案真用得上时才去扫哈希表。修复还在进行中，它保护的不只是 Q9，而是所有 key 又宽又稀、哈希表退回哈希索引的大 join。心电图第一次实战，就抓到了一个真 bug。

## 评审时挨的几刀

回放页前后被 review 了好几轮，有几条我们觉得比代码本身更值得记下来：

- 峰值 KPI 必须是一条有向边。最早写着 “PEAK FLOW 3.98 GB/s”，那是 n12 的输入，比上游 n11 的输出 2.87 GB/s 还大，因为把 build 侧也算了进去。多输入的 join 要把 probe in 和 build in 拆开，probe in 必须等于上游输出
- 字节必须守恒。第一版样本里 n10 的 `bytes_in` 比两个孩子加起来少了 1,200 MB，正好是 1.5 亿行 × 8 B，build 侧是在裁掉键列之后才统计的。改成裁剪前统计后，15 个算子每条边都是 0 字节误差
- 边宽要用对数。2.87 GB/s 和 161 MB/s 用线性刻度画在一段短边上，看起来一样粗；改成对数，再给最细的边设个下限
- mock 数据不能上公开导航，哪怕标了“模拟数据”。读者只会记住数字，记不住标签
- 我们最后得出的结论是：“描述性文字太多了，需要有视觉重心”。于是图上只留一句结论，速率画在边上，KPI 从 4 个砍到 2 个，说明全收进 tooltip。图 2 右上角那行大字，就是这么来的

## 后记

回头看，Q9 里最值得优化的三件事，一个 join 把字节放大 13.6 倍、内存一路爬到 7.90 GB 的台阶、还有开发机上那 3 秒的单线程平线，没有一件能从总量里看出来。教科书没骗人，它只是没说全。**看不见的东西，没法优化。**

采样已经合进了 main，那段单线程平线修复前后的逐线程对比见后续的[《1/16 个核，是谁在跑》](/zh/blog/2026/thread-heat)。下一篇[《join order 里烦人的基数估算》](/zh/blog/2026/cardinality-estimation)先回到执行之前的优化器，看看同一批 Parquet 文件从不同入口读进来时，关联顺序里的基数估算为什么能差出 4,000 倍。

---

## 参考文献

<ol class="blog-refs">
<li id="ref-1">C. E. Shannon. <i>Communication in the Presence of Noise</i>. Proceedings of the IRE 37(1):10–21, 1949.</li>
<li id="ref-2">J. D. C. Little. <i>A Proof for the Queuing Formula: L = λW</i>. Operations Research 9(3):383–387, 1961.</li>
<li id="ref-3">TPC. <i>TPC Benchmark H Standard Specification</i>. <a href="https://www.tpc.org/tpch/">tpc.org/tpch</a></li>
</ol>
<p class="blog-foot">采样数据：<code>goose-flow-v0</code>，commit e99c5c41（main），TPC-H SF100 Q1 / Q9，ECS 跑分机（ecs.i4g.8xlarge，16 个物理核，MemoryMax 96 GiB），冷读（每次运行前 drop_caches=3），<code>GOOSE_FLOW_SAMPLE_MS=100</code>，100 ms 一帧。开发机上的平线数据来自更早的一次运行，只在正文中引用。开销测试：ECS 测试机，采样改动第三版（10ccb91c）对 base 757eb321，冷读，交替 3 对取中位数。</p>
