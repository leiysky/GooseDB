---
title: "为什么 prefetch 反而让查询变慢"
date: 2026-12-07
order: 1
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "8 分钟阅读"
tags: [performance, execution, storage]
summary: "一个改了五版后亲手关闭的预读 PR：教科书里稳赚不赔的后台预读，为什么在全量 121 题复测里让 17 道查询变慢，以及它违背了哪些默认前提。"
translation: /blog/2026/prefetch
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "查询引擎的终极形态 in 2026"
  link: /zh/blog/2026/why-we-build-goosedb
next:
  text: "怎么判定真的变快了"
  link: /zh/blog/2026/benchmark-faster
---

这个 PR 我们前后改了五版，最后还是亲手把它关了。最终版里最该受益的 Q01 是一个 2.36 秒的查询，它快了 3.1 毫秒。

按教科书，这个 PR 稳赚不赔：开一个后台线程做 prefetch，趁 CPU 在算的时候把下一块数据提前读进来。这篇聊的是理论和现实之间差的那一截：先把理论说准，再看实测，最后解释现实为什么不听话。剧透：**理论没错，错的是它默认成立的前提。**

## 理论上 prefetch 稳赚不赔

prefetch 说白了就是 double buffering。每块数据读要 T_io、算要 T_cpu，串行是两者相加；提前读下一块，读和算重叠，就只剩较大的那个：

<div class="blog-formula">串行 ≈ T_io + T_cpu　→　prefetch ≈ max(T_io, T_cpu)</div>

只要 T_io ≤ T_cpu，IO 就被完全藏住。但它悄悄默认了两件事：盘还有余量，多读不会让 T_io 变长；而且真有 IO 等待可藏。

再看现实。判定规则：冷读，新旧两版交替跑 3 对取中位数，任何一题慢超过 3% 就算回退。

- v1：Q01 快 5.41%，DS78 快 3.69%，`pread` 调用次数少了 35–50%；但 Q09 慢了 2.00%，CPU 多了 2.83%
- v3：全量 121 题里有 17 道稳定变慢。Q12 慢了 15.01%，CPU 却几乎没动（+0.2%）。限流把 demand read（线程正在等的那次读）也卡在了 8 路，原来可是 16 个线程一起读
- v4：demand read 不再限流，Q09 却慢了 13.75%
- 诊断：把 prefetch 深度设成 0，DS07 照样慢 11.07%，元凶是同一个 PR 里顺手加的“相邻列合并读”；Q09 多出来的 516 ms 才是后台 prefetch 在抢盘抢核
- v5：两处都修了，DS04 还是慢 3.26%，Q01 只快了 3.1 ms。于是关掉，不做 v6 了

五版下来，<strong>没有一版能稳定地让单条查询变快。</strong>上面那两个前提，后来发现一个都不成立。先把盘拆开看看。

## 理论上，SSD 是一台并行机器

测试机挂的是一块本地 NVMe SSD。先看软件这头，NVMe 协议给每个核配了一对环形队列，submission queue (SQ) 和 completion queue (CQ)。驱动把读命令写进 SQ，敲一下 doorbell；盘做完后把结果写进 CQ，再发个中断。某一时刻已提交、还没完成的命令数，就是 QD。

再看盘那头。命令先到 controller，里面的 FTL (Flash Translation Layer) 负责把 LBA 翻译成物理位置。数据散落在若干个 channel 上，每个 channel 挂着几颗 die，每颗 die 又分成几个 plane。按这个并行模型，<strong>单颗 die 读一页其实并不快，SSD 快是因为同时有很多颗 die 在读。</strong>大请求会被拆成很多页，铺到不同的 channel 和 die 上并行完成，QD 越高，同时干活的 die 也越多。

<PrefetchSsdWidget>

图 1　拖动 QD 和块大小，看请求怎么被拆开、铺到各个 die 上。8 channel × 4 die、每页 16 KiB 都只是示意，不是这块盘的真实配置。带宽按下文的 Little's law 估算：QD1 latency 取 fio 在数据区上的实测（中间档位插值），封顶只取实测的带宽上限约 3.1 GB/s。IOPS 上限没有建模，所以小块、高 QD 的数会偏乐观；QD 超过 16 的部分也是外推的。

</PrefetchSsdWidget>

这个模型给了一个可检验的预测：1 MiB 的数据量是 4 KiB 的 256 倍，latency 却远到不了 256 倍。

我们用 fio 验了一下（`O_DIRECT` 绕过 page cache、`libaio`、随机读、单线程 QD1），读的是真正写过 SF100 parquet 数据的区域：8 个文件，一共 27.53 GiB。4 KiB 平均 67.5 µs，1 MiB 平均 378 µs。**数据多了 256 倍，latency 只多了 5.6 倍。**

不过现实先给我们挖了个坑。第一次直接对着裸盘跑，4 KiB 只有 44 µs，而且每一档的平均值都比 p50 低，怎么看都可疑。原因是有些块从来没写过（或者被 trim 过），FTL 查映射表发现没数据，直接回一页全零，根本不碰 NAND。所以测 SSD 一定要读真数据。

<PrefetchLatencyWidget>

图 2　双对数坐标。蓝线是 fio 在数据区上实测的 QD1 平均 latency，虚线是从 4 KiB 按数据量线性外推的结果。悬停或拖动可看每一档的 avg / p50 / p99。

</PrefetchLatencyWidget>

差出来的两个数量级去哪了？说白了是两件事：

- 固定开销：每条命令都要走一遍提交、FTL 查表、die 读页、回传、完成中断。小请求的 latency 几乎全是这部分，和字节数关系不大
- 内部并行：1 MiB 被拆成很多页，由不同 channel 上的 die 同时读，耗时接近“最慢的那一路”，而不是所有页相加

所以单线程 QD1 的带宽随块大小一路涨：4 KiB 只有 0.059 GB/s，1 MiB 就到了 2.60 GB/s，离把盘吃满越来越近。

## 理论上，加 QD 就加带宽

排队论里最朴素的一条定律是 Little's law<sup class="cite"><a href="#ref-1">[1]</a></sup>：系统里平均在排队的请求数 = throughput × 每个请求的平均停留时间。换成磁盘的语言：

<div class="blog-formula">带宽 ≈ QD × block size / latency</div>

照这个式子，盘没满时加 QD 就是多点亮几颗 die，latency 不变，带宽跟着涨。但式子不告诉你天花板在哪：所有 die 都忙起来之后，带宽顶住，能动的只剩 latency。

fio 刚好把这件事演了一遍。512 KiB 块、每个线程 QD1，8 个线程已经是 3.145 GB/s，16 个线程还是 3.145 GB/s，带宽纹丝不动，平均 latency 却从 1.32 ms 涨到了 2.65 ms，正好翻倍。这块盘的上限大约就在 3.1 GB/s。**过了饱和点，多出来的 QD 只会变成排队。**

<PrefetchSaturationWidget>

图 3　左边是带宽，右边是平均 latency（两个图的纵轴各算各的）。8 → 16 线程，带宽持平，latency 翻倍。单线程时 Little's law 的估算比实测略高，因为 fio 的 clat (completion latency) 不包含两次 IO 之间的用户态开销。

</PrefetchSaturationWidget>

顺带记住一个数：4 KiB、QD1 时，一条流每秒只能完成 14,462 次读（0.059 GB/s）。这个数最后还会回来。

## 现实里，两个前提都不成立

有了这把尺子，回头检查 double buffering 的两个前提。我们给 DS75 和 Q01 各量了 block layer 和 `pread64` 的分布，两道题各打破一条。

DS75 打破的是第一条：盘没有余量。16 个 worker 发了 18,390 次 `pread64`，共 2.90 GiB，中位数 108.5 KiB，78% 的字节落在 256 KiB–1 MiB 的大读里。到了 block layer，盘实际读了 4.72 GiB，是用户请求的 1.63 倍，平均请求 134 KiB，平均 await 0.456 ms，按 Little's law 估出来 QD 约 6.6。整题 2.54 秒平均 1.99 GB/s，看着离上限还远，但这里面不全是扫描。按 100 ms 一格采样，21 个有读的窗口里，14 个在 2.5 GB/s 以上，12 个（57%）在 2.8–3.156 GB/s 之间。**扫描中段有将近 0.8 秒（802 → 1,605 ms）一直贴着 3.1 GB/s 的上限**，期间是 3.135–3.156 GB/s、23.2K–23.6K IOPS，平均请求 130–132 KiB，估出来的 QD 在 10.7–11.0。在图 1 里把 QD 拉到 11、块大小拉到 128K，die 早就亮满了。这时再塞后台 prefetch，只会和 demand read 抢同一条队列，T_io 反而变长。v1 早就说了：DS75 用 16 线程单跑时持平，在 4 线程的并发测试里反而快了 8.2%。线程少了，盘才有空。

Q01 打破的是第二条：没有 IO 等待可藏。Q01 是 CPU 密集的，16 个核里约有 14.2 个在忙着解码和聚合。它发了 34,190 次 `pread64`，共 3.86 GiB，中位数 52.6 KiB。关键在 latency：`pread64` 的 p50 只有 19 µs，比 fio 量到的最快一档（4 KiB，平均 67.5 µs）还快得多。碰盘不可能这么快，只有一种解释：**数据已经在 page cache 里了。**

我们走的是普通的 buffered `pread`，不是 fio 那样的 `O_DIRECT`。Linux 的 readahead 启发式很简单：发现一个文件在被顺序读，就异步把后面的页提前读进 page cache，窗口从小开始逐渐变大，上限是 `read_ahead_kb`。Q01 的 block layer 读了 4.09 GiB（只放大了 1.06 倍），平均请求 132.6 KiB，QD 约 2.35。盘不忙，CPU 很忙，T_io 早就被内核藏掉了。我们在用户态重造了一遍轮子，自然只省下 3.1 ms。

<PrefetchTimelineWidget>

图 4　示意时间线（不是实测时长）。蓝色是某个线程正在等的 demand read，橙色是后台 prefetch（窄块标作 pf），灰色是其他线程的读，虚线框是 kernel readahead，空心框是 CPU 计算。

</PrefetchTimelineWidget>

## 理论没错，前提错了

prefetch 的理论没毛病，它只是需要一块有余量的盘和一个闲着等数据的 CPU，我们两样都没有。下次再想加 prefetcher 之前，我们会先验三个前提：

- 盘满了吗：用 Little's law 算一下 QD × block size / latency，再和 fio 测的上限比一比
- CPU 满了吗：如果核都在算，省下来的 IO 等待也没人能用上
- 内核在做 readahead 吗：看 `pread` 的 latency 是不是比盘的最快 latency 还低，低了就是 page cache 在帮你

这三件事每件只要几分钟，我们却花了五版。**先量，再优化**，这句话我们以前也常挂在嘴边，现在大概是真信了。

## 后记：那把 readahead 关掉呢？

还剩一个看似显然的推论：DS75 从盘上读的字节里，有 39% 是 kernel readahead 多读的，用户态根本没要。盘已经满了，少读点字节总该变快吧？带宽模型说是，我们就跑了一下。

把 `read_ahead_kb` 从 128 调到 0，同样交替跑 3 对：

- DS75：2,532.5 → 5,521.3 ms（+118%）。盘上读的字节确实少了 36.7%（4.728 → 2.992 GiB），但 NVMe 收到的 IO 从 36,932 个（平均 134.2 KiB）变成了 774,788 个（4.0 KiB）
- Q01：2,350.3 → 6,885.6 ms（+193%）。字节从 4.091 GiB 降到 3.917 GiB，IO 从 32,400 个（132.4 KiB）变成了 1,017,391 个（4.0 KiB）

两道题分别慢了 2.2 倍和 2.9 倍。带宽模型只数了字节，没数次数：buffered I/O 关掉 readahead 之后，一次 100–400 KiB 的 `pread` 会被拆成一页一页同步的 4 KiB 读，每一页都撞在 4K 那堵墙上，QD1 下 67.5 µs 一次，一条流只有 59 MB/s。字节是省下来了，IO 次数却涨了 21 倍和 31 倍。**贵的从来不是字节，是次数。**

所以想去掉 DS75 那 1.63 倍的读放大，又不想丢掉大块读，就只能绕开 page cache 自己来：`O_DIRECT`，或者 io_uring。正好我们的缓存层 cache2 已经支持 io_uring 了，下一篇就来聊聊这条路走不走得通。敬请期待。

## 2026-12-10 后续：走通了——AWS `i8g.4xlarge` 上的 `io_uring` + `O_DIRECT`

我们把这条路真正落地了（`3ed2aecf`）：每 driver 独立的 Linux `io_uring` 本地 Parquet 读路径 + 1-morsel 预读 + 冷/热自适应 `O_DIRECT`（默认 `GOOSE_LOCAL_IO=auto`）。在 AWS `i8g.4xlarge`（Graviton4 16 物理核，AWS Nitro Gen3 本地 NVMe，512 KiB `nj=2` 读带宽上限 **4.50 GiB/s** / 4,607 MiB/s）上，冷读绕开 page cache 同时拿到了大块合并读和零内核预读放大：

| 查询（`i8g.4xlarge` 冷读） | `pread`（`3e6885b8`） | `io_uring` + `O_DIRECT`（`3ed2aecf`） | 物理 NVMe 读量 |
|---|---:|---:|---:|
| `Q01` | 1.785 s | **1.470 s**（-17.6%） | 4,932 MB → **4,163 MB**（-15.6%） |
| `DS75` | 2.110 s | **1.869 s**（-11.4%） | 4,193 MB → **3,237 MB**（-22.8%） |
| `Q06`（`f9f801a6` 同机对照） | 1.179 s | **0.751 s**（-36.3%） | 4,836 MB → **3,791 MB**（-21.6%，1.01× 理论列字节） |

`strace` 和块层统计把模型彻底钉死了：

1. **零预读放大**：在 `io_uring + O_DIRECT` 下开关 `POSIX_FADV_RANDOM` 跑 `DS75`，物理 NVMe 读字节一字不差都是 **`3,237,433,344` 字节**；`Q01` 的 `pread64` 调用从 `6,986` 次降到了 `2` 次（仅读 footer）。
2. **还顺手踩到一个 Linux 7.0 XFS 坑**：首版 `auto` 在 Linux 7.0 XFS 上，driver 0 用 `preadv2(RWF_NOWAIT)` 探测 `file_len / 2` 返回 `EAGAIN`（冷）的同时，XFS 会顺手异步触发该页的内核 readahead，导致几微秒后 drivers `1..15` 再去探同一位置时命中刚拉进来的页并退回 `pread64`。改成扫描级共享探测缓存后（`preadv2 = 1`、`io_uring_setup = 16/16`），`i8g.4xlarge` 全量 121 题 SF100 冷读总耗时从 **111.2 秒**（111/121 胜 DuckDB 2.0.1）一口气打到了 **93.8 秒**（**121/121 全胜**，仅为 DuckDB `156.4 秒` 的 `0.600×`）。

---

## 参考文献

<ol class="blog-refs">
<li id="ref-1">J. D. C. Little. <i>A Proof for the Queuing Formula: L = λW</i>. Operations Research 9(3):383–387, 1961.</li>
<li id="ref-2">J. Axboe. <i>fio — Flexible I/O Tester</i>. <a href="https://github.com/axboe/fio">github.com/axboe/fio</a></li>
</ol>
<p class="blog-foot">测试环境：阿里云 ecs.i4g.8xlarge（16 物理核 / 32 线程，本地 NVMe SSD，fio 实测读带宽上限约 3.1 GB/s），TPC-H + TPC-DS SF100 共 121 题；冷读，base/cand 交替 3 对取中位数。</p>
