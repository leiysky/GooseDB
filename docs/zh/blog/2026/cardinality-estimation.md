---
title: "join order 里烦人的基数估算"
date: 2026-12-07
order: 4
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "10 分钟阅读"
tags: [optimizer, storage, performance]
summary: "同一批 TPC-H Q05 Parquet 文件，不同入口的基数估算竟相差 4,000 倍：拆解经典估算假设、误差在 join tree 中的放大，以及湖格式真正能提供的统计信息。"
translation: /blog/2026/cardinality-estimation
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "给查询装上心电图"
  link: /zh/blog/2026/query-heart-monitor
next:
  text: "1/16 个核，是谁在跑"
  link: /zh/blog/2026/thread-heat
---

同一批 TPC-H SF10 的 Parquet 文件，我们从三个入口跑 Q05：目录挂载、直接读 Parquet、外面再套一层 Iceberg。前两个入口先连 orders，规规矩矩出了结果；Iceberg 入口先把 customer 和 supplier 按国家连在一起，一直跑到磁盘保护线都没交出一行。单独复测时，取消前 8 个 Grace 分区已经写了 6.4 GB。

差别只在一个数：customer ⋈ supplier 到底有多少行？Iceberg 入口估的是 150 万，Parquet 入口估的是 15 亿，真实答案是 5,999,974,575，大约 60 亿。同一张表、同一个问题，三个答案差了 4,000 倍。

做 optimizer 的人对这个场景应该不陌生。公式没错，DP 也没错，那错在哪？今天先聊一聊基数估算的经典假设、误差怎么在 join tree 里一层层乘上去、Q05 踩了哪几个坑，以及湖格式上到底能拿到什么统计。

## 教科书是怎么说的

join order 大概是 optimizer 里理论最漂亮的一块。System R（Selinger 1979<sup class="cite"><a href="#ref-1">[1]</a></sup>）用 DP 枚举 left-deep 树；DPccp（Moerkotte & Neumann 2006<sup class="cite"><a href="#ref-2">[2]</a></sup>）只枚举连通子图和它的连通补，在不含笛卡尔积的 bushy 空间里也能精确找到最优解。但这个“最优”有个前提：它是相对 cost model 最优的，而 cost model 的输入几乎只有一样东西，就是每个子集的基数。**DP 自己从来不出错，它只会非常忠实地把错的输入优化到底。**

那基数从哪来？最经典的就是这个公式，V 表示 NDV（distinct value 的个数）：

<div class="blog-formula">|R ⋈<sub>a=b</sub> S| = |R| · |S| / max(V(R,a), V(S,b))</div>

它背后站着三条假设：

- 均匀 (uniformity)：每个值出现的次数一样多，所以每个值的频数是 |R| / V
- 独立 (independence)：不同列、不同谓词之间互不相关，合取的选择率 (selectivity) 直接相乘
- 包含 (containment)：NDV 小的一侧，所有值都能在另一侧找到，所以每行的匹配概率是 1 / max(V)

PK-FK join 时，这个公式退化成 FK 那一侧的行数，基本不会错。麻烦的是 M:N：两边都不是键，真实行数是 Σ<sub>k</sub> c<sub>k</sub>·s<sub>k</sub>（每个键值两侧的频数相乘再求和），均匀假设把它压成 |R||S|/V，也就是每一行平均能在对面配上 |S|/V 行，这个比值我们叫 fanout。

Q05 里的 `c_nationkey = s_nationkey` 就是这种 join。SF10 有 150 万个 customer、10 万个 supplier、25 个国家，fanout 是 100,000 / 25 = 4,000，于是 150 万 × 4,000 = 60 亿。TPC-H 的数据按国家生成得很均匀，这个估计和真实的 5,999,974,575 只差了十万分之一都不到。是不是很简单？简单的前提是，你得知道 V。

来试试。下面是 Q05 的骨架：四张表，三条 PK-FK 边，加一条按国家的 M:N 边。优化器在不含笛卡尔积的 left-deep 顺序里挑 C<sub>out</sub>（中间结果行数之和）最小的那个。

<CardJoinOrderWidget>

图 1　示意模型，不是实测。表大小是 SF10 的行数，数据按均匀分布生成；估计规则照搬 GooseDB 的：没有 NDV 时按 max(|C|,|S|) 估，有 NDV 时按 M:N fanout 估，“封顶”指 fanout 最多 1000。没有日期统计时用默认选择率 0.33。ρ 是两个 join 条件之间的相关性：ρ=0 时同一行的 customer 和 supplier 恰好同国的概率是 1/NDV，ρ=1 时总是同国。只枚举 left-deep。橙色空心是估计，蓝色实心是真实值，q 是两者的倍数差。

</CardJoinOrderWidget>

可以看到几件事：

- 没有 NDV 时，默认规则相当于假设 supplier 一侧的键唯一，这是 M:N 能有的最乐观的估计。C⋈S 看起来只有 150 万行，DP 很合理地先连它，真实代价却贵了上千倍
- 有 NDV 但 fanout 封顶 1000 时，估计是 15 亿，少了 4 倍，但已经足够把这一步推到后面
- 把 ρ 拉高，最后一步的低估跟着变大：两个相关的等值条件被当成独立的直接相乘

## 误差是乘出来的

先把尺子定下来。我们用 q-error<sup class="cite"><a href="#ref-5">[5]</a></sup> 衡量一个估计：q = max(估计/实际, 实际/估计)，它是对称的，最小是 1，只管差了多少倍，不管往哪边差。

一个 k 路 join 的估计，就是基表行数之积乘上每条边的选择率。取个对数，就变成一堆误差相加。每层误差方向随机时，对数误差是个随机游走，大概按 √k 增长；方向一致时，总误差是 q<sup>k</sup>，指数增长。不巧的是，方向一致才是常态：独立假设遇上正相关的谓词，几乎总是低估。Ioannidis 和 Christodoulakis 1991 年<sup class="cite"><a href="#ref-3">[3]</a></sup>就证明了 join 结果大小的误差随 join 数指数传播，Leis 等人<sup class="cite"><a href="#ref-4">[4]</a></sup>在 VLDB 2015 的 “How Good Are Query Optimizers, Really?” 里也在真实数据上量到了：join 越多，估计越系统性地偏低。

<CardQErrorWidget>

图 2　模拟，不是实测。橙色虚线：每层都往同一个方向错满 q 倍，总误差 q<sup>k</sup>。蓝线和阴影：每层的对数误差在 [−ln q, ln q] 上均匀随机、互相独立，4,000 条路径的中位数和 p50–p90。

</CardQErrorWidget>

我们自己的数也很配合。SF100 上 Q19 的 lineitem 过滤估了 1.06 行，实际 12,858,436 行，低估约 1,200 万倍：三个谓词按独立性相乘，偏偏其中两列的 NDV 还是错的。`l_shipmode` 只有 7 个值，却因为 4,884 个 row group 的 NDV 被直接相加，算成了 7 × 4,884，等值选择率从 1/7 变成了三万多分之一。**NDV 不能相加**，这件事后面还会回来。

还有一个反直觉的。Q05 最后只有 5 行，但 Sort 被估成了 19.1 亿，因为聚合直接沿用了 join 的行数，没有上界。在统计更全的 Iceberg 入口上，最终 q-error 是 3.82 亿倍，比 Parquet 入口的 23,893 倍还差了约 16,000 倍：子集估得越准，没有上界兜底时最后错得越离谱。修法很朴素，分组数不超过各分组键 NDV 的乘积，`n_name` 又不会超过 nation 的 25 行，加上这个可证明的上界，最终 q-error 不超过 5。

## Q05 到底发生了什么

Iceberg 入口的 6 条 join 边全都没有 NDV（manifest 里压根没有这一项），只能走默认规则 max(|C|,|S|)：150 万，q-error 约 4,000。orders 的日期过滤也用了默认选择率 0.33：1,500 万 × 0.33 = 495 万，实际是 2,275,919。

Parquet 入口其实拿到了 NDV = 25，可是 fanout 被封在了 1000：150 万 × min(4,000, 1000) = 15 亿，q-error 刚好 4.00。这个封顶不是拍脑袋加的：两个不靠谱的 NDV 一相乘，估计可以飞到很离谱的地方，1000 是给“没有证据的 fanout”的护栏。

所以修法分两步走：

- 先拿到统计：Iceberg 表如果带了 Puffin 统计文件，就把里面的 theta sketch 读出来当 NDV。同一个快照上，表属性和 Puffin blob 解出来的 NDV 都是 25；日期过滤改用 manifest 里的 lower/upper bound，估出 2,275,561，实际 2,275,919
- 再只对“有证据”的输入放开封顶：两侧的 NDV 都得是 Exact 或 Sketch、大于 0，值域还得重叠。输入被过滤过、经过 NULL 填充，或者值域是推出来的，一律照旧封顶

<CardQ05Widget>

图 3　实测，TPC-H SF10。蓝色竖线是实际行数，虚线是两侧输入行数之积给出的可证明上界（1,500 亿）。mask 是 Q05 六张表的子集编号：customer、orders、lineitem、supplier、nation、region 依次占第 0 到 5 位，所以 mask=9 就是 customer + supplier，mask=57 是再加上 nation、region 和 ASIA 过滤。mask=57 那两根是风险价（下一节），只用来排序，不当行数用。

</CardQ05Widget>

这个改动合进去以后，C⋈S 的估计从 15 亿变成了 60 亿，q-error 1.000004。然后我们比了 SF10 上三个入口 × 22 题的物理计划，<strong>66 棵树逐字节没变。</strong>估计准了 4 倍，计划一棵都没动。

原因是 Q05 的计划在这之前就已经被另一个改动修好了，那个改动一个新统计都没读。

## 不知道的时候，往贵了估

在 Iceberg 上，缺 NDV 才是常态，所以光靠“把 NDV 补上”是不够的。我们给自己定了一条原则：**缺统计不能让估计变得乐观。**

第一版修法是照着 Q05 的形状写的，被 review 以“特例不是原则”打回，最后风险估计成了 goose_ir 统计层里 key_domain 缺值时的统一回退，join 搜索只读结果。

模型是这样的：不知道 NDV 时，把共享值域的规模 S 假设成等值类 (equivalence class) 里最小输入的行数（Q05 里就是 nation 的 25 行），然后假设 NDV 在 1..S 上等可能。给定 NDV = D 时，均匀假设下匹配率是 1/D，所以期望匹配率是：

<div class="blog-formula">E[1/D] = (1/S) · Σ<sub>D=1..S</sub> 1/D = H(S) / S ≈ (ln S + γ) / S</div>

H(S) 是调和数。值得多看一眼的是：由 Jensen 不等式，E[1/D] ≥ 1/E[D]，先对选择率取平均，天然比“猜一个平均 NDV 再代进公式”保守，方向正好是我们要的。一侧量到了 NDV = K 时，匹配率变成 (1 + H(S) − H(K)) / S；有好几个未知域时，分别算完取最大，不连乘，因为连乘又是一次独立假设。

这样每个子集手里就有了三个数，各有各的用法：

- 点估计：默认规则给的数，只用来算代价
- 风险价：`risk:unknown-key-multiplicity`，只用来排序，不冒充行数
- 上界：能证明的才算，比如两侧输入行数之积，C⋈S 是 1,500 亿。只有 exact 和上界能拿来做裁剪

在没有任何 NDV 的原始 Iceberg 快照上，Q05 选出了 customer → orders → lineitem → supplier，supplier 放在最后，同时核对供应商键和国家键。溢写从 6.4 GB 变成了 0，EXPLAIN ANALYZE 记的是 398 ms，五行答案和参考结果逐值一致。

后来放开封顶、修完点估计，带 ASIA 的子集（mask=57）因为仍然缺键的重复度，风险价从 6.85 亿涨到了 27.4 亿，对比实际的 12.03 亿，从低估 1.76 倍变成高估 2.28 倍。我们接受了，风险价本来就该往贵了偏。这和 robust query optimization（比如 Babcock & Chaudhuri 2005）是一个思路：不挑期望最便宜的计划，挑在不确定性下不会炸的那个。

## 湖上到底能拿到什么统计

理论讲完了，来看看现实。三种来源，每种都差一点：

- Parquet footer<sup class="cite"><a href="#ref-7">[7]</a></sup>：每个 row group 每一列的 min/max、null count，和可选的 distinct count。NDV 不能相加，所以点估计取最大的那个 row group 的 NDV（值域互不相交时才求和），上界取 min(Σ, 行数)，只有一个 row group 时才是精确值。改完以后，SF100 上 210 个算子的 q-error 中位数从 7.00 降到 2.67，Q21 第一个 join 从低估约 540 倍降到 8.86 倍
- Iceberg manifest：每个文件每一列的 lower/upper bound 和计数，没有 NDV。能估范围谓词，估不了 join
- Puffin<sup class="cite"><a href="#ref-6">[6]</a></sup>：Iceberg 的统计文件，标准 blob 类型是 `apache-datasketches-theta-v1`。theta sketch 和 HLL<sup class="cite"><a href="#ref-8">[8]</a></sup><sup class="cite"><a href="#ref-9">[9]</a></sup> 一样可以合并（HLL 按寄存器取 max，theta 取 union），按文件写、合并着读，正好绕开“NDV 不能相加”。theta 还支持交集，将来甚至能直接检验 containment 成不成立

还有两条工程上的规矩，都是 review 打回来以后才立下的：

- 规划期间不做 IO。第一版一打开表就读 Puffin（每个 blob 最多 8 MiB），cost function 调 `column_stats` 时还会按需读 manifest，DP 搜到一半就可能发 IO。现在是在 join 枚举之前每个快照准备一次，`OnceLock` 缓存，只准备真正引用到的表；之后再估价 64 次，新增读取是 0。本地首次准备 36–41 ms，对象存储上的耗时当时还没测
- trace 只抄录，不重推。第一版的 trace 在打印时把来源重新算了一遍，于是出现过 trace 显示真实 NDV、计划却按默认值定价的情况。现在估计器连同它实际用过的 `Estimate` 和来源（exact / stats / bound / sketch / default）一起返回，EXPLAIN 只负责打印

## 我们学到了什么？

DP 是精确的，它的输入不是。回头看 Q05，真正决定计划的不是“知道的时候算得多准”，而是“不知道的时候怎么办”：放开封顶让估计准了 4 倍，66 棵计划一棵没变；风险定价一个新统计都没读，就让 Q05 从 6.4 GB 的溢写变成了 0。

估计准了也不一定就是好事：Iceberg 第一次读到统计时，Q08 换了计划，反而慢了 4.9%，cost model 还没跟上。所以我们现在更愿意把基数看成一个带出处的东西：它是点、是界，还是风险？来自 footer、sketch，还是一句默认规则？这些比数字本身更值钱。

## 后记：下一个数

到目前为止，这些都是单机上的事，估错的代价是几个 GB 的溢写。等分布式的数出来，同一个估错的基数还要决定另一件事：这一步要不要 shuffle，是 broadcast 小的一侧，还是干脆不动数据。那时候估错的代价就不只是本地盘了。下一篇聊这个，敬请期待。

---

## 参考文献

<ol class="blog-refs">
<li id="ref-1">P. G. Selinger, M. M. Astrahan, D. D. Chamberlin, R. A. Lorie, T. G. Price. <i>Access Path Selection in a Relational Database Management System</i>. SIGMOD 1979.</li>
<li id="ref-2">G. Moerkotte, T. Neumann. <i>Analysis of Two Existing and One New Dynamic Programming Algorithm for the Generation of Optimal Bushy Join Trees without Cross Products</i>. VLDB 2006.</li>
<li id="ref-3">Y. E. Ioannidis, S. Christodoulakis. <i>On the Propagation of Errors in the Size of Join Results</i>. SIGMOD 1991.</li>
<li id="ref-4">V. Leis, A. Gubichev, A. Mirchev, P. Boncz, A. Kemper, T. Neumann. <i>How Good Are Query Optimizers, Really?</i> PVLDB 9(3):204–215, 2015.</li>
<li id="ref-5">G. Moerkotte, T. Neumann, G. Steidl. <i>Preventing Bad Plans by Bounding the Impact of Cardinality Estimation Errors</i>. PVLDB 2(1):982–993, 2009.</li>
<li id="ref-6">Apache Iceberg. <i>Puffin file format</i>. <a href="https://iceberg.apache.org/puffin-spec/">iceberg.apache.org/puffin-spec</a></li>
<li id="ref-7">Apache Parquet. <i>File format and statistics</i>. <a href="https://parquet.apache.org/docs/file-format/">parquet.apache.org/docs/file-format</a></li>
<li id="ref-8">P. Flajolet, É. Fusy, O. Gandouet, F. Meunier. <i>HyperLogLog: the analysis of a near-optimal cardinality estimation algorithm</i>. AofA 2007.</li>
<li id="ref-9">A. Dasgupta, K. J. Lang, L. Rhodes, J. Thaler. <i>A Framework for Estimating Stream Expression Cardinalities</i>. ICDT 2016.</li>
</ol>
<p class="blog-foot">数据：TPC-H SF10（Q05），同一批 Parquet 文件分别经目录挂载、直接读 Parquet 和 Iceberg（每表一个快照）三个入口读取；8 线程、1,536 MiB 查询内存。Q19、Q21 和 row group NDV 的数字来自 SF100。图 1、图 2 是示意模型和模拟，图 3 是实测。</p>
