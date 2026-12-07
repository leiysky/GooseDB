---
title: "查询引擎的终极形态 in 2026"
date: 2026-12-07
order: 0
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "12 分钟阅读"
tags: [engineering, execution, storage, distributed]
summary: "系列第 0 篇 · 序章：从 DuckDB 与 Big Data is Dead 出发，看单机与超大规模分布式之间的空白，以及我们想用同一台开源引擎回答的四个问题。"
translation: /blog/2026/why-we-build-goosedb
outline: [2, 3]
aside: true
sidebar: false
prev: false
next:
  text: "为什么 prefetch 反而让查询变慢"
  link: /zh/blog/2026/prefetch
---

> 系列第 0 篇 · 序章。后面几篇（预读、跑分、心电图、基数估计）讲的都是局部，这一篇先讲我们为什么要做这台引擎，以及如果做成了，它会是什么样。

## 写在前面

2019 年 DuckDB 发布 0.1 "Preview Release" 的时候，它还是一个 Volcano 风格的拉模型执行器：上层算子调 `GetChunk` 向下要数据，一次拉一个向量批<sup class="cite"><a href="#ref-1">[1]</a></sup>。从那时起，我读过它的大部分代码和每一篇博客；看着它在 2021 年把执行模型从拉改成推<sup class="cite"><a href="#ref-2">[2]</a></sup>，看着外部排序、外部哈希 join、外部聚合一个一个落地<sup class="cite"><a href="#ref-3">[3]</a></sup><sup class="cite"><a href="#ref-4">[4]</a></sup><sup class="cite"><a href="#ref-5">[5]</a></sup>，看着它变成"在笔记本上就能跑分析"的代名词。

所以今年 8 月底读到 DuckLabs 加入 AWS 的公告<sup class="cite"><a href="#ref-6">[6]</a></sup>，12 月初又看到 DuckDB Scales 首发在 Amazon Athena 里、开源版要等到 2027 年上半年<sup class="cite"><a href="#ref-7">[7]</a></sup>，心情挺复杂。项目本身仍然是 MIT 协议、仍然归 DuckDB Foundation，这一点值得庆幸；但那个由一个小团队在阿姆斯特丹独立打磨、每个新特性先给社区的阶段，大概算是以这种形式落幕了。

DuckDB 这几年最打动人的，其实是一个判断。MotherDuck 在 2023 年写过一篇《Big Data is Dead》<sup class="cite"><a href="#ref-8">[8]</a></sup>：大多数客户的数据加起来不到 1 TB，重度用户的数据量中位数远小于 100 GB；数据增长得比算力慢得多；"有多少负载真的需要超过 24 TB 内存或 445 个 CPU 核？"结论是：单机已经够用，分布式是给极少数人准备的。

我们想接着这个判断往下走。下面换回"我们"：先回头看看当年的业界为什么让人着急，再看 DuckDB Scales 给出的另一半答案，然后讲我们想填上的那片空白，以及如果填上了，用起来会是什么样。

## 一、当年的业界：每个开源方案都缺一条腿

先回到 2018–2019 年。那时候想在一台机器上、在自己的进程里，对几十 GB 数据跑一条带 join 和聚合的 SQL，能选的开源方案大致是这样：

- **SQLite**：嵌入式的事实标准，但它是行存、B 树、为事务设计的执行器。DuckDB 作者在 2019 年的论文里说得很直接：SQLite 在分析负载上的性能"非常差"（very poor）<sup class="cite"><a href="#ref-9">[9]</a></sup>。
- **MonetDBLite**：把列存分析库塞进进程里的先行者，证明了"嵌入式分析"确实有人要；但它有全局状态，一个进程里只能开一个库，库文件损坏或者内存不够时，会把整个宿主程序一起带崩<sup class="cite"><a href="#ref-10">[10]</a></sup>。
- **pandas**：数据科学的默认工具，但按它作者自己的经验，内存要准备数据集的 5 到 10 倍；没有查询计划，及早求值，大数据集上的多核算法很有限<sup class="cite"><a href="#ref-11">[11]</a></sup>。
- **Presto、Spark**：真正能跑大查询，但它们是为集群设计的：JVM、协调节点、部署成本，拿来在笔记本上分析一个 Parquet 文件属于杀鸡用牛刀<sup class="cite"><a href="#ref-12">[12]</a></sup>。
- **Arrow DataFusion**：方向对，但 2019 年刚捐给 Apache 的时候，官方自己的说法是"能力有限"<sup class="cite"><a href="#ref-13">[13]</a></sup>。
- **ClickHouse**：单表扫描和聚合快得惊人，2016 年开源<sup class="cite"><a href="#ref-14">[14]</a></sup>；但它是一个服务端系统，而且当年在 join 上有一个绕不开的短板。

### ClickHouse 的 join

在 2020 年的官方文档里，ClickHouse 的 join 是这样描述的<sup class="cite"><a href="#ref-15">[15]</a></sup>：

- 默认用哈希 join，**把右表整个在内存里建成哈希表**。右表放不下，查询就超内存。
- **join 的执行顺序不做任何优化**：先做 join（查右表），再做 WHERE 过滤和聚合。表写在哪边，就按哪边执行。
- 分布式下，普通 JOIN 会让每台服务器各自构建一遍右表；用 `GLOBAL JOIN` 则先在发起节点算出右表，再广播给所有节点。文档自己都提醒"使用 GLOBAL 时要小心"。

之后的补课花了好几年：2019 年的 19.15 引入了实验性的 partial merge join，19.16 才能在内存不足时把右表部分刷到磁盘<sup class="cite"><a href="#ref-16">[16]</a></sup>；不受内存限制的 grace hash join 在 22.12 才出现，而且当时的 changelog 写明"仍在开发中，查询还不高效"<sup class="cite"><a href="#ref-17">[17]</a></sup>；两表自动交换 build 侧要到 24.12，多表 join 重排到 25.9，而且列统计还得手动建<sup class="cite"><a href="#ref-18">[18]</a></sup>；直到 2026 年的 26.4，统计信息才默认自动生成，基于统计的 join 重排才算默认可用<sup class="cite"><a href="#ref-19">[19]</a></sup>。

这不是在嘲笑 ClickHouse。它选择了一个极致的方向——宽表、单表扫描、预聚合——并在那个方向上做到了最好。但对"在一台机器上随手跑一条复杂分析 SQL"这件事来说，2019 年的开源世界里，每个方案都缺一条腿：要么嵌不进进程，要么跑不动分析，要么做不了 join，要么内存一紧就崩。

<PrologueTimelineWidget>

图 1：同样十年。上面是 DuckDB 执行引擎的几个节点，下面是 ClickHouse 把 join 补齐的过程：从"右表整个放进内存"到"统计信息默认自动生成、基于统计重排 join"，用了十年。日期取自各自的发布说明（见参考文献）。

</PrologueTimelineWidget>

DuckDB 补上的正是这个空位。

## 二、DuckDB Scales：同一个判断的另一半

Scales 是 DuckDB 团队对"单机不够用的那一小部分查询怎么办"的回答<sup class="cite"><a href="#ref-7">[7]</a></sup>。它的设计很克制：

- 协调节点把优化好的逻辑计划切成若干阶段（stage）；每个任务就是一条针对一组输入文件的、自包含的 SQL，worker 在本地用单机 DuckDB 多线程执行。
- 阶段之间的数据交换**全部走共享对象存储**（基准测试里用的是 S3 Express One Zone）：聚合时每个 worker 先做部分聚合，按分组键哈希写到不同的桶里，下一阶段再按桶做终聚合。**worker 之间从不直接通信**。
- 任务幂等、至少执行一次、先提交者胜，以此做容错。
- 为了不让小查询吃亏，它会**同时在协调节点旁边起一个单机 DuckDB 跑整条查询**，分布式计划几秒后才开始，谁先跑完用谁。官方也明确说了，每条查询有几百毫秒的固定开销，所以小查询会留在单机上。
- 官方 TPC-H SF100,000（100 TB）的数字：Q1 在 64、128、256 个 worker 上分别是 37.5 s、21.1 s、11.1 s，256 个节点的扩展效率约 84%。

这是一个非常"DuckDB"的设计：把单机引擎当成积木，分布式层尽量薄，交换用最笨也最可靠的办法——写文件。它的目标客户很清楚：100 TB 以上、长尾的 p99 查询。

我们同意这个判断的前一半：**绝大多数查询应该在单机上、在一个进程里跑完，而且不应该为分布式付任何代价**。我们和 Scales 的分歧在后一半：当一台机器真的不够时，数据该怎么在机器之间流动，内存该怎么管。

## 三、两半之间的空白

DuckDB 把单机做到了极致，Scales 补上了 100 TB 以上的长尾。但在这两点之间，还有一大片地方没人站，而我们日常碰到的查询，恰恰大多落在这里：

- **数据已经不在本地了。** 今天的分析数据大多躺在对象存储里，以 Parquet、Iceberg 的形式存在。单机引擎读它，瓶颈常常不在 CPU，而在能不能把对象存储的带宽喂满。
- **"放不下"和"算不动"是两回事。** 放不进内存，最便宜的办法是在同一台机器上溢写；真的算不动，才需要更多机器。把两件事都推给"上分布式"太贵，都推给"加内存"又不现实。
- **分布式不该是另一个系统。** 今天从单机库换到数仓，往往意味着换一套 SQL 方言、换一套运维、换一种出问题的方式。
- **引擎是个黑盒。** 一条查询慢了，我们能看到的通常只有一个总耗时。

所以这篇不打算讲我们已经造了什么——那些留给后面几篇，用代码和数据讲。这篇想讲的是：如果这些空白都被填上，用起来会是什么样。

## 四、设想一个下午

设想一个分析师，某个周二下午。

TA在笔记本上打开一个终端，对着对象存储上一张 2 TB 的 Iceberg 表写了一条五表 join 加聚合的 SQL。没有导入，没有建集群。引擎先看了一眼数据：大部分分区会被过滤掉，真正要读的只有几十 GB，于是它就在这台笔记本上跑；扫描在等网络的时候，CPU 不闲着，预读把带宽塞满。

join 的 build 侧比预想的大，内存不够了。这时候没有报错，也没有 OOM 把进程带走：查询只是**慢了一点**——先缩小每次处理的数据块，再把部分结果提前交出去，最后才开始往本地盘溢写。TA在进度视图里看到某个 join 变成了橙色，旁边写着"溢写中，预计多 40 秒"。

第二天，同一条 SQL 要对一整年的数据跑。TA什么都没改，只是把它提交到了团队的服务上。这次引擎判断一台机器算不动，于是把计划切到二十台机器上：只在数据真的需要换机器的地方才 shuffle，机器之间先商量好"你还能收多少"再发数据，所以没有哪台会被撑爆。查询跑完的时间是前一天的十分之一，结果一行不差。

跑完之后TA点开这条查询的"心电图"：哪个算子、哪个核、哪一秒在干活，哪一秒在等。有一段两秒的平线，是一个大文件的尾巴只剩一个核在读——这是下一次优化的线索，而不是一个谜。

这个下午里，没有一个时刻需要TA回答"这条查询该放在单机库还是数仓里跑"。

<PrologueScaleWidget>

图 2：示意，非实测。数值来自一个简单的玩具模型（每节点 2 GB/s，单机内存 64 GB），只用来说明形状：同一条查询随数据量增长，应该平滑地换挡，而不是在某个点撞墙，或者从一开始就为分布式付固定开销。

</PrologueScaleWidget>

## 五、要让这个下午成真，需要回答四个问题

上面的每一段，都对应一个我们还没有完全答对的问题。

**一、单机和分布式能不能是同一个执行模型？**
我们的赌注是：单机上完全不切分区、不付任何分布式的代价，靠 morsel 驱动的调度把多核吃满<sup class="cite"><a href="#ref-20">[20]</a></sup>；只有当数据真的要离开这台机器时，才出现 shuffle。如果这条路走通，"单机库"和"分布式引擎"之间的那条线就会消失。如果走不通，问题大概会出在两种模式的边界上：一条查询在跨过那条线的时候，性能会不会突然跳水。

> **反面教材。** Spark 在一台笔记本上跑 `local[*]`，走的仍然是集群那一整套：每个 stage 边界都把 shuffle 数据写成本地磁盘上的大量中间文件<sup class="cite"><a href="#ref-21">[21]</a></sup>；shuffle 分区数默认固定 200，不管数据是 1 MB 还是 1 TB，调不好就靠人一个作业一个作业地试。能按实际数据量合并分区的 AQE 2020 年才随 3.0 出现，而且默认关闭，到 2021 年的 3.2 才默认打开<sup class="cite"><a href="#ref-22">[22]</a></sup>。Presto 走的是另一个极端：全内存、全流水线，所有 stage 同时调度，快是真快；代价是没有容错：2019 年有用户在 issue 里抱怨，100 台 worker 里被抢占掉一台，正在跑的查询就全部失败，只能整条重跑<sup class="cite"><a href="#ref-23">[23]</a></sup>。到 2022 年，Trino 补上了容错执行：把 stage 之间的交换数据先落到 S3 上，代价是短的交互式查询会变慢，而且只能整个集群一起开<sup class="cite"><a href="#ref-24">[24]</a></sup>。钟摆从"全在内存里"荡到了"全写对象存储"，两头都要用户自己选。

**二、内存上限能不能是一个承诺，而不是一个悬崖？**
我们希望超过内存上限的后果是"逐级变慢"，而不是"直接失败"：每一级都比下一级便宜，最后一级才是报错。难点在于，这需要每个有状态的算子都会在压力下让步，而且让步本身不能把系统锁死。今天的数据库里，OOM 仍然是最常见的"查询跑不完"的原因之一；如果这件事能做成，有多少查询其实根本不需要加机器？

> **反面教材。** Presto 早年不溢写，超过单节点或集群的内存上限，查询直接失败；后来加上的溢写，在 Trino 今天的文档里已经被标成"遗留功能"，官方建议改用上面那套容错执行<sup class="cite"><a href="#ref-25">[25]</a></sup>。Spark 的内存则被切成了好几块互相看不见的账本：JVM 堆里分执行和存储，堆外另有一块 `memoryOverhead`，默认只有执行器内存的 10%、最少 384 MiB<sup class="cite"><a href="#ref-26">[26]</a></sup>。哪一块超了，结局各不相同：堆内是 OOM，堆外则是整个容器被资源管理器直接杀掉。"Container killed by YARN for exceeding memory limits"大概是大数据工程师最熟悉的一行日志。

**三、对象存储能不能和本地盘一样快？**
如果读对象存储上的 Iceberg 表和读本地 SSD 上的文件差不多快，"先导入、再分析"这一步就可以省掉。我们觉得这在很大程度上是一个调度问题：在 CPU 需要数据之前，数据就应该已经在路上了。系列的下一篇会专门讲这个。

> **反面教材一：CSV 湖、JSON 湖。** "先把数据扔进湖里，以后再说"，扔进去的往往是 CSV 和 JSON。CSV 连一个正式规范都没有：RFC 4180 开头就承认，CSV 格式"从来没有被正式记录过"，分隔符、引号、换行、编码各家一套<sup class="cite"><a href="#ref-27">[27]</a></sup>；字段里带引号的换行符，还会让"按行切开、并行解析"这件事变得不安全。没有类型、没有统计、不能只读一列，每一次查询都要把每一个字节重新解析一遍。Spark 读 CSV 默认不推断类型，所有列都是字符串；想推断，就得把数据多扫一遍<sup class="cite"><a href="#ref-28">[28]</a></sup>。JSON 好一点，有了嵌套，但每一行都把字段名再写一遍，数字的精度由解析器说了算：RFC 8259 提醒，超出 IEEE 双精度范围的整数在不同实现之间无法保证互通<sup class="cite"><a href="#ref-29">[29]</a></sup>。Spark 读 JSON 时默认扫一遍全部数据来推断 schema<sup class="cite"><a href="#ref-30">[30]</a></sup>，类型对不上的行就塞进一个叫 `_corrupt_record` 的列里。"湖"最后成了沼泽。
>
> **反面教材二：Parquet。** Parquet 是对 CSV 湖的一次正确的纠偏：列存、有类型、有统计信息。但它生于 2013 年的 HDFS 时代，很多决定带着那个时代的痕迹。元数据放在文件末尾：读一个文件，要先读最后 8 个字节拿到 footer 长度，再读 footer，然后才能读数据<sup class="cite"><a href="#ref-31">[31]</a></sup>。在本地盘上这只是一次 seek，在对象存储上是多一个往返。footer 用 Thrift 编码，里面是每个 row group、每一列的元数据，想读一列也得先把整块 footer 解出来，表越宽越吃亏。页级的 min/max 最初写在每个数据页的页头里，夹在数据中间。格式自己的文档承认，这意味着读者"必须访问一列里的所有页"才能决定跳过哪些页；后来才补上了单独存放的页索引，而且是可选的<sup class="cite"><a href="#ref-32">[32]</a></sup>。一篇系统评测 Parquet 和 ORC 的论文给出的建议里，有"默认用字典编码""整数编码优先解码速度而不是压缩率""块压缩应该是可选的"<sup class="cite"><a href="#ref-33">[33]</a></sup>：这些都是今天的默认实现没有做到的。
>
> **反面教材三：MergeTree 修好了一半。** ClickHouse 的 MergeTree 很难说没受 Vertica（C-Store）的启发：数据按排序键存放，写入先落成小的有序片段，后台不断把它们合并成大片段，这几乎就是 Vertica 的 ROS 加 Tuple Mover。ClickHouse 自己的论文管这叫 LSM 树的思路<sup class="cite"><a href="#ref-34">[34]</a></sup>。它把 Parquet 缺的东西补上了：每 8,192 行一个颗粒，稀疏主键索引加上 mark 文件，可以直接跳到颗粒<sup class="cite"><a href="#ref-35">[35]</a></sup>；小批量写入也不用重写整个文件。但它也带来了新问题。每次 INSERT 都会生成一个新 part，写得太勤，合并跟不上，就会撞上"Too many parts"，官方建议是每秒最多插入一次左右，要么在客户端攒批，要么开异步插入<sup class="cite"><a href="#ref-36">[36]</a></sup>。去重、更新是"最终"的：ReplacingMergeTree 只在合并时去重，什么时候合并不确定，想读到准确结果要加 `FINAL`<sup class="cite"><a href="#ref-37">[37]</a></sup>。`ALTER UPDATE/DELETE` 这类 mutation 要重写整个 part。还有最根本的一点：这是 ClickHouse 自己的格式，别的引擎读不了。Parquet 至少是开放的。
>
> 一个格式要同时是开放的、对对象存储友好的、能被精确跳读的、能承受小批量写入的，今天还没有人做到。

<PrologueFormatsWidget>

图 3：我们对几种常见数据格式的主观评估，依据见正文和引用。最后一行是我们想要、但还没人做出来的格式。

</PrologueFormatsWidget>

**四、引擎能不能是透明的？**
一条查询慢了，我们希望能像看心电图一样看到它：哪个算子、哪个核、哪一秒。如果每一次"变快了"都能被证明，每一次"变慢了"都能被定位，性能调优就不再靠经验和猜测。

> **反面教材。** JVM 上的引擎，"为什么慢"常常连作者自己都说不清。Databricks 在 Photon 的论文里写得很坦白：基于 JVM 的旧引擎碰到了性能天花板，JIT 对方法大小之类的内部限制一旦触发优化回退，性能就掉下悬崖；换成 C++ 之后，内存完全自己管，性能也更容易解释<sup class="cite"><a href="#ref-38">[38]</a></sup>。Meta 也走了同一条路，用 C++ 写了 Velox，替换掉 Presto 的 Java worker<sup class="cite"><a href="#ref-39">[39]</a></sup>。两家最大的 JVM 引擎用户，最后都在 JVM 下面又塞了一个原生引擎。

## 六、我们还不知道的

说清楚还没解决的部分，比说清楚已经做到的部分更重要：

- **中间地带有多大？** 我们押注"几百 GB 到几 TB、几台到几十台机器"是一大片真实存在的需求。Big Data is Dead 告诉我们大部分数据很小，Scales 告诉我们最大的那部分值得专门对待；中间这块到底有多厚，我们还需要真实用户来告诉我们。
- **一套模型能不能两头都不输？** DuckDB 单机上的每一分性能，都是八年打磨出来的；Scales 在超大规模上用最简单的办法换来了最可靠的容错。同时在两头都不输，是一个很高的要求，也可能是一个错误的目标。
- **透明有没有代价？** 给每条查询录"心电图"不是免费的。开销要低到可以默认打开，才有意义。

## 七、如果做成了

Big Data is Dead 说对了：大多数数据放得进一台机器，大多数查询不该付分布式的钱。DuckDB 用八年证明了单机引擎能做到多好，Scales 是他们对剩下那一小部分的回答。

我们想把这两半放进同一台引擎里。如果做成了，用户也许再也不用先想清楚"我的数据有多大"，再决定用哪个系统。他们只需要写 SQL。

这件事做没做成，现在还不能下结论。后面的文章会一篇一篇拿数据来回答：预读怎么喂饱对象存储上的扫描、怎么判断一次优化真的变快了、怎么给查询做心电图、基数估计怎么从 1000 倍误差降下来。

并且，继续开源。

---

## 参考文献

<ol class="blog-refs">
<li id="ref-1">duckdb/duckdb v0.1.0 "0.1.0 Preview Release"（2019-06-27）；<code>src/include/execution/physical_operator.hpp</code>："The execution model is a pull-based execution model. GetChunk is called on…" <a href="https://github.com/duckdb/duckdb/releases/tag/v0.1.0" target="_blank" rel="noopener noreferrer">https://github.com/duckdb/duckdb/releases/tag/v0.1.0</a></li>
<li id="ref-2">duckdb/duckdb #1583 "Move to push-based execution model"（2021-04-08）与 PR #2393（2021-10-10 合入，0.3.1 发布，2021-11-16）。<a href="https://github.com/duckdb/duckdb/pull/2393" target="_blank" rel="noopener noreferrer">https://github.com/duckdb/duckdb/pull/2393</a></li>
<li id="ref-3">L. Kuiper. "Fastest Table Sort in the West – Redesigning DuckDB's Sort." DuckDB blog, 2021-08-27. <a href="https://duckdb.org/2021/08/27/external-sorting" target="_blank" rel="noopener noreferrer">https://duckdb.org/2021/08/27/external-sorting</a></li>
<li id="ref-4">"Announcing DuckDB 0.6.0." DuckDB blog, 2022-11-14（out-of-core hash join）. <a href="https://duckdb.org/2022/11/14/announcing-duckdb-060" target="_blank" rel="noopener noreferrer">https://duckdb.org/2022/11/14/announcing-duckdb-060</a></li>
<li id="ref-5">L. Kuiper. "No Memory? No Problem. External Aggregation in DuckDB." DuckDB blog, 2024-03-29. <a href="https://duckdb.org/2024/03/29/external-aggregation" target="_blank" rel="noopener noreferrer">https://duckdb.org/2024/03/29/external-aggregation</a></li>
<li id="ref-6">"DuckLabs to Join AWS, Projects to Remain Open Source." DuckDB blog, 2026-08-26. <a href="https://duckdb.org/2026/08/26/ducklabs-to-join-aws" target="_blank" rel="noopener noreferrer">https://duckdb.org/2026/08/26/ducklabs-to-join-aws</a></li>
<li id="ref-7">"DuckDB Scales and DuckDB in Amazon Athena." DuckDB blog, 2026-12-01. <a href="https://duckdb.org/2026/12/01/duckdb-scales" target="_blank" rel="noopener noreferrer">https://duckdb.org/2026/12/01/duckdb-scales</a> ；DuckLabs 新闻稿 <a href="https://ducklabs.com/press/ducklabs-introduces-duckdb-scales/" target="_blank" rel="noopener noreferrer">https://ducklabs.com/press/ducklabs-introduces-duckdb-scales/</a></li>
<li id="ref-8">J. Tigani. "Big Data is Dead." MotherDuck blog, 2023-02-07. <a href="https://motherduck.com/blog/big-data-is-dead/" target="_blank" rel="noopener noreferrer">https://motherduck.com/blog/big-data-is-dead/</a></li>
<li id="ref-9">M. Raasveldt, H. Mühleisen. "DuckDB: an Embeddable Analytical Database." SIGMOD 2019 (demo), pp. 1981–1984. doi:10.1145/3299869.3320212</li>
<li id="ref-10">M. Raasveldt, H. Mühleisen. "MonetDBLite: An Embedded Analytical Database." arXiv:1805.08520, 2018.</li>
<li id="ref-11">W. McKinney. "Apache Arrow and the '10 Things I Hate About pandas'." 2017-09-21. <a href="https://wesmckinney.com/blog/apache-arrow-pandas-internals/" target="_blank" rel="noopener noreferrer">https://wesmckinney.com/blog/apache-arrow-pandas-internals/</a></li>
<li id="ref-12">"Presto: Interacting with petabytes of data at Facebook." Facebook Engineering, 2013-11-06.</li>
<li id="ref-13">A. Grove. "DataFusion: A Rust-native Query Engine for Apache Arrow." Apache Arrow blog, 2019-02-04. <a href="https://arrow.apache.org/blog/2019/02/04/datafusion-donation/" target="_blank" rel="noopener noreferrer">https://arrow.apache.org/blog/2019/02/04/datafusion-donation/</a></li>
<li id="ref-14">"Yandex open-sources ClickHouse." 2016-06-15. <a href="https://clickhouse.com/blog/yandex-opensources-click-house" target="_blank" rel="noopener noreferrer">https://clickhouse.com/blog/yandex-opensources-click-house</a></li>
<li id="ref-15">ClickHouse docs, "JOIN Clause", v20.8. <a href="https://github.com/ClickHouse/ClickHouse/blob/v20.8.2.3-stable/docs/en/sql-reference/statements/select/join.md" target="_blank" rel="noopener noreferrer">https://github.com/ClickHouse/ClickHouse/blob/v20.8.2.3-stable/docs/en/sql-reference/statements/select/join.md</a></li>
<li id="ref-16">ClickHouse 2019 changelog（19.15.2.2 partial merge join；19.16.2.2 右表落盘）. <a href="https://clickhouse.com/docs/resources/changelogs/oss/2019" target="_blank" rel="noopener noreferrer">https://clickhouse.com/docs/resources/changelogs/oss/2019</a></li>
<li id="ref-17">"ClickHouse Release 22.12." 2022-12-19 ；2022 changelog（PR #38191 注记）. <a href="https://clickhouse.com/blog/clickhouse-release-22-12" target="_blank" rel="noopener noreferrer">https://clickhouse.com/blog/clickhouse-release-22-12</a></li>
<li id="ref-18">"ClickHouse Release 25.9." 2025-10-01（24.12 两表重排；25.9 全局 join 重排）. <a href="https://clickhouse.com/blog/clickhouse-release-25-09" target="_blank" rel="noopener noreferrer">https://clickhouse.com/blog/clickhouse-release-25-09</a></li>
<li id="ref-19">"How ClickHouse became fast at joins." 2026-06-04（26.4 自动统计）. <a href="https://clickhouse.com/blog/clickhouse-fast-joins" target="_blank" rel="noopener noreferrer">https://clickhouse.com/blog/clickhouse-fast-joins</a></li>
<li id="ref-20">V. Leis, P. Boncz, A. Kemper, T. Neumann. "Morsel-Driven Parallelism: A NUMA-Aware Query Evaluation Framework for the Many-Core Age." SIGMOD 2014, pp. 743–754. doi:10.1145/2588555.2610507</li>
<li id="ref-21">Apache Spark, "RDD Programming Guide — Shuffle operations"（"Shuffle also generates a large number of intermediate files on disk"）；<code>spark.sql.shuffle.partitions</code> 默认 200，见 "Performance Tuning". <a href="https://spark.apache.org/docs/latest/rdd-programming-guide.html#shuffle-operations" target="_blank" rel="noopener noreferrer">https://spark.apache.org/docs/latest/rdd-programming-guide.html#shuffle-operations</a></li>
<li id="ref-22">SPARK-33679 "Enable spark.sql.adaptive.enabled true by default"（Spark 3.2.0, 2021-10）；AQE 首发于 Spark 3.0（2020-06，默认关闭）. <a href="https://issues.apache.org/jira/browse/SPARK-33679" target="_blank" rel="noopener noreferrer">https://issues.apache.org/jira/browse/SPARK-33679</a></li>
<li id="ref-23">prestosql/presto issue #455 "Fault tolerance for long running queries"（2019）. <a href="https://github.com/trinodb/trino/issues/455" target="_blank" rel="noopener noreferrer">https://github.com/trinodb/trino/issues/455</a> ；另见 R. Sethi et al. "Presto: SQL on Everything." ICDE 2019.</li>
<li id="ref-24">"Project Tardigrade delivers ETL at Trino speeds to early users." Trino blog, 2022-05-05；"Fault-tolerant execution", Trino docs. <a href="https://trino.io/blog/2022/05/05/tardigrade-launch" target="_blank" rel="noopener noreferrer">https://trino.io/blog/2022/05/05/tardigrade-launch</a></li>
<li id="ref-25">Trino docs, "Spill to disk"（"legacy functionality"，建议使用容错执行）. <a href="https://trino.io/docs/current/admin/spill.html" target="_blank" rel="noopener noreferrer">https://trino.io/docs/current/admin/spill.html</a></li>
<li id="ref-26">Apache Spark, "Configuration"（<code>spark.executor.memoryOverhead</code>：executorMemory × 0.10，最少 384 MiB）. <a href="https://spark.apache.org/docs/latest/configuration.html" target="_blank" rel="noopener noreferrer">https://spark.apache.org/docs/latest/configuration.html</a></li>
<li id="ref-27">Y. Shafranovich. "Common Format and MIME Type for Comma-Separated Values (CSV) Files." RFC 4180, 2005（"…has never been formally documented"）. <a href="https://www.rfc-editor.org/rfc/rfc4180" target="_blank" rel="noopener noreferrer">https://www.rfc-editor.org/rfc/rfc4180</a></li>
<li id="ref-28">Apache Spark, "CSV Files"（<code>inferSchema</code> 默认 false；开启需额外扫描一遍数据）. <a href="https://spark.apache.org/docs/latest/sql-data-sources-csv.html" target="_blank" rel="noopener noreferrer">https://spark.apache.org/docs/latest/sql-data-sources-csv.html</a></li>
<li id="ref-29">T. Bray. "The JavaScript Object Notation (JSON) Data Interchange Format." RFC 8259, 2017, §6 Numbers. <a href="https://www.rfc-editor.org/rfc/rfc8259#section-6" target="_blank" rel="noopener noreferrer">https://www.rfc-editor.org/rfc/rfc8259#section-6</a></li>
<li id="ref-30">Apache Spark, "JSON Files"（<code>samplingRatio</code> 默认 1.0；<code>columnNameOfCorruptRecord</code> 默认 <code>_corrupt_record</code>）. <a href="https://spark.apache.org/docs/latest/sql-data-sources-json.html" target="_blank" rel="noopener noreferrer">https://spark.apache.org/docs/latest/sql-data-sources-json.html</a></li>
<li id="ref-31">Apache Parquet, "File Format"（footer 位于文件末尾：4 字节 footer 长度 + magic "PAR1"）. <a href="https://parquet.apache.org/docs/file-format/" target="_blank" rel="noopener noreferrer">https://parquet.apache.org/docs/file-format/</a></li>
<li id="ref-32">Apache Parquet, "Parquet Page Index: Layout to Support Page Skipping"（"the reader had to access all pages in a column"）. <a href="https://github.com/apache/parquet-format/blob/master/PageIndex.md" target="_blank" rel="noopener noreferrer">https://github.com/apache/parquet-format/blob/master/PageIndex.md</a></li>
<li id="ref-33">X. Zeng, Y. Hui, J. Shen, A. Pavlo, W. McKinney, H. Zhang. "An Empirical Evaluation of Columnar Storage Formats." PVLDB 17(2): 148–161, 2023. <a href="https://www.vldb.org/pvldb/vol17/p148-zeng.pdf" target="_blank" rel="noopener noreferrer">https://www.vldb.org/pvldb/vol17/p148-zeng.pdf</a></li>
<li id="ref-34">R. Schulze et al. "ClickHouse — Lightning Fast Analytics for Everyone." PVLDB 17(12), 2024. <a href="https://vldb.org/pvldb/vol17/p3731-schulze.pdf" target="_blank" rel="noopener noreferrer">https://vldb.org/pvldb/vol17/p3731-schulze.pdf</a> ；Vertica 的 Tuple Mover 见 A. Lamb et al. "The Vertica Analytic Database: C-Store 7 Years Later." PVLDB 5(12), 2012.</li>
<li id="ref-35">ClickHouse <code>src/Storages/MergeTree/MergeTreeSettings.cpp</code>（<code>index_granularity</code> 8192；<code>parts_to_throw_insert</code> 3000）.</li>
<li id="ref-36">ClickHouse Knowledge Base, "Too many parts". <a href="https://clickhouse.com/docs/knowledgebase/exception-too-many-parts" target="_blank" rel="noopener noreferrer">https://clickhouse.com/docs/knowledgebase/exception-too-many-parts</a></li>
<li id="ref-37">ClickHouse docs, "ReplacingMergeTree". <a href="https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree" target="_blank" rel="noopener noreferrer">https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree</a></li>
<li id="ref-38">A. Behm et al. "Photon: A Fast Query Engine for Lakehouse Systems." SIGMOD 2022. doi:10.1145/3514221.3526054</li>
<li id="ref-39">P. Pedreira et al. "Velox: Meta's Unified Execution Engine." PVLDB 15(12), 2022.</li>
</ol>
