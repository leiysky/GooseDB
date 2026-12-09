---
title: "单机性能 Part 1：SF100 上的 121 道题 vs DuckDB"
date: 2026-12-08
order: 6
author: [goosedb-team]
hideAuthor: true
editorial: true
readingTime: "10 分钟阅读"
tags: [benchmarks, performance, execution]
summary: "一台 AWS i8g.4xlarge（Graviton4，16 物理核），TPC-H + TPC-DS SF100 全部 121 道题：GooseDB 93.8 秒，DuckDB 2.0.1 156.4 秒，121 题与全部 367 组配对全胜，峰值内存约一半。时间花在哪、内存为什么少，以及标题之外的边界。"
translation: /blog/2026/single-node-performance
outline: [2, 3]
aside: true
sidebar: false
prev:
  text: "1/16 个核，是谁在跑"
  link: /zh/blog/2026/thread-heat
next:
  text: "Shuffle 压缩这笔账"
  link: /zh/blog/2026/shuffle-compression
---

我们在一台 16 物理核 AWS `i8g.4xlarge`（Graviton4 + AWS Nitro Gen3 本地 NVMe）上把 TPC-H 的 22 道题和 TPC-DS 的 99 道题全部跑了一遍，SF100，GooseDB 对 DuckDB 2.0.1，冷读，每道题 3 对交替运行。把每道题的中位数加起来，GooseDB 用了 **93.8 秒**，DuckDB 用了 **156.4 秒**。整体快 1.67×，墙钟时间少 40%。

*（2026-12-10 更新：数据与图表已切换为 AWS `i8g.4xlarge` Graviton4 上提交 `3ed2aecf` 的最新权威实测，包含默认开启的 Linux `io_uring` + 冷热自适应 `O_DIRECT`。早期在 Intel Xeon Platinum 8369B 上采集的 5 组历史快照完整归档在 `docs/.vitepress/data/sf100-history/archive-ecs-xeon-8369b/`。）*

千里之行，始于足下。这是性能系列的 Part 1，只讲一台机器；机器多起来之后会怎样，留给 Part 2。

## 先看结果

| | GooseDB | DuckDB 2.0.1 | GooseDB / DuckDB |
|---|---:|---:|---:|
| 121 道题总耗时 | 93.8 s | 156.4 s | 0.60× |
| TPC-H（22 道） | 31.8 s | 42.3 s | 0.75× |
| TPC-DS（99 道） | 62.0 s | 114.1 s | 0.54× |
| 逐题几何平均 | | | 0.58× |
| 中位数更快的题数 | 121 / 121 | 0 / 121 | |
| 独立交替配对获胜组数 | 367 / 367 | 0 / 367 | |
| CPU 总耗时 | 1,178 核·秒 | 1,882 核·秒 | 0.63× |
| 峰值 RSS 几何平均 | | | 0.54× |
| 峰值 RSS 逐题中位数 | 349 MiB | 708 MiB | |
| 峰值 RSS 不高于 DuckDB 的题数 | 117 / 121 | | |
| 结果一致 | 367 / 367 次 | | |

逐题的比值从 0.07×（TPC-DS Q88，0.26 秒对 3.47 秒）一直到 0.97×（TPC-H Q16，0.41 秒对 0.43 秒）。完整的逐题表格、历次运行和趋势小图都在 [Benchmarks 页面](/zh/benchmarks/)上。

<PerfRatioWidget>

图 1　每道题 GooseDB 墙钟时间中位数除以 DuckDB 的中位数，从赢得最多到最少排列。纵轴是对数坐标，1.0 的虚线表示两边一样快。方块是 TPC-H，圆点是 TPC-DS；标了名字的是正文里讲到的几道题。

</PerfRatioWidget>


把整套基准刚搬到 AWS `i8g.4xlarge` 时（`2928c9eb`），GooseDB 用了 117.4 秒，还有 15 道题慢于 DuckDB；去掉仅针对 x86 的 probe 分叉并并行化整数 Bloom 构建后（`3e6885b8`），降到 111.2 秒、剩 10 道；加上 Linux `io_uring` + 冷热自适应 `O_DIRECT` 与 1-morsel 预读后（`3ed2aecf`），又砍掉 17.4 秒来到 93.8 秒，直接实现 121/121 全胜。这篇重点讲的还是执行器与优化器本身省出来的核心差距，不只是 I/O 层。

## 怎么测的

测法本身已经有[单独一篇](/zh/blog/2026/benchmark-faster)讲得很细了，这里只列要点：

- **机器**：AWS `i8g.4xlarge`（AWS Graviton4 / Neoverse-V2，16 个物理核、每核 1 线程、128 GiB 内存、AWS Nitro Gen3 本地 NVMe + XFS，Ubuntu 24.04 Linux 7.0，不开 swap）
- **配置**：两边都是 16 线程、96 GiB 内存上限，零环境变量覆盖（默认 `GOOSE_LOCAL_IO=auto`）。DuckDB 通过 `read_parquet` 建 view 读 Parquet，关掉 temp directory。所有题两边都没有 spill 过一个字节
- **数据**：TPC-H 和 TPC-DS SF100，本地 Zstandard Parquet 文件
- **冷读**：每次运行前用 `posix_fadvise(DONTNEED)` 把所有输入文件踢出 page cache，再用 `mincore()` 确认驻留字节为 0；每次运行都是新进程
- **配对**：每道题 3 对交替运行（GooseDB→DuckDB、DuckDB→GooseDB、GooseDB→DuckDB），取中位数，总耗时是中位数之和。噪声比较大的 TPC-DS Q67 和 Q97 跑了 5 对
- **计时口径**：从提交 SQL 到最后一行回到 Python，两边一致
- **结果比对**：每次运行的输出都和另一个引擎逐行比对（绝对误差 1e-9，相对误差 1e-10），367 对全部一致

版本：GooseDB `3ed2aecf`，DuckDB `2.0.1`（PyPI）。测试脚本就在仓库里，[复现指南](/zh/benchmarks/reproduce)里有完整步骤。

## 少干了活，现在 I/O 并发也追上来了

拿每个引擎的 CPU 总耗时除以墙钟总耗时，得到平均同时在用的核数：**GooseDB 12.5 个，DuckDB 12.0 个**。在上 `io_uring` 之前，GooseDB 的平均有效核数一直低于 DuckDB，因为同步缓冲 `pread` 会卡住冷扫描线程；上了 `io_uring` + `O_DIRECT` 之后，GooseDB 的核心利用率反超了一点，同时总 CPU 耗时依然比 DuckDB **少了 37%**（1,178 对 1,882 核·秒）。121 道题里有 113 道，GooseDB 用的 CPU 比 DuckDB 少。

核心差距依然来自一条查询最终变成了多少活：一张表扫几遍，多少行进了 hash table，一路上解码、拷贝了多少字节。下面挑 5 道题，各代表一种模式。

<PerfWorkWidget>

图 2　下面要讲的 5 道题，两个引擎各自的墙钟时间中位数和 CPU 时间中位数（所有线程的 user + system）。CPU 时间和墙钟时间大致同步变短：省下的时间是少干的活，不是多用的核。

</PerfWorkWidget>


### TPC-DS Q88：扫 1 遍，不是 8 遍

<details class="blog-sql">
<summary>查看 SQL</summary>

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

Q88 是 8 个标量子查询 cross join 在一起。每个子查询都在数 `store_sales` join 同样三张维度表、同样的门店和家庭条件下的行数，只是时间窗口各差半小时。照字面执行，就是把整个 benchmark 里最大的那张表扫 8 遍。

我们本来就有一条优化规则：同一个 scan 上的多个标量聚合合并成一次 scan，每个原来的聚合带上自己那部分条件，变成一个 `CASE WHEN`。但 Q88 一直没触发它，原因有点好笑：共享的家庭条件里有一句写的是 `hd_vehicle_count <= 4+2`。常量没折叠之前，在规则眼里这 8 个分支长得不一样（是的，就差一个加法）。先做常量折叠，再把 8 个分支共有的条件提到一个外层 filter 上，让它能下推到 scan 和 join，Q88 就变成了对 `store_sales` 扫 1 遍、同时算 8 个带条件的 count。

结果：**0.26 秒对 3.47 秒**，3.1 对 34.8 核·秒，峰值内存 0.15 GiB（DuckDB 0.69 GiB）。TPC-DS Q28 是同一个模式，6 个聚合分支在 `store_sales` 上按不同的数量和价格区间统计，0.76 秒对 3.66 秒。

### TPC-DS Q78：没人要的分组就别聚合了

<details class="blog-sql">
<summary>查看 SQL</summary>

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

Q78 把门店、网店、目录三条渠道的销售分别按年、商品、客户聚合，然后拿门店的结果去 left join 另外两边，最后只留下网店或目录数量大于 0 的行。贵的是门店那一侧的聚合：行多，分组也多。

最后那个 filter 会把两个 left join 都没匹配上的行全部丢掉。也就是说，一个门店分组的 key 如果在网店和目录两边都不存在，它不可能出现在结果里，那就没必要聚合它。于是我们在门店侧的 hash aggregation 下面插一个基于分组 key 的 semi-filter：只有 key 在另外两张表里至少出现一次的行才往上走。这一步只在引擎能证明"提前丢掉这些分组不会藏住任何东西"时才做，比如原本会在 `SUM` 上报出来的溢出错误。

结果：**2.19 秒对 3.51 秒**，峰值内存 5.30 GiB 对 15.27 GiB，因为大部分分组根本没在 hash table 里占过位置。

### TPC-H Q21：两个 EXISTS，一遍搞定

<details class="blog-sql">
<summary>查看 SQL</summary>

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

Q21 找的是这样的供应商：某个订单里它发货晚了，同一个订单还有别的供应商发过货（`EXISTS`），但别的供应商都没晚（`NOT EXISTS`）。两个检查都要回头看 `lineitem`，按订单关联。直来直去的计划会在 `lineitem` 上建两个 hash table，一个检查一个。

可以看到，两个检查关联的是同一个订单、比较的是同一个供应商列，只是过滤条件不同。我们把它们融合成一次 scan 上的一次 build，每个订单只留一个很小的状态：分别对"所有行"和"只看晚到的行"，记下见过的供应商是正好一个还是不止一个。两个检查都从这个状态里直接回答，不用第二个 hash table，也不用再扫一遍 `lineitem`。

结果：**3.60 秒对 4.26 秒**，33.9 对 54.7 核·秒。（再早一些它要跑 13 秒，因为内存准入检查拒绝在小的一侧 build，结果引擎在 `lineitem` 上 build 了。那个问题早就修了。）

### TPC-H Q01：没有计划上的捷径

<details class="blog-sql">
<summary>查看 SQL</summary>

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

Q01 是最老实的一道。扫 `lineitem`，按一个日期过滤，4 个分组上算 8 个聚合。没有 join 可以重排，也没有重复的 scan 可以共享，比的纯粹是解码和算术的吞吐。很长一段时间里它都是我们输的那道：上一次全量运行还是 2.34 秒对 2.03 秒。

起作用的改动在 Parquet 解码器和聚合里。解码这边，字典编码的 run 按批 gather，`Decimal128` 在一个融合的循环里解码，不再经过中间 vector。聚合这边，像 `SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax))` 这种分组很少的表达式，直接在 64 位整数上一遍算完。128 位的路径还在，快速循环一边算一边检查数值范围；遇到太宽的值、NULL 或者不认识的编码，就不动累加器，整批退回通用路径。

结果：**1.46 秒对 1.92 秒**，21.0 对 26.6 核·秒——在 `3e6885b8` 上还是 1.76 秒，换上 Linux `io_uring` + `O_DIRECT` 消除 page cache 预读阻塞后又快了 17%（见 [prefetch 那篇的 2026-12-10 后续更新](/zh/blog/2026/prefetch)）。

### TPC-DS Q67：大 join 上的 rollup

<details class="blog-sql">
<summary>查看 SQL</summary>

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

Q67 是 8 个分组列上的 `ROLLUP`，上面再套一个 `rank()` 窗口。它是 DuckDB 在整套题里最慢的一道，也是两边最吃内存的一道。

这里改了两件事。部分 rollup 现在按字典编码分组，而不是拿完整字符串当 key，多列 key 打包成定长整数。窗口算子缓存输入时只留一份拷贝，不再存重复的，峰值内存跟着降下来。更早之前我们还去掉了一把大部分 worker 线程都在等的锁（找这种问题，[线程热力图](/zh/blog/2026/thread-heat)就是干这个的）。

结果：**3.24 秒对 6.81 秒**，36.9 对 97.7 核·秒，峰值内存 7.33 GiB 对 19.66 GiB。

## 内存为什么只用一半

121 道题上，GooseDB 峰值 RSS 和 DuckDB 之比的几何平均是 0.54×，有 117 道不高于 DuckDB。差距最大的几道：

| 题 | GooseDB 峰值 | DuckDB 峰值 |
|---|---:|---:|
| TPC-DS Q14 | 0.47 GiB | 8.44 GiB |
| TPC-DS Q23 | 2.86 GiB | 15.53 GiB |
| TPC-DS Q78 | 5.30 GiB | 15.27 GiB |
| TPC-DS Q67 | 7.33 GiB | 19.66 GiB |
| TPC-H Q18 | 1.42 GiB | 7.36 GiB |
| TPC-DS Q95 | 0.58 GiB | 4.05 GiB |

<PerfMemoryWidget>

图 3　每道题的峰值 RSS 中位数，横轴 DuckDB，纵轴 GooseDB，都是对数坐标。在实线下方的点，GooseDB 用的内存更少；在虚线下方，不到一半。有 4 道题在实线上方，差距最大的是 TPC-DS Q75，后面会讲。

</PerfMemoryWidget>


大部分原因和 CPU 是同一个故事：进到占内存地方的行变少了。运行时 join filter 在 scan 上就把行丢掉，根本到不了 hash table；先聚合再 join，hash table 里装的是几十万个分组，而不是几亿行。上面 Q78 的 semi-filter 和 Q88 的融合 scan，省时间和省内存是同一个原因。

剩下的是表示方式：留下来的每一行，少存一点。

- **能重算的就别存。** 分区 hash aggregation 以前会给多列 key 的每一行都暂存一个 8 字节的 hash。对定长 key，现在改成合并时重算；TPC-DS Q97（5,530 万行）光这部分暂存就有约 440 MB
- **存编码，不存字符串。** 像 Q67 那样按字典编码和打包后的整数 key 分组，宽字符串就不会进 hash table
- **大小刚好的 bitset。** 整数 key 上的 semi / anti join，用 key 范围上的 bitset 判断是否存在。TPC-H Q04 需要 71.5 MiB，刚好超过 64 MiB 的上限，于是退回到一个大得多的通用结构。把上限对齐之后，Q04 压到了 0.47 GiB（DuckDB 0.83 GiB）

## 标题没告诉你的

**有 4 道题内存更高。** 唯一差距明显的是 TPC-DS Q75（GooseDB 3.91 GiB 对 DuckDB 2.56 GiB；另外 `DS15`、`DS10`、`DS99` 三道小查询高出 20–100 MiB，均在 0.40 GiB 以内）。Q75 的原因在于 jemalloc 默认 5 秒 decay 会暂时留住刚释放的页而不是立刻还给操作系统。让 jemalloc 更早还页之前测过，代价不小：decay 设成 1 秒会让 Q67 慢 8.3%，立刻归还则慢 84%。因此继续保留默认 5 秒，并把 Q75 留在公开追踪列表里。

**少数查询的领先仍是微弱个位数。** 在 `3ed2aecf` 上，GooseDB 赢下了全部 121 道中位数以及全部 367/367 组独立配对、且没有 1% 内的平局，但最接近的 TPC-H Q16 依然只有 0.414 秒对 0.425 秒（`0.969×`），紧随其后的是 `DS30`（`0.932×`）、`DS83`（`0.930×`）和 `DS38`（`0.926×`）。

**一台机器、一份数据、一个 DuckDB 版本。** 本地 NVMe、冷读、16 线程、内存给够、不 spill。换成对象存储、热缓存或者更紧的内存预算，结果都会不一样，这些这篇都没测。DuckDB 除了线程数、内存上限和 temp directory 之外都是默认配置。

**这 121 道题我们看得非常仔细。** 上面每个改动都是通用的改写或执行路径，带语义检查和差分正确性测试。但它们确实是对着这些 workload 做 profile 找出来的，所以在没研究过的查询上，领先幅度大概率会比 1.67× 小。

## 下一步：不止一台机器

这篇里所有东西都跑在一台机器的一个进程里。GooseDB 也能把同样的计划分到多个无状态 worker 上执行，接下来自然要问：2 台、4 台、8 台的时候这些数字会怎样，到了 SF1000 又会怎样。这是 Part 2 的内容，敬请期待。

<p class="blog-foot">测试环境：AWS <code>i8g.4xlarge</code>（AWS Graviton4 / Neoverse-V2，16 个物理核，128 GiB 内存，AWS Nitro Gen3 本地 NVMe + XFS，Ubuntu 24.04 Linux 7.0，无 swap）。GooseDB <code>3ed2aecf</code>（<code>pygoose</code>，默认 <code>GOOSE_LOCAL_IO=auto</code>，零环境变量覆盖），DuckDB 2.0.1，两边都是 16 线程、96 GiB 内存上限。TPC-H + TPC-DS SF100，本地 Zstandard Parquet，共 121 题；冷读并用 <code>mincore()</code> 验证；每题 3 对交替运行（TPC-DS Q67、Q97 为 5 对），取中位数；367/367 次结果一致，0 字节 spill。早期 Intel Xeon Platinum 8369B 快照归档在 <code>docs/.vitepress/data/sf100-history/archive-ecs-xeon-8369b/</code>。CPU 时间是进程所有线程的 user + system 时间；峰值 RSS 是进程的最高水位（<code>ru_maxrss</code>）。</p>
