---
title: SF100 基准测试
description: GooseDB 与 DuckDB 2.0.1 在 AWS i8g.4xlarge（Graviton4）上 121 条 TPC-H 与 TPC-DS SF100 查询的单机冷启动对比，包含历史运行、内存更高的查询与测试方法。
source: /benchmarks/index
---

<script setup>
import BenchmarkChart from '../../.vitepress/theme/components/BenchmarkChart.vue'
import BenchmarkHistory from '../../.vitepress/theme/components/BenchmarkHistory.vue'
import BenchmarkTable from '../../.vitepress/theme/components/BenchmarkTable.vue'
</script>

# SF100 基准测试

单机环境下对比 **TPC-H（22 条）与 TPC-DS（99 条）共 121 条 SF100 查询**，数据为本地 Zstandard 压缩 Parquet 文件；测试日期 **2026-12-10**，主机为 AWS `i8g.4xlarge`（Graviton4，16 物理核、128 GiB 内存、AWS Nitro Gen3 本地 NVMe），对比对象为 GooseDB（`3ed2aecf`，零环境变量覆盖、默认 `GOOSE_LOCAL_IO=auto`）与 DuckDB `2.0.1`。

同一硬件上针对相同 DuckDB 基线的每次完整 121 条运行都会保留。历史图表按 GooseDB 提交顺序展示各次运行；选择一次运行，下方的汇总与逐条表格会切换到该次结果。默认显示最新一次运行，本页文字部分也以最新一次为准。此前在 Intel Xeon Platinum 8369B 主机上测得的 5 组早期运行（`a80c653d` 至 `259eb758`）已归档至 `docs/.vitepress/data/sf100-history/archive-ecs-xeon-8369b/`，以确保当前历史曲线严格同硬件可比。

<BenchmarkHistory lang="zh" />

<BenchmarkChart lang="zh" :show-table-link="false" follow-history />

## 121/121 全胜与最接近的查询

在最新一次运行（`3ed2aecf`）中，GooseDB 不仅在**全部 121 条查询的中位数上领先 DuckDB 2.0.1**（TPC-H 22/22、TPC-DS 99/99），在**全部 367/367 组独立交替配对中同样 0 负**，且没有任何查询落入 1% 噪声持平区间（0 条接近持平）。总耗时为 **93.8 s 对 156.4 s**（`0.600×`，整体快 `1.67×`），逐条耗时比的几何平均为 **`0.584×`**（快 `1.71×`）；总 CPU 耗时为 **1,177.5 核秒 对 1,882.0 核秒**（省 `37.4%` CPU，同时平均有效并发达到 `12.5` 核对比 DuckDB 的 `12.0` 核）。

最接近的 5 条查询仍保持 3%–9% 的领先幅度：

| 查询 | GooseDB 中位数 | DuckDB 中位数 | 配对比值 |
| --- | ---: | ---: | ---: |
| `Q16` | 414.4 ms | 425.4 ms | `0.969×` |
| `DS30` | 125.1 ms | 134.2 ms | `0.932×` |
| `DS83` | 140.0 ms | 149.9 ms | `0.930×` |
| `DS38` | 1,054.6 ms | 1,138.3 ms | `0.926×` |
| `DS97` | 1,210.9 ms | 1,334.4 ms | `0.907×` |

## 哪些查询内存更高

整体峰值内存更低（几何平均为 DuckDB 的 `0.54×`；全场最高单查询 RSS 为 `7.33 GiB` 对 DuckDB 的 `19.66 GiB`，均出现在 `DS67`），但有 4 条查询的 GooseDB 峰值 RSS 中位数高于 DuckDB：

| 查询 | GooseDB 峰值 RSS | DuckDB 峰值 RSS |
| --- | ---: | ---: |
| `DS75` | 3.91 GiB | 2.56 GiB |
| `DS15` | 0.37 GiB | 0.27 GiB |
| `DS10` | 0.39 GiB | 0.36 GiB |
| `DS99` | 0.31 GiB | 0.29 GiB |

在下方表格中点击 **内存更高** 即可列出这些查询。

## 测试方法

- **引擎版本**：GooseDB 修订版 `3ed2aecf29a2da4d90f41dfe898012e665b0ffa1`（`pygoose`，默认配置、零环境变量覆盖）对比 DuckDB `2.0.1`（`duckdb==2.0.1`）。
- **主机与资源上限**：单台 AWS `i8g.4xlarge` 实例（AWS Graviton4 / Neoverse-V2，16 个物理核心、每核 1 线程、128 GiB 内存、AWS Nitro Gen3 本地 NVMe + XFS、Ubuntu 24.04 Linux 7.0、关闭 swap）。两个引擎均配置 16 线程与 96 GiB 内存上限，全部 121 条查询均以 **0 字节落盘** 完成。
- **冷启动配对协议**：由 `scripts/bench/paired_cold.py` 驱动。每条查询在独立新建的隔离进程中跑 3 组交替冷启动配对（`goose → duck`、`duck → goose`、`goose → duck`）。每次执行前通过 `scripts/bench/cache_state.py` 调用 `posix_fadvise(POSIX_FADV_DONTNEED)` 驱逐全部输入 Parquet 页缓存，并用 `mincore()` 断言 `resident_input_bytes = 0`。`DS67` 与 `DS97` 跑了 5 组配对而非 3 组（共 `367` 组配对）。单条查询耗时取该查询全部配对的中位数；总耗时为各查询中位数之和。
- **结果逐行校验**：全部 121 条查询经 `scripts/bench/check.py` 逐行核对输出一致（两个引擎均 `367/367` 组配对通过）。
- **测试边界**：仅覆盖单机本地 Zstandard Parquet；分布式集群基准另行发布。

当前活跃的三次运行（`2928c9eb`、`3e6885b8` 与 `3ed2aecf`）使用完全一致的 `i8g.4xlarge` 硬件、资源上限与 `367/367` 配对协议。此前在 Intel Xeon Platinum 8369B 上测得的五次历史运行（`a80c653d` 至 `259eb758`）完整归档在 `docs/.vitepress/data/sf100-history/archive-ecs-xeon-8369b/`。

如需查看真实 20 ms SF100 采样下的算子吞吐率与逐线程 CPU 时间轴，请打开交互式 [执行数据流回放](/zh/benchmarks/flow)（[TPC-H Q9](/zh/benchmarks/flow?query=q9) · [TPC-H Q1](/zh/benchmarks/flow?query=q1)）。如需使用完全一致的脚本复现，并把结果加入 `docs/.vitepress/data/sf100-history/`，请参阅 [复现指南](/zh/benchmarks/reproduce)。

## 全部 121 条查询

表格跟随历史图表中选中的运行。展开某条查询的“历史”单元格，可查看它在每次运行中的耗时。

<BenchmarkTable lang="zh" />
