---
title: SF100 基准测试
description: GooseDB 与 DuckDB 2.0.1 在 121 条 TPC-H 与 TPC-DS SF100 查询上的单机冷启动对比，包含历史运行、接近持平的查询、内存更高的查询与测试方法。
source: /benchmarks/index
---

<script setup>
import BenchmarkChart from '../../.vitepress/theme/components/BenchmarkChart.vue'
import BenchmarkHistory from '../../.vitepress/theme/components/BenchmarkHistory.vue'
import BenchmarkTable from '../../.vitepress/theme/components/BenchmarkTable.vue'
</script>

# SF100 基准测试

单机环境下对比 **TPC-H（22 条）与 TPC-DS（99 条）共 121 条 SF100 查询**，数据为本地 Zstandard 压缩 Parquet 文件；测试日期 **2026-12-08**，对比对象为 GooseDB（`50f6c53c`）与 DuckDB `2.0.1`。

对同一 DuckDB 基线的每次完整 121 条运行都会保留。历史图表按 GooseDB 提交顺序展示各次运行；选择一次运行，下方的汇总与逐条表格会切换到该次结果。默认显示最新一次运行，本页文字部分也以最新一次为准。

<BenchmarkHistory lang="zh" />

<BenchmarkChart lang="zh" :show-table-link="false" follow-history />

## 哪些查询优势很小

在最新一次运行（`50f6c53c`）中，按中位数计，GooseDB 在全部 121 条查询上都快于 DuckDB 2.0.1（TPC-H 22/22，TPC-DS 99/99）。总耗时为 **140.5 s 对 201.3 s**（`0.70×`），逐条耗时比的几何平均为 `0.68×`。

但这并不是全面领先。有 4 条查询的中位数差距不到 1%，处于运行间噪声范围内，应视为持平：

| 查询 | GooseDB 中位数 | DuckDB 中位数 | 配对比值 |
| --- | ---: | ---: | ---: |
| `DS01` | 216.8 ms | 216.8 ms | `0.999×` |
| `DS11` | 1,577.5 ms | 1,584.8 ms | `0.999×` |
| `DS97` | 1,503.7 ms | 1,506.2 ms | `0.997×` |
| `DS75` | 2,514.9 ms | 2,535.6 ms | `0.992×` |

按单组配对计，365 组中有 5 组 GooseDB 慢于 DuckDB，全部出自这 4 条查询。其中 2 组来自 `DS97`（`1.18×` 与 `1.04×`）；其余 3 条查询各有 1 组较慢，最多慢 `1.03×`。在下方表格中点击 **接近持平** 即可逐条查看。

## 哪些查询内存更高

整体峰值内存更低（几何平均为 DuckDB 的 `0.50×`），但有 7 条查询的 GooseDB 峰值 RSS 中位数高于 DuckDB：

| 查询 | GooseDB 峰值 RSS | DuckDB 峰值 RSS |
| --- | ---: | ---: |
| `DS75` | 4.18 GiB | 2.92 GiB |
| `DS51` | 4.92 GiB | 4.58 GiB |
| `DS97` | 3.48 GiB | 3.08 GiB |
| `DS22` | 1.45 GiB | 1.24 GiB |
| `DS88` | 1.38 GiB | 0.75 GiB |
| `Q04` | 1.07 GiB | 1.00 GiB |
| `DS86` | 0.75 GiB | 0.61 GiB |

在下方表格中点击 **内存更高** 即可列出这些查询。

## 测试方法

- **引擎版本**：GooseDB 修订版 `50f6c53c97367c02f5f430abe61e4c1dcb17a35d`（`pygoose`）对比 DuckDB `2.0.1`（`duckdb==2.0.1`）。
- **主机与资源上限**：单台 Linux 主机绑定 16 个物理核心（`taskset -c 0-30:2`），96 GiB cgroup `MemoryMax`，关闭 swap。两个引擎均配置 16 线程与 96 GiB 内存上限，全部 121 条查询均以 **0 字节落盘** 完成。
- **冷启动配对协议**：由 `scripts/bench/paired_cold.py` 驱动。每条查询在独立新建的隔离进程中跑 3 组交替冷启动配对（`goose → duck`、`duck → goose`、`goose → duck`）。每次执行前通过 `scripts/bench/cache_state.py` 调用 `posix_fadvise(POSIX_FADV_DONTNEED)` 驱逐全部输入 Parquet 页缓存，并用 `mincore()` 断言 `resident_input_bytes = 0`。`DS97` 跑了 5 组配对而非 3 组。单条查询耗时取该查询全部配对的中位数；总耗时为各查询中位数之和。
- **结果逐行校验**：全部 121 条查询经 `scripts/bench/check.py` 逐行核对输出一致（两个引擎均 `365/365` 组配对通过）。
- **测试边界**：仅覆盖单机本地 Zstandard Parquet；分布式集群基准尚未发布。

更早的运行使用相同的主机、资源上限与协议，每条查询 3 组配对（每次均 `363/363` 组通过校验）。`a80c653d` 一次没有记录测试日期，历史图表中显示的是其提交日期。

如需使用完全一致的脚本复现，并把结果加入 `docs/.vitepress/data/sf100-history/`，请参阅 [复现指南](/zh/benchmarks/reproduce)。

## 全部 121 条查询

表格跟随历史图表中选中的运行。展开某条查询的“历史”单元格，可查看它在每次运行中的耗时。

<BenchmarkTable lang="zh" />
