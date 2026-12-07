---
title: SF100 基准测试
description: GooseDB 与 DuckDB 2.0.1 在 121 条 TPC-H 与 TPC-DS SF100 查询上的单机冷启动对比，包含全部 18 条较慢查询与测试方法。
source: /benchmarks/index
---

<script setup>
import BenchmarkChart from '../../.vitepress/theme/components/BenchmarkChart.vue'
import BenchmarkTable from '../../.vitepress/theme/components/BenchmarkTable.vue'
</script>

# SF100 基准测试

单机环境下对比 **TPC-H（22 条）与 TPC-DS（99 条）共 121 条 SF100 查询**，数据为本地 Zstandard 压缩 Parquet 文件；测试日期 **2026-12-07**，对比对象为 GooseDB（`bb209dd6`）与 DuckDB `2.0.1`。

<BenchmarkChart lang="zh" :show-table-link="false" />

## 哪些查询较慢

GooseDB 并非每条查询都更快。在 121 条查询中，有 **18 条慢于 DuckDB 2.0.1**（TPC-H 2 条：`Q01`、`Q22`；TPC-DS 16 条）。

其中 8 条慢了 10% 以上且差距超过 100 ms：`DS75`（`1.11×`，`+275 ms`）、`Q01`（`1.15×`，`+308 ms`）、`DS04`（`1.16×`，`+494 ms`）、`DS74`（`1.20×`，`+273 ms`）、`DS02`（`1.26×`，`+186 ms`）、`DS11`（`1.35×`，`+547 ms`）、`DS47`（`1.38×`，`+556 ms`）与 `DS39`（`1.38×`，`+101 ms`）。在下方表格中点击 **较慢 (18)** 即可逐条检查它们的耗时与内存占用。

## 测试方法

- **引擎版本**：GooseDB 修订版 `bb209dd6837ad37f624b035d080559b421209ad1`（`pygoose`）对比 DuckDB `2.0.1`（`duckdb==2.0.1`）。
- **主机与资源上限**：单台 Linux 主机绑定 16 个物理核心（`taskset -c 0-30:2`），96 GiB cgroup `MemoryMax`，关闭 swap。两个引擎均配置 16 线程与 96 GiB 内存上限，全部 121 条查询均以 **0 字节落盘** 完成。
- **冷启动配对协议**：由 `scripts/bench/paired_cold.py` 驱动。每条查询在独立新建的隔离进程中跑 3 组交替冷启动配对（`goose → duck`、`duck → goose`、`goose → duck`）。每次执行前通过 `scripts/bench/cache_state.py` 调用 `posix_fadvise(POSIX_FADV_DONTNEED)` 驱逐全部输入 Parquet 页缓存，并用 `mincore()` 断言 `resident_input_bytes = 0`。单条查询耗时取 3 次冷启动中位数；总耗时为各查询中位数之和。
- **结果逐行校验**：全部 121 条查询经 `scripts/bench/check.py` 逐行核对输出一致（`363/363` 次全部通过）。
- **测试边界**：仅覆盖单机本地 Zstandard Parquet；分布式集群基准尚未发布。

如需使用完全一致的脚本复现并重新导出 `docs/.vitepress/data/sf100-bb209dd6.json`，请参阅 [复现指南](/zh/benchmarks/reproduce)。

## 全部 121 条查询

<BenchmarkTable lang="zh" />
