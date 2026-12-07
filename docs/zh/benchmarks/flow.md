---
title: 执行数据流（预览）
description: GooseDB 算子执行 DAG 与多 Worker 存储层泳道同步回放，支持 goose-flow-v0 JSONL 采样格式与本地文件加载。
source: /benchmarks/flow
aside: false
pageClass: flow-replay-page
---

<script setup>
import FlowReplay from '../../.vitepress/theme/components/FlowReplay.vue'
</script>

# 执行数据流（预览）

本页面以 `goose-flow-v0` JSONL 采样格式驱动，将 GooseDB 的**算子流水线 DAG** 与 **Worker 存储层泳道**绑定在同一条时间轴上同步回放。预置 **TPC-H Q1**（SF100 实测，4 个算子）与 **TPC-H Q9**（SF100 实测，15 个算子、7 条流水线与 4 路 Probe Join）两组真实执行轨迹，也支持直接拖放或加载本地 `.jsonl` 采样文件。

<FlowReplay lang="zh" />

## 视图说明

- **上方算子 DAG**：主探测流水线从左向右流动，各条 Build 流水线从上方汇入对应的 `HashJoin`，pipeline breaker 边界一目了然。边的粗细映射上游算子当前字节出速（`bytes_out/s`），节点底部的进度条表示累计完成比例；点击任意节点可固定查看每个 worker 的原始累计计数与相邻采样瞬时速率。
- **下方 Worker 存储层泳道**：每个 worker 占一行，色块按存储层身份色区分——**内存预留（pool reserved）**（蓝色，`MemoryPool` 预留字节，不含扫描缓冲与进程 RSS）、**本地盘 / 落盘**（琥珀色）、**S3 读取**（青色）；块高表示数据量，透明度表示 `cpu_busy` 吞吐密度。在泳道任意位置点击或拖动即可与上方 DAG 同步定位时间轴。
- **缺口不插值**：当相邻样本间隔超过 `1.5 × sample_ms` 时，以斜线纹理渲染采样缺口，缺口后的首帧速率显示为 `—`，绝不跨缺口插值。查询中途采样为无锁非原子快照，查询结束时总行数与总字节数严格守恒。
- **数据来源标识**：预置的 Q1 / Q9 为 SF100 真实采样文件（`"synthetic": false`，commit `9045d839`），顶部显示「实测采样」徽章；若加载包含 `"synthetic": true` 的模拟文件，顶部会自动显示 `SYNTHETIC` 警告横幅。
