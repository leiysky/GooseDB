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

本页面以 `goose-flow-v0` JSONL 采样格式驱动，将 GooseDB 的**算子流水线 DAG** 与 **Worker 存储层泳道**绑定在同一条时间轴上同步回放。可在 **TPC-H Q1**（单表扫描加聚合）与 **TPC-H Q9**（20 个算子、5 条 Build 流水线与 5 路 Probe Join）之间切换，或直接拖放/加载本地 `.jsonl` 实测采样文件。

<FlowReplay lang="zh" />

## 视图说明

- **上方算子 DAG**：主探测流水线从左向右流动，各条 `HashBuild` 流水线垂直汇入对应的 `HashJoin`，pipeline breaker 边界一目了然。边的粗细映射当前聚合字节吞吐（`bytes_out/s`），节点底部的进度条表示累计完成比例；点击任意节点可固定查看每个 worker 的原始累计计数与相邻采样瞬时速率。
- **下方 Worker 存储层泳道**：每个 worker 占一行，色块按存储层身份色区分——**内存**（蓝色）、**本地盘 / 落盘**（琥珀色）、**S3 读取**（青色）；块高表示数据量，透明度表示 `cpu_busy` 吞吐密度。在泳道任意位置点击或拖动即可与上方 DAG 同步定位时间轴。
- **缺口不插值**：当相邻样本间隔超过 `1.5 × sample_ms` 时，以斜线纹理渲染采样缺口，缺口后的首帧速率显示为 `—`，绝不跨缺口插值。
- **数据来源标识**：预置的 Q1 / Q9 演示文件头包含 `"synthetic": true`，顶部会显式展示模拟数据横幅；一旦加载实测采样文件（`"synthetic": false` 或省略该字段），横幅会自动消失。
