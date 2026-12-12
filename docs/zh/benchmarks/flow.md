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

基于 SF100 实测 **TPC-H Q9**（PR #251 修复前后 20 ms 逐线程采样）与 **TPC-H Q1** 采样轨迹（`goose-flow-v0` JSONL）的交互式回放，支持直接拖放或加载本地 `.jsonl` 文件查看任意查询。

<FlowReplay lang="zh" />

## 视图说明

- **算子数据流 DAG**：主探测流水线从左向右流动，虚线 Build 流水线堆叠在对应 `HashJoin` 上方。边宽与边上标注直接展示上游瞬时流速（`bytes_out/s`）；悬停查看摘要，点击任意算子可展开每个 worker 的原始累计计数与瞬时速率。
- **同步时间轴进度条**：单 worker 轨迹直接将存储层内存条形时间轴（透明度 = `cpu_busy`）嵌入播放进度条；加载多 worker 轨迹时会在 DAG 下方展开完整的多 worker 泳道。点击或拖动时间轴即可同步定位。
- **缺口不插值与来源标识**：超过 `1.5 × sample_ms` 的采样空窗以斜线纹理渲染，缺口后首帧速率显示为 `—`。预置 Q9（#251 修复前后 20 ms 采样）与 Q1 均为 SF100 真实采样（`"synthetic": false`）；加载 `"synthetic": true` 模拟文件时会自动显示 `SYNTHETIC` 警告横幅。

## 录制本地轨迹

同时设置采样周期（毫秒）与输出路径即可将任意本地查询录制为 `.flow.jsonl` 轨迹（离线硬件火焰图与算子耗时剖析详见 [性能剖析与可观测性](/zh/guide/profiling)）：

```sh
# 以 20 ms 周期录制算子流量与逐线程热度（goose-flow-v0 JSONL）
GOOSE_FLOW_SAMPLE_MS=20 GOOSE_FLOW_SAMPLE_OUT=trace.jsonl goose sql "CALL tpch(9)"
# 将生成的 trace.jsonl 直接拖入上方画布或点击“加载 .jsonl”即可回放
```
