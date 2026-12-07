---
title: 什么是 GooseDB？
description: GooseDB 的定位、三种运行形态与文档结构导览。
source: /guide/index
---

# 什么是 GooseDB？

GooseDB 是使用 Rust 编写、采用 Apache-2.0 协议的开源分析型 SQL 引擎。它直接查询放在原地的 Parquet、Iceberg、CSV/TSV、JSON Lines 与 `.goose` 文件——无论数据在本地磁盘还是对象存储（S3、GCS、Azure、HTTP）——不需要先导入，也不依赖常驻元数据守护进程。

同一套 SQL 语义、优化器与向量化算子可在命令行、进程内嵌库和无状态分布式集群中一致运行。每条查询都可以设置内存上限、扫描字节预算与截止时间，内存不足时自动落盘继续执行。

## 三种运行形态

| 运行形态 | 入口 | 适用场景 |
| --- | --- | --- |
| **本地 CLI 与 REPL** | `goose` / `goose sql` | 本地文件探索、多源关联、`.goose` 工作集、性能剖析与 `Goosefile` 工作流 |
| **进程内嵌入（Python / Rust / C ABI）** | `import pygoose` / `goose-dataframe`（`goose.h`） | 零 Python 第三方依赖的进程内查询与并发会话，Apache Arrow C Stream 零拷贝输出 |
| **无状态集群与客户端** | `goose serve` + `goose worker` / Python、TS、Go 客户端 | 共享 HTTP `/api/v1/jobs` 网关、弹性 Worker 扩缩容（支持缩到零）与内置 Web Console |

## 文档结构

- **[指南（Guide）](/zh/guide/quickstart)** — 面向任务的操作指南，涵盖安装上手、CLI/REPL、内存与落盘限额、语言嵌入与集群部署。
- **[参考手册（Reference, EN）](/reference/)** — 完整、扁平的规格查阅，包括 SQL 类型与规则、Workspace DSL、文件格式、HTTP API、监控指标、Web Console 与术语表。
- **[架构（Architecture, EN）](/architecture/)** — 内部设计、Crate 边界、查询生命周期、落盘机制、分布式调度与安全边界。
- **[基准测试（Benchmarks）](/zh/benchmarks/)** — 单机 SF100（121 条 TPC-H + TPC-DS 查询）对比 DuckDB 2.0.1 的完整数据、方法与复现脚本。
- **[博客（Blog）](/zh/blog/)** — 版本公告、工程深入解析与基准复盘。

## 下一步

- [快速上手](/zh/guide/quickstart) · [SF100 基准测试](/zh/benchmarks/) · [复现指南](/zh/benchmarks/reproduce)
- [Python (`pygoose`) (EN)](/guide/embed/python) · [C ABI 与 Rust (EN)](/guide/embed/c-abi-and-rust) · [TypeScript 与 Go 客户端 (EN)](/guide/embed/sdks)
- [Coordinator 与 Worker (EN)](/guide/cluster/coordinator-and-workers) · [参考手册 (EN)](/reference/) · [架构总览 (EN)](/architecture/)
