---
title: 什么是 GooseDB？
description: GooseDB 的零 I/O 确定性内核架构、三种运行形态与中文文档导览。
---

# 什么是 GooseDB？

GooseDB 是使用 Rust 编写、采用 Apache-2.0 许可证的开源分析型 SQL 引擎。它以单一确定性的零 I/O 关系代数与向量化执行内核为基础，直接就地查询本地磁盘与云对象存储上的 Apache Parquet、Apache Iceberg、CSV/TSV、JSON Lines 与 `.goose` 数据，无需预先导入或部署常驻元数据守护进程。

从笔记本电脑上的 Python 进程内嵌入（`pygoose`）与命令行工具（`goose`），到按需水平扩缩的无状态 Worker 集群，所有部署形态共享同一套 SQL 方言、代价优化器与内存治理机制。

## 三种运行形态

GooseDB 将同一套解析、优化与向量化算子封装为三种部署入口，确保查询结果在单机与分布式环境下严格一致。

| 运行形态 | 入口 | 适用场景 |
| --- | --- | --- |
| **本地 CLI 与交互式 REPL** | `goose` / `goose sql` | 本地文件与对象存储探索、多源关联、`.goose` 工作集、性能剖析与 `Goosefile` 工作流 |
| **进程内嵌入** | `import pygoose` / `goose-dataframe` / `goose.h` | 零第三方 Python 依赖的进程内 SQL 执行、多租户并发会话与 Apache Arrow C Stream 零拷贝交换 |
| **无状态集群与客户端** | `goose serve` + `goose worker` / Python、TypeScript、Go 客户端 | 共享 HTTP `/api/v1/jobs` 网关、弹性无状态 Worker 扩缩容与内置单文件离线 Web Console |

## 核心架构特性

GooseDB 在模块边界、存储凭证与资源调度上执行严格的工程约束，使嵌入式进程与共享集群具备可预期的运行边界。

- **零 I/O 确定性内核**：解析、类型绑定、代价优化与向量化执行算子与底层存储完全解耦；所有文件编解码、缓存与对象存储访问均隔离在 `goose-io` 中。
- **开放湖仓与显式安全边界**：原生支持 Parquet 与 Apache Iceberg 读写，默认拒绝隐式读取宿主机环境凭证或云主机元数据服务，所有外部凭证均通过 `Goosefile` 显式按前缀授权。
- **受控资源与外部落盘**：每条查询均可配置独立的内存上限、扫描字节预算与执行截止时间；连接、聚合、排序与窗口算子超出内存配额时自动压缩落盘并继续执行。

## 文档结构

本站点按任务场景与实现深度划分为五个部分，方便快速定位操作步骤、规格说明与底层设计。

- **[指南（Guide）](/zh/guide/quickstart)** — 面向日常工程任务的实操手册，涵盖[安装与构建](/zh/guide/installation)、[数据源与对象存储](/zh/guide/data-sources)、[CLI 与 REPL](/zh/guide/cli-and-repl)、[缓存与落盘](/zh/guide/caching-and-spill)、[性能剖析](/zh/guide/profiling)、语言嵌入与[无状态集群](/zh/guide/cluster/coordinator-and-workers)。
- **[参考手册（Reference）](/zh/reference/)** — 完整的规格查阅文档，包括 SQL 类型与语法规则、[Workspace DSL（`Goosefile`）](/zh/reference/workspace-dsl)、开放格式与 HTTP API 协议。
- **[系统架构（Architecture）](/zh/architecture/)** — 内部设计详解，涵盖 Crate 依赖边界、查询生命周期、内存管理、分布式 Stage 调度与安全隔离边界。
- **[基准测试（Benchmarks）](/zh/benchmarks/)** — 单机 SF100 规模下 TPC-H 与 TPC-DS 共 121 条查询的实测数据、[执行数据流回放](/zh/benchmarks/flow)与[复现指南](/zh/benchmarks/reproduce)。
- **[博客（Blog）](/zh/blog/)** — 版本公告与核心子系统的深度工程复盘。

## 下一步

从下方的快速上手或安装页面开始，几分钟内即可在本地查询开放格式数据或拉起无状态测试集群。

- [快速上手](/zh/guide/quickstart) · [安装与构建](/zh/guide/installation) · [数据源、Iceberg 与云对象存储](/zh/guide/data-sources) · [内置示例数据集](/zh/guide/sample-datasets)
- [CLI 与交互式 REPL](/zh/guide/cli-and-repl) · [缓存、内存预算与外部落盘](/zh/guide/caching-and-spill) · [查询剖析与执行流回放](/zh/guide/profiling)
- [Python 嵌入（`pygoose`）](/zh/guide/embed/python) · [C ABI 与 Rust 嵌入](/zh/guide/embed/c-abi-and-rust) · [TypeScript 与 Go 客户端](/zh/guide/embed/sdks)
- [Coordinator 与 Worker 集群](/zh/guide/cluster/coordinator-and-workers) · [Workspace DSL](/zh/reference/workspace-dsl) · [系统架构](/zh/architecture/)
