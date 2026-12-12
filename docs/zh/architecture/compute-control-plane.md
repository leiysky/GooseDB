---
title: Flock 算力控制面
description: 本地 Flock 如何按需启动 Coordinator、扩缩 Worker，以及作业引用如何随原实例失效。
source: /architecture/compute-control-plane
---

# Flock 算力控制面

Flock 是临时计算组。单节点就能独立执行查询。命名后，多个会话可以复用同一组算力。作业引用在原 Coordinator 仍保留结果时有效。

`size` 指定每个节点的执行线程和内存上限。`max_nodes` 默认是 1，包含 Coordinator。提供方先解析规格，首条查询才分配算力。Python 本机提供方启动独立进程。CLI 在当前进程内通过回环地址连接临时 Coordinator 和按需启动的 Worker，命令结束时回收整组资源。

<ArchDiagram id="compute-control-plane" />

## 选择执行位置

要按目录路由，使用嵌入式连接。要把所有语句都交给一个计算组，显式连接 Flock。两种方式都可以使用同一个[算力提供方](/zh/guide/cluster/provisioning)。

| 语句 | 嵌入式连接绑定远端目录 | 显式连接 Flock |
| --- | --- | --- |
| `SELECT 1` 或生成数值序列 | 在当前进程执行 | 由 Coordinator 或 Worker 执行 |
| 读取远端目录 | 按目录解析连接名 | 读取 Flock 的服务端目录 |
| 混用本地与远端表 | 启动算力前拒绝 | 只看得到服务端的表 |

嵌入式引擎先解析目录并检查参数。`EXPLAIN PLACEMENT` 可以离线查看语句去向。项目里的 Goosefile 只能使用应用通过 `compute` 显式提供的连接。

显式调用 `connect(flock="analytics")` 时，客户端在当前 Python 上下文中查找名称。若传入连接映射，客户端只使用这份映射。这样其他线程也能显式共享同一个提供方。建立会话不会启动计算进程。

## 计算进程的生命周期

本地提供方串行处理并发启动请求。Coordinator 只监听回环地址，由操作系统分配端口。提供方成功读取 Worker 计划后才向查询开放连接。Coordinator 负责物理计划准入、执行和临时结果管理。

| 状态变化 | 触发条件 |
| --- | --- |
| 休眠到运行 | 新查询调用 `acquire()`。多个请求共享一次启动。启动失败时清理资源，计算组保持休眠。 |
| 运行到休眠 | Coordinator 空闲超时退出或进程终止。提供方回收自己创建的 Worker 和临时文件。 |
| 任意状态到关闭 | 关闭匿名连接或退出命名 Flock 上下文。关闭借用会话不会关闭命名计算组。 |

Worker 控制器读取 Coordinator 给出的期望总数，跟踪正在启动和停止的进程。缩容时，控制器只释放计划中允许回收的 Worker。轮询扩缩计划和指标不会刷新 Coordinator 的空闲计时。有活跃作业或分布式查询时，Coordinator 不会因空闲退出。

## 凭据与结果的有效范围

每次启动分别生成查询、运维和 Worker 注册凭据。查询会话只获得 `query:read` 权限。控制器使用 `cluster:admin` 读取 Worker 计划。Coordinator 的临时配置保存用户令牌的哈希。Worker 只获得集群凭据和必要的进程环境。

作业引用只包含 `coordinator_id` 和 `job_id`。恢复时，`attach()` 只查找原实例。实例已退出或结果已被回收时，客户端返回错误，禁止自动重放 SQL。用户重新提交时读到的数据可能已经变化。

Flock 不持久化名称注册、作业队列或查询结果。执行时仍可使用临时磁盘空间。用户管理的目录和源文件拥有独立的生命周期。

## 代码入口

- `crates/goose-cli/src/flock.rs` 解析本机规格并管理命令行计算组。
- `crates/goose-dataframe/src/database/placement.rs` 解析目录路由。
- `python/src/pygoose/compute.py` 实现 Flock 会话和提供方选择。
- `python/src/pygoose/flock.py` 管理本地 Coordinator 的生命周期。
- `python/src/pygoose/provisioning.py` 和 `python/src/pygoose/_local_workers.py` 管理 Worker 扩缩。
- `crates/goose-cli/src/serve.rs` 和 `crates/goose-control/src/http_server.rs` 负责空闲退出和活动计时。
