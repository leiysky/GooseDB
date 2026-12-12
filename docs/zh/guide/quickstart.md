---
title: 快速上手
description: 在全新的空目录中用 Python pygoose 或 goose CLI 查询内置示例、本地 Parquet 与 Apache Iceberg 表，并一键扩展至本地无状态集群。
---

# 快速上手

本指南提供两条零外部依赖的上手路径，所有命令均可在任意**全新的空文件目录**中直接运行。你可以先用 Python（`pygoose`）在进程内查询内置数据目录（`Catalog`）、生成并读取本地 Parquet 与 Apache Iceberg 表，也可以用 `goose` 命令行工具完成文件分析，最后通过 Docker Compose 平滑扩展到本地无状态集群。

## 1. Python 进程内快速上手（`pygoose`）

`pygoose` 是零第三方 Python 依赖的官方客户端（要求 `Python 3.10+`），预编译 Wheel 已内置 GooseDB 原生引擎。新建一个空工作目录并安装 `pygoose`：

```sh
mkdir goosedb-quickstart && cd goosedb-quickstart
pip install pygoose
```

在当前空目录中运行以下脚本，直接查询内置只读 `sample.tpch` 中的 `Catalog` 表，将查询结果写出为本地 Parquet 文件与 Apache Iceberg 表，再就地执行聚合查询：

```python
import pygoose

with pygoose.connect() as db:
    # 1. 零文件直接查询内置 sample.tpch Catalog 表
    db.sql("""
        SELECT o_orderstatus, COUNT(*) AS orders, SUM(o_totalprice) AS revenue
        FROM sample.tpch.orders
        GROUP BY o_orderstatus
        ORDER BY o_orderstatus
    """).show()

    # 2. 导出为本地 Parquet 文件并直接就地查询
    db.sql("COPY (SELECT * FROM sample.tpch.orders) TO './orders.parquet'")
    db.sql("""
        SELECT o_orderpriority, COUNT(*) AS cnt
        FROM './orders.parquet'
        GROUP BY 1
        ORDER BY 1
    """).show()

    # 3. 写入本地 Apache Iceberg 表（默认 v3 格式）并通过 read_iceberg 查询
    db.sql("""
        COPY (SELECT * FROM sample.tpch.orders WHERE o_orderstatus = 'F')
        TO './orders_iceberg' (FORMAT ICEBERG)
    """)
    res = db.sql("""
        SELECT o_orderpriority, COUNT(*) AS cnt, SUM(o_totalprice) AS total
        FROM read_iceberg('./orders_iceberg')
        GROUP BY 1
        ORDER BY 1
    """)
    res.show()
```

不带引号的名称（例如 `sample.tpch.orders`）仅解析已挂载的 `Catalog` 表；直接扫描本地或对象存储文件时，请使用单引号路径（例如 `'./orders.parquet'`）或显式表函数（例如 `read_parquet(...)`、`read_iceberg(...)`）。

如果环境中安装了 `pyarrow` 或 `polars`，可以通过 Arrow C Stream 接口零拷贝导出查询结果，无需经过 Python 对象序列化：

```python
with pygoose.connect() as db:
    arrow_table = db.sql("CALL tpch(6)").to_arrow()
    polars_df = db.sql("SELECT * FROM './orders.parquet' LIMIT 100").to_polars()
```

更多参数绑定、内存限额与 DataFrame 互操作用法请参阅 [Python 嵌入（`pygoose`）](/zh/guide/embed/python)。

## 2. 命令行与 REPL 快速上手（`goose`）

`goose` 单体可执行文件集成了非交互式 SQL 执行、终端 REPL 与集群服务功能。请先参考[安装与构建](/zh/guide/installation)从源码编译 `goose` 并加入 `PATH`，随后在任意新的空文件目录中运行以下命令：

```sh
mkdir goosedb-cli-demo && cd goosedb-cli-demo

# 1. 无需任何本地文件，直接运行内置 TPC-H Q6 与查看已挂载 Catalog
goose "CALL tpch(6)"
goose "SHOW CATALOGS"

# 2. 从内置 sample Catalog 导出本地 Parquet 与 JSONL 文件并就地关联分析
goose "COPY (SELECT * FROM sample.tpch.orders) TO './orders.parquet'"
goose "COPY (SELECT * FROM sample.market.trades) TO './trades.jsonl'"
goose "SELECT o_orderstatus, COUNT(*) AS n FROM read_parquet('./orders.parquet') GROUP BY 1 ORDER BY 1"
goose "SELECT side, COUNT(*) AS fills, AVG(price) AS avg_px FROM read_json('./trades.jsonl') GROUP BY 1"

# 3. 从标准输入流式读取 CSV 并以 JSON Lines 格式输出
printf 'id,amount\n1,125\n2,340\n' | goose sql -c "SELECT * FROM read_csv('-')" --format jsonl

# 4. 创建或打开持久化单文件 .goose 数据库
goose app.goose -c "CREATE TABLE daily_events AS SELECT id, NOW() AS ts FROM range(1000) AS t(id)"
goose app.goose "SELECT COUNT(*) AS rows, MIN(id) AS min_id, MAX(id) AS max_id FROM daily_events"
```

在终端不带查询参数运行 `goose sql` 即可进入交互式 REPL（自动发现当前文件目录下的 `Goosefile`）：

```sql
goose (local:memory/default)> SHOW TABLES FROM sample.tpch;
goose (local:memory/default)> .timer on
goose (local:memory/default)> CALL tpch(6);
goose (local:memory/default)> .quit
```

完整的子命令、输出模式与点命令说明请参阅 [CLI 与交互式 REPL](/zh/guide/cli-and-repl)。

## 3. 水平扩展至无状态集群

当单机资源不足或需要多客户端共享网关时，无需改写任何 SQL 即可切换到 Coordinator + Worker 无状态集群。在克隆的 GooseDB 源码仓库根目录下，使用 Docker Compose 一键启动 1 个 Coordinator 与 2 个直连 TCP Worker：

```sh
docker compose -f deploy/compose.yaml up --build -d
```

默认配置在 `http://127.0.0.1:8080` 暴露 HTTP Jobs API 与离线单文件 Web Console，默认客户端开发令牌为 `goose-dev-token`（可通过环境变量 `GOOSE_CLIENT_TOKEN` 覆盖）。你可以直接用 `pygoose` 或 `goose` CLI 提交分布式查询：

```python
import pygoose

# 仅使用 Python 标准库通过 Arrow IPC 流式拉取集群查询结果
with pygoose.connect("http://127.0.0.1:8080", token="goose-dev-token") as cluster:
    cluster.sql("CALL tpch(6)").show()
```

```sh
goose --endpoint http://127.0.0.1:8080 --token goose-dev-token "CALL tpch(6)"

# 随时在线调整无状态 Worker 副本数
docker compose -f deploy/compose.yaml up -d --scale worker=4
```

## 下一步

- [安装与构建](/zh/guide/installation) · [数据源、Iceberg 与云对象存储](/zh/guide/data-sources) · [内置示例数据集](/zh/guide/sample-datasets)
- [CLI 与交互式 REPL](/zh/guide/cli-and-repl) · [缓存、内存预算与外部落盘](/zh/guide/caching-and-spill) · [查询剖析与执行流回放](/zh/guide/profiling)
- [Python 嵌入（`pygoose`）](/zh/guide/embed/python) · [C ABI 与 Rust 嵌入](/zh/guide/embed/c-abi-and-rust) · [TypeScript 与 Go 客户端](/zh/guide/embed/sdks)
- [Coordinator 与 Worker 集群](/zh/guide/cluster/coordinator-and-workers) · [Workspace DSL（`Goosefile`）](/zh/reference/workspace-dsl)
