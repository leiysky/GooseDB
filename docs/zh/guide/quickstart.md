---
title: 快速上手
description: 用 Python 或命令行查询内置样例，读写 Parquet 和 Iceberg，再用 Docker Compose 连接远端服务。
---

# 快速上手

选择 Python 或命令行，在空目录里查询内置样例，再读写本地文件。要把查询交给另一个进程，可以直接看[从本地到集群](/zh/guide/local-to-cluster)。本文末尾的 Docker Compose 示例需要仓库源码。

## 1. 用 Python 查询五个地区

在空目录中使用 Python 3.10+ 安装[适合当前平台的预编译包](/zh/guide/installation)。原生引擎已随包提供。已有虚拟环境时可跳过前两行。

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install pygoose
```

```python
import pygoose

query = "SELECT r_name FROM sample.tpch.region ORDER BY r_name"
pygoose.sql(query).show()
```

应看到五行，从 `AFRICA` 到 `MIDDLE EAST`。这条查询在当前 Python 进程中运行。

### 直接读写 Parquet 和 Iceberg

下面的脚本把样例订单写到当前目录，再从生成的 Parquet 文件和 Iceberg 表读取数据。

```python
import pygoose

with pygoose.connect() as db:
    # 1. 查询内置样例表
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

同时安装 `pyarrow` 和 `polars` 后，下面的示例可以通过 Arrow C Stream 导出结果。

```python
import pygoose

with pygoose.connect() as db:
    arrow_table = db.sql("CALL tpch(6)").to_arrow()
    polars_df = db.sql("SELECT * FROM sample.tpch.orders LIMIT 100").to_polars()
```

更多参数绑定、内存限额与 DataFrame 互操作用法请参阅 [Python 嵌入（`pygoose`）](/zh/guide/embed/python)。

## 2. 命令行与 REPL 快速上手（`goose`）

`goose` 单体可执行文件集成了非交互式 SQL 执行、终端 REPL 与集群服务功能。请先参考[安装与构建](/zh/guide/installation)从源码编译 `goose` 并加入 `PATH`，随后在任意新的空文件目录中运行以下命令：

```sh
mkdir goosedb-cli-demo && cd goosedb-cli-demo

# 1. 无需任何本地文件，直接运行内置 TPC-H Q6 与查看已挂载 Catalog
goose "CALL tpch(6)"
goose "SHOW CATALOGS"

# 2. 把样例导出为 Parquet 和 JSONL 文件，分别执行聚合查询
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

## 3. 连接本机集群

如果只想切换查询位置，先试[两个终端的示例](/zh/guide/local-to-cluster)。如果还想看到两台已注册的 Worker，请在装有 Docker Compose 的机器上回到仓库根目录运行下面的命令。

```sh
docker compose -f deploy/compose.yaml up --build -d --wait
```

打开 `http://127.0.0.1:8080`。下面用默认开发令牌连接，若已设置 `GOOSE_CLIENT_TOKEN`，请使用自己的令牌。集群读取自己的样例数据，前面创建的本地文件仍在客户端。

```python
import pygoose

with pygoose.connect("http://127.0.0.1:8080", token="goose-dev-token") as cluster:
    cluster.sql("CALL tpch(6)").show()
```

```sh
goose sql --endpoint http://127.0.0.1:8080 --token goose-dev-token "CALL tpch(6)"
```

小查询可能完全在 Coordinator 内执行。Compose 默认启动两个 Worker。你可以[检查一次查询用了几个 Worker](/zh/guide/cluster/operations-runbook)。要观察从零开始的扩容和空闲回收，请看[本机扩缩容测试](/zh/guide/cluster/coordinator-and-workers)。

用完后，在仓库根目录停止集群。

```sh
docker compose -f deploy/compose.yaml down
```

## 下一步

- [安装与构建](/zh/guide/installation) · [数据源、Iceberg 与云对象存储](/zh/guide/data-sources) · [内置示例数据集](/zh/guide/sample-datasets)
- [CLI 与交互式 REPL](/zh/guide/cli-and-repl) · [缓存、内存预算与外部落盘](/zh/guide/caching-and-spill) · [查询剖析与执行流回放](/zh/guide/profiling)
- [Python 嵌入（`pygoose`）](/zh/guide/embed/python) · [C ABI 与 Rust 嵌入](/zh/guide/embed/c-abi-and-rust) · [TypeScript 与 Go 客户端](/zh/guide/embed/sdks)
- [Coordinator 与 Worker 集群](/zh/guide/cluster/coordinator-and-workers) · [Workspace DSL（`Goosefile`）](/zh/reference/workspace-dsl)
