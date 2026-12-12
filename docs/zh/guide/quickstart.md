---
title: 快速上手
description: 在几分钟内用 GooseDB 查询本地文件、内置示例数据集、.goose 工作集、Python 与本地 Web Console。
source: /guide/quickstart
---

# 快速上手

使用 GooseDB 直接查询本地 Parquet、JSONL、CSV 与 Iceberg 文件，将工作集持久化为 `.goose` 文件，或在 Python 进程内嵌入调用。

## 1. 安装或从源码构建

安装零第三方依赖的 Python 包（`dependencies = []`，需要 Python 3.10+）即可直接运行内置查询：

```sh
pip install pygoose
python3 -c 'import pygoose; pygoose.sql("CALL tpch(6)").show()'
```

预编译的 `goose` 二进制文件没有外部运行时依赖。如需从源码构建 `goose` 命令行工具或 11 符号 Arrow C/Python 动态库（`goose.h`，需要 Rust 1.98+），请先克隆仓库并将 `target/release` 加入 `PATH`：

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
cargo build --locked --release -p goose-cli
cargo build --locked --release -p goose-dataframe
export PATH="$PWD/target/release:$PATH"   # 写入 shell 配置文件以持久生效
goose --version
```

## 2. 查询本地文件、标准输入与内置示例

```sh
goose "SELECT COUNT(*) FROM read_parquet('./events/*.parquet')"
goose "SELECT payload ->> 'service' AS svc, COUNT(*) FROM read_json('./logs/*.jsonl') GROUP BY 1"
goose "DESCRIBE './events/*.parquet'"
goose "SELECT COUNT(*) FROM 'events'"
printf 'id,amount\n1,125\n2,340\n' | goose sql -c "SELECT * FROM read_csv('-')" --format jsonl

# 无需任何数据文件，直接查询内置只读 sample 目录（tpch、telemetry、market；sf = 0.01）
goose "CALL tpch(6)"
goose "SELECT * FROM sample.market.trades LIMIT 5"
goose "CALL sample_query('telemetry', 1)"
goose "SHOW CATALOGS"
goose "SELECT dataset, query_nr, title FROM sample_queries('market')"
```

不带引号的名称（`FROM events`）只解析目录表；扫描文件时请使用单引号路径（`'events'`、`'./events/*.parquet'`）或显式表函数 `read_*()`。

## 3. 持久化为 `.goose` 数据库

传入 `.goose` 路径即可打开或创建本地工作集数据库：

```sh
goose app.goose -c "CREATE TABLE daily_events AS SELECT id, NOW() AS ts FROM range(1000) AS t(id)"
goose app.goose "SELECT COUNT(*) AS n, MIN(id) AS first_id, MAX(id) AS last_id FROM daily_events"
goose demo.goose -c "CALL dbgen(sf = 0.01)"
goose demo.goose "SHOW TABLES"
goose demo.goose "OPTIMIZE DATABASE"
goose "COPY (SELECT * FROM './raw/*.csv' WHERE amount > 100) TO './out.goose' (TABLE 'orders', PROFILE 'compact_archive')"
```

## 4. `Goosefile` 与交互式 REPL

直接运行 `goose` 查看帮助；运行 `goose sql` 进入交互式终端会话。本地 SQL 会自动发现当前目录的 `Goosefile`，并相对该文件所在目录解析挂载路径。

```sh
goose sql --init-workspace
goose sql
```

```sql
goose (local:memory/default)> SHOW TABLES FROM sample.tpch;
goose (local:memory/default)> CALL tpch(6);
goose (local:memory/default)> .workspace show
goose (local:memory/default)> .timer on
goose (local:memory/default)> .quit
```

## 5. 本地 Python（`pygoose`）

安装零第三方依赖的 Python 包（`dependencies = []`，需要 Python 3.10+）：

```sh
pip install pygoose
```

```python
import pygoose

with pygoose.connect("app.goose") as db:
    db.sql("SELECT COUNT(*) AS n FROM daily_events").show()
```

传入 `workspace="config/Goosefile"` 可共享项目挂载配置，或将结果零拷贝流式交给 `pyarrow.RecordBatchReader.from_stream(result)` 与 `polars.from_arrow(result)`。详见 [Python 嵌入指南 (EN)](/guide/embed/python)。

## 6. 启动 Coordinator 与 Web Console

```sh
goose serve --http 127.0.0.1:8080
goose serve --http 0.0.0.0:8080 --dev-token   # 非回环监听需配置认证或 --dev-token
```

在浏览器打开 `http://127.0.0.1:8080/` 即可使用离线 Web Console；也可通过 `goose --endpoint http://127.0.0.1:8080 "CALL tpch(6)"`、`pygoose.connect("http://127.0.0.1:8080")` 或 TypeScript / Go 客户端连接。

继续阅读：[Workspace DSL (EN)](/reference/workspace-dsl) · [CLI 与 REPL (EN)](/guide/cli-and-repl) · [内置示例数据集 (EN)](/guide/sample-datasets) · [Python (EN)](/guide/embed/python) · [C ABI 与 Rust (EN)](/guide/embed/c-abi-and-rust) · [TypeScript 与 Go 客户端 (EN)](/guide/embed/sdks)
