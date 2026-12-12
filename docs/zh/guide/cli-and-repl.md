---
title: CLI 与交互式 REPL
description: goose 命令行工具的 7 个子命令概览、管道与输出模式、--cache-dir 默认 sql 作用域及交互式终端 REPL 用法。
---

# CLI 与交互式 REPL

`goose` 单体可执行文件集成了本地进程内查询、交互式终端 REPL、远程异步作业管理、离线 `Goosefile` 校验以及无状态集群节点启动能力。本地模式直接在当前进程内执行 SQL（`Ctrl-C` 立即取消）；传入 `--endpoint` 或设置 `GOOSE_ENDPOINT` 时则通过 Arrow IPC 连接远程 Coordinator。

## 7 个子命令与位置简写

直接运行 `goose` 可查看命令概览与示例，所有子命令均支持 `-h`/`--help` 与 `-V`/`--version`。

| 子命令 | 作用 |
| --- | --- |
| `goose sql` | 非交互式执行 SQL 语句或脚本，或打开本地/远程交互式终端 REPL |
| `goose serve` | 启动无状态 HTTP Coordinator，暴露 `/api/v1/*`、`/metrics` 与离线 Web Console |
| `goose worker` | 作为无状态直连 TCP Worker 注册并加入 Coordinator 集群 |
| `goose profile` | 在独立子进程中采样单条查询的线程时间线与 CPU 栈，或将已有采样导出为 HTML/SVG |
| `goose config` | `goose config show` 展示当前生效的客户端配置及其来源层级（自动隐藏令牌明文） |
| `goose job` | 管理远程后台作业（`ls`、`show`、`wait`、`cancel`、`result`） |
| `goose workspace` | 离线校验、预览挂载计划或格式化 `Goosefile`（`check`、`plan`、`fmt`） |

当第一个参数不是子命令时，`goose` 会自动补入 `sql` 子命令并识别本地 `.goose` 数据库、文件目录、`sample://` 或远端对象存储 URI 简写：

```sh
goose "CALL tpch(6)"                                                  # 进程内执行单条 SQL
goose app.goose "SELECT COUNT(*) FROM daily_events"                   # 打开或创建 .goose 数据库后执行
goose --endpoint http://127.0.0.1:8080 --token "$TOKEN" "CALL tpch(6)" # 提交至远程 Coordinator
goose workspace check && goose workspace fmt --check                  # CI 离线校验 Goosefile
```

### 远程后台作业（`--detach` 与 `goose job`）

连接远程 Coordinator 时，`goose sql --detach` 会在服务端接收语句后立即向 `stdout` 输出数值型作业 ID 并退出，随后可在任意终端通过 `goose job` 追踪状态或拉取结果：

```sh
export GOOSE_ENDPOINT=http://127.0.0.1:8080
export GOOSE_TOKEN=goose-dev-token

job_id=$(goose sql --detach "CALL tpch(6)")
goose job wait "$job_id"
goose job result "$job_id" --format jsonl
```

## 管道输入、输出格式与退出码

`goose sql` 在交互式终端默认输出带列类型副标题的 Unicode 表格（`box`），在管道或文件重定向时自动切换为无宽度截断的 `table`，并可通过 `--format` 显式指定 `box`、`table`、`markdown`、`json`、`jsonl`（别名 `ndjson`）、`csv`、`tsv` 或 `line`：

```sh
# 从 stdin 流式读取 CSV（最多缓冲 64 MiB，自动识别 .gz/.zst）并输出 JSON Lines
printf 'id,amount\n1,125\n2,340\n' | goose sql -c "SELECT * FROM read_csv('-')" --format jsonl

# 从标准输入读取多语句 SQL 脚本并以 RFC 4180 CSV 导出
goose sql -f - --format csv < report.sql > report.csv
```

- **退出码**：`0` 表示成功（或下游管道如 `| head` 提前关闭）；`1` 表示 SQL、认证、配置或网络错误；`2` 表示命令行参数错误；`130` 表示非交互式执行收到 `SIGINT`（`Ctrl-C`）。
- **源码级错误定位**：当 SQL 存在语法或类型绑定冲突时，CLI 会在 `stderr` 打印原始行号与宽字符对齐的下划线标注（涉及凭证字面量时仅报告位置，不回显 SQL 原文）。

## 配置优先级与 `--cache-dir` 默认 `sql` 作用域

本地 `goose sql` 默认按顺序自动发现当前文件目录下的 `./Goosefile` 或用户级 `~/.config/goose/workspace.goose`（`--no-workspace` 可禁用自动发现；远程 SQL 与 `goose serve` 绝不隐式加载 `./Goosefile`，须显式传入 `-w Goosefile`）。

客户端配置按以下顺序叠加（后者覆盖前者）：内置默认值 → `/etc/goose/config.toml` → `~/.config/goose/config.toml` → `./goose.toml` → `--config FILE` → `GOOSE_*` 环境变量 → 命令行参数。你可在用户配置文件中声明命名连接并通过 `goose sql --connection prod` 切换，并用 `goose config show` 核对实际生效值：

```toml
[execution]
threads = 4

[connection.prod]
endpoint = "https://goosedb.example.com"
token_file = "prod.token"
```

默认情况下，`goose sql` 不向本地磁盘写入任何缓存或落盘文件。启用 `--cache-dir <DIR>`（或通过 `--scratch-dir <DIR>` 自动派生 `<DIR>/cache`）后，`goose sql` 默认使用 **`sql` 作用域**，将元数据缓存与列块缓存隔离存放在 `<DIR>/sql/` 子目录（包含 `metadata.cache` 与 `blocks.cache`）下，避免与同机运行的 Worker 或嵌入式数据库实例互相驱逐缓存。内存配额与双层缓存细节详见 [缓存、内存预算与外部落盘](/zh/guide/caching-and-spill)。

## 交互式 REPL

在终端运行 `goose sql` 进入交互式会话。耗时超过 2 秒的查询会在 `stderr` 实时刷新计划扫描完成百分比（`scan`）与最近 8 秒执行器核心繁忙度点阵（`cpu`）；输入 `.help` 或 `?` 可查看命令分组与示例查询。

| 类别 | 常用点命令 | 行为说明 |
| --- | --- | --- |
| **Catalog 探索** | `.databases`（`\l`）/ `.tables [pattern]`（`\dt`） | 列出已挂载的 `Catalog` 或按通配符筛选 `Catalog` 表 |
| **表结构与摘要** | `.schema [table]`（`\d`）/ `.describe <table>` / `.summarize <table>` | 查看表列定义或快速计算各列统计摘要 |
| **工作区与会话** | `.workspace [show\|init\|load <file>\|reset]` / `.settings [key]` | 查看脱敏工作区、加载 `Goosefile` 或检查会话参数（用 `set k = v;` 修改） |
| **连接与脚本** | `.connect <target> [--token ...]` / `.read <path>`（`\i`） | 在线切换 `:memory:`、本地 `.goose` 或远程 Coordinator；执行 SQL 文件 |
| **显示与重定向** | `.mode <fmt>` / `.maxrows <N\|off>` / `.output [path\|stdout]` / `.once <path>` | 切换输出格式、调整终端预览行数上限（默认 `40`）或将结果重定向到文件 |
| **计时与剖析** | `.timer [on\|off]` / `.explain [on\|off]` / `.profile [on\|off\|--export FILE]` | 打印耗时、展示执行计划或将算子剖析导出为离线 HTML 报告 |
| **退出** | `.quit`（`.exit`、`\q`） | 退出 REPL 会话 |

REPL 历史默认以 `0600` 权限保存在 `~/.goose_history`（可通过 `GOOSE_HISTORY` 覆盖，上限 `2,000` 条），并自动过滤前导空格行、`secret ...` 块、含查询参数或用户信息的 URI 以及包含 `TOKEN`、`SECRET_KEY`、`PASSWORD` 等凭证关键字的输入。

## 延伸阅读

- [CLI 完整参数参考 (EN)](/reference/cli) — `goose sql`、`goose serve`、`goose worker` 等全部子命令的完整参数、环境变量与 `config.toml` 键名对照表。
- [查询剖析与执行流回放](/zh/guide/profiling) — 使用 `EXPLAIN ANALYZE`、`goose profile` 与执行流采样定位性能瓶颈。
