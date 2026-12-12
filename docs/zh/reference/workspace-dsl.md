---
title: Workspace DSL (Goosefile)
description: 在 SQL 之外通过声明式 Goosefile、REPL 命令或作业 JSON 配置目录挂载、作用域凭据、默认命名空间与会话参数。
source: /reference/workspace-dsl
---

# 声明式 Workspace DSL（`Goosefile`）

GooseDB 将目录挂载、作用域凭据、默认命名空间与会话执行参数统一放在 SQL 之外，通过 `Goosefile`、交互式 REPL 命令或 HTTP 作业 JSON 进行声明，从而保持 SQL 语句纯粹无副作用。如需查询 Parquet、Iceberg 与对象存储的日常快速配方，可先阅读 [Parquet、Iceberg 与对象存储指南](/zh/guide/data-sources)。

## 校验、预览与格式化 `Goosefile`

在 `Goosefile` 所在目录直接运行以下命令，或在子命令后显式传入文件路径：

```sh
goose workspace check
goose workspace check candidate.goose --posture remote --format json
goose workspace plan --format json
goose workspace fmt --check
goose workspace fmt --write
```

`check` 在离线状态下校验声明语法、引用关系、存储端点及同作用域冲突（嵌套路径作用域按最长前缀匹配）。`plan` 列出声明的设置、挂载、静态已知的内置示例表以及凭据来源。JSON 中的 `settings` 只包含文件里声明的值。可在 REPL 中用 `.settings` 查看会话覆盖后的值。内容需在运行期发现的目录或外部 Catalog 会显式标记为运行时发现。`env(...)` 与 `file(...)` 等宿主表达式推迟到执行期求值；`check` 与 `plan` 均支持 `--format json` 且绝不输出凭据明文。

| 声明项 | 受信任宿主机（默认 `trusted`） | 远程作业（`--posture remote`） |
| --- | --- | --- |
| `secret` 中的宿主表达式 | 允许（如 `token = env("CATALOG_TOKEN")` 延迟至运行期读取） | 拒绝宿主表达式；仅允许字面量作用域临时凭据 |
| 本地文件或目录挂载 | 允许（如 `mount raw directory "./data"`） | 拒绝本地目录与本地 `.goose`；允许内置示例（如 `mount demo sample "tpch"`） |
| 存储服务端点 | 允许回环地址以便连接本地测试服务 | 仅允许公网存储端点；拦截回环、私网与云元数据地址 |
| 云主机实例角色 | 允许在 HTTPS S3 兼容 OSS 端点上显式声明 `aliyun_ecs`（拒绝原生非 S3 OSS 域名） | 拒绝所有宿主工作负载凭据源 |

`fmt` 将完整格式化后的配置输出到标准输出，保留注释以及原有的声明与属性顺序；传入 `--write` 会原地更新目标文件（保留文件权限并跟随软链接写入目标）。在 CI 中，`check` 与 `fmt --check` 成功时退出码为 `0`，存在校验错误或格式差异时为 `1`，参数或文件读取错误时为 `2`。

在交互式 SQL REPL 中，可使用 `.settings` 或 `.settings stage_execution_mode` 查看当前生效的会话参数。输入 `set stage_execution_mode = "batch";` 会覆写当前会话后续查询的执行模式，输入 `unset stage_execution_mode;` 则恢复为已加载工作区的默认值（远程模式下 Coordinator 先校验通过后 REPL 才会记录；终端显示偏好仍由 `.set` 命令控制）。

## 在一个会话中使用本地和远程目录

用 `mount prod remote "sg"` 把只读查询交给数据所在区域的命名连接。Coordinator 必须已经挂载同名的 `prod` 目录。可以先在服务端工作区写入 `mount prod sample "tpch"` 试用。

将下面两行保存到客户端的 `Goosefile`。

```hcl
mount prod remote "sg"
mount files directory "./data" { read_only = true }
```

在受信任的 `client.toml` 中配置地址和令牌文件。连接名使用字母、数字和下划线，首字符不能是数字。

```toml
[connection.sg]
endpoint = "https://sg.example.com"
token_file = "./token"
```

```sh
goose sql --config client.toml -w Goosefile
```

```sql
SELECT 1;
EXPLAIN PLACEMENT SELECT count(*) FROM prod.region;
SELECT count(*) FROM prod.region;
SELECT * FROM files.customers LIMIT 5;
```

第一条语句在本地执行。第二条显示 `{"compute":"sg","workspace":{}}`，无需连接网络或打开表。第三条由远程 Coordinator 执行，示例目录返回 5。最后一条读取本地的 `data/customers.csv`，可换成自己的表。

- CLI 要求显式选择工作区（`-w`、`GOOSE_WORKSPACE` 或受信任配置中的 `client.workspace`）。连接来自用户、系统配置或 `--config`。自动发现的项目文件无法独立启用远程执行。
- 同一条只读语句可以引用同一连接上的多个目录。`use prod` 也适用于未限定表名，已注册的会话表优先。混合本地和远程数据源、跨连接查询、向远端表写入都会报错。路径和表函数按本地数据源处理。
- 客户端发送 SQL、绑定参数、适用的默认命名空间和内置设置。本地挂载声明、存储凭据和 `custom.*` 设置留在客户端。远程作业工作区拒绝 `remote` 声明。远端不可用时查询报错。
- 使用 `goose sql --config client.toml -w Goosefile --detach -c 'SELECT * FROM prod.region'` 提交后台任务。CLI 只输出数字任务号，编号仅在原 Coordinator 的生命周期内有效。用 `goose job --config client.toml --connection sg result <id>` 向原 Coordinator 取回结果。参阅 [Python 示例](/zh/guide/embed/python)。

## `Goosefile` 完整示例

```hcl
use lake.analytics
set timezone = "Asia/Singapore"

// Iceberg REST Catalog 的 OAuth2 凭据
secret catalog_oauth oauth2 {
  token_url     = "https://idp.example.com/oauth/token"
  client_id     = env("GOOSE_CATALOG_CLIENT_ID")
  client_secret = file("./secrets/catalog_client_secret")
  audience      = "iceberg-prod"
}

# 通过 AWS 凭据链读取限定前缀的 S3 凭据
secret landing_s3 s3 {
  scope  = "s3://company-landing/"
  region = "ap-southeast-1"
  auth   = aws_chain("analytics-reader")
}

mount lake iceberg_rest "https://catalog.example.com" {
  warehouse = "prod"
  auth      = secret.catalog_oauth
}

mount shared_ice iceberg_rest "https://shared-catalog.example.com" {
  warehouse = "public"
  auth      = auth.passthrough
}

mount work goose "./working.goose"
mount raw  directory "./landing" { read_only = true }
mount demo sample "tpch" { sf = 0.1 }
```

- `secret` 与 `mount` 块与声明顺序无关，执行前会统一完成带精确行列号的静态校验，并支持 `#` 与 `//` 行注释。
- `mount ... goose`、`mount ... directory`、`mount ... iceberg`、`file(...)`、`token_file` 与 `credential_path` 中的相对路径均相对于该 `Goosefile` 所在目录解析（`~` 展开为用户主目录，远程 URI 保持不变）。

## 语法与顶层语句

| 语句 | 可用范围 | 用途 |
| --- | --- | --- |
| `use <catalog>[.<namespace>]` | 文件与 REPL | 设置未限定表名的默认 Catalog（及可选命名空间） |
| `set <key> = <scalar>` | 文件与 REPL | 设置会话级变量 |
| `secret <id> <kind> { ... }` | 文件与 REPL | 声明作用域凭据（`s3`、`aws`、`r2`、`gcs`、`azure`、`bearer`、`oauth2`、`iceberg`） |
| `mount <alias> <kind> "<uri>" [{ ... }]` | 文件与 REPL | 注册惰性 Catalog 挂载（`goose`、`directory`、`iceberg`、`iceberg_rest`、`sample`） |
| `unmount <alias>` | 仅限 REPL | 移除挂载（若遮蔽了内置 `sample` 目录，移除后自动恢复内置 `sample`） |
| `unset <key>` | 仅限 REPL | 清除会话级变量覆写 |

每份文件最多声明一次 `use`，每个键只能 `set` 一次。重复声明时，错误会指向第二处声明。交互式编辑可以覆盖先前的值。

| 会话设置 | 允许的值 |
| --- | --- |
| `stage_execution_mode` | 默认值 `"auto"`、流水线执行 `"interactive"` 或阶段物化与重放 `"batch"` |
| `max_inflight_reads` | 正的 32 位整数 |
| `max_cell_input_rows` | 正整数 |
| `max_cell_input_bytes` | 正整数字节数或大小字符串，如 `"128MiB"` |
| `timezone` | 非空字符串 |
| `custom.<name>` | 应用自定义的标量或标量列表 |

Goosefile、交互式编辑和作业 JSON 均拒绝未知设置。自定义变量的声明和读取都要加上前缀，例如将 `enabled` 改为 `custom.enabled`。检查输出中可以看到设置值，请使用 `secret` 保存凭据。启动资源在进程启动时配置，租户身份通过会话或协调器配置。

### 值与引用表达式

属性值支持标量字面量、标量列表 `[scalar, ...]` 或以下专用表达式：

| 表达式 | 求值行为 | 允许在远程作业中使用？ |
| --- | --- | --- |
| `env("VAR")` | 读取宿主机环境变量 | **否** |
| `file("/path")` | 读取宿主机文件内容（上限 `1 MiB`，自动去除末尾换行符） | **否** |
| `aws_chain()` / `aws_chain("profile")` | 读取宿主机 AWS INI 与环境变量凭据链（`~/.aws/config`、`~/.aws/credentials`、`AWS_*`） | **否** |
| `secret.<id>` | 将已声明的 `secret` 绑定至某个 `mount` | **是**（前提是所引用的 `secret` 符合远程策略） |
| `auth.passthrough` | 将调用方已验签的 JWT 直接转发或做令牌交换后传给 Iceberg REST Catalog | **是** |
| `auth.oidc_sts` | 通过 `AssumeRoleWithWebIdentity` 按调用方 JWT 申请临时 S3 凭据 | **是** |

### AWS 与阿里云 OSS（ECS RAM Role）工作负载凭据

在绑定了实例角色的 AWS EC2 Coordinator 上，必须在受信任 `Goosefile` 中显式启用 IMDSv2：

```hcl
secret warehouse s3 {
  scope   = "s3://analytics/warehouse/"
  region  = "us-east-1"
  auth    = aws_chain()
  sources = ["imds"]
}
```

配置显式 `sources` 列表后，GooseDB 会严格按照列表顺序依次尝试 `env`、`profile`、`web_identity`、`container` 与 `imds`。当某个提供方报告“未配置凭据”时，GooseDB 继续尝试下一项；若提供方本身返回错误则立即中止凭据链（例如 `["imds", "env"]` 在禁用 IMDS 时会跳过它，但若 IMDSv2 会话令牌请求失败则会直接报错停止，不会回退到环境变量）。

- **OIDC 工作负载**：在宿主机设置 `AWS_ROLE_ARN` 与 `AWS_WEB_IDENTITY_TOKEN_FILE`，并选择 `sources = ["web_identity"]`。
- **容器角色（EKS Pod Identity / ECS Task Role）**：选择 `sources = ["container"]`。
- **跨账号 AssumeRole**：附加 `role_arn`，并按需配置 `external_id`、`role_session_name`、`duration = "1h"` 或显式 `sts_endpoint`（默认使用当前区域的 HTTPS STS 端点；具名 Profile 也支持 `source_profile` 加角色 ARN）。

在**阿里云 ECS** 上，可在受信任 `Goosefile` 中将实例 RAM Role（`aliyun_ecs`）声明为凭据源。客户端会自动获取阿里云 IMDSv2 令牌并在凭据到期前刷新；公网与内网 S3 兼容 OSS 端点（`s3.oss-<region>.aliyuncs.com` 与 `s3.oss-<region>-internal.aliyuncs.com`）默认采用虚拟主机风格（virtual-hosted）寻址：

```hcl
secret analytics s3 {
  scope    = "s3://goosedb-test/"
  region   = "cn-hangzhou"
  endpoint = "https://s3.oss-cn-hangzhou-internal.aliyuncs.com"
  auth     = aws_chain()
  sources  = ["aliyun_ecs"]
}
```

临时凭据默认提前 `5` 分钟自动续期（上限不超过凭据总有效期的二分之一），可通过 `refresh_before = "2m"` 覆盖；遇到瞬时刷新错误时，引擎可继续沿用尚未过期的上一份租约。分布式执行时，每个 Worker 仅接收带过期时间的作用域临时凭据快照，凭据源与刷新句柄始终留在受信任 Coordinator 上。省略 `sources` 时保持常规环境变量与共享 Profile 行为。

## `secret` 凭据类型

| `kind` | 适用 URI 方案 / Catalog | 支持的属性 |
| --- | --- | --- |
| `s3` / `aws` / `r2` | `s3://`、`s3a://`、`s3n://` | `scope`、`region`、`endpoint`、`url_style`（`path` \| `virtual` \| `virtual_hosted`）、`key_id`（`access_key_id`）、`secret`（`secret_access_key`）、`session_token`、`auth = aws_chain(...)`、`sources`、`refresh_before` |
| `gcs` | `gs://`、`gcs://` | `scope`、`credential_path`、`token`、`token_file` |
| `azure` | `az://`、`azblob://`、`abfs://`、`abfss://` | `scope`、`account_name`、`sas_token`、`key_id`、`secret`、`endpoint` |
| `bearer` | Bearer 认证的 Iceberg REST Catalog | `scope`、`token`、`token_file` |
| `oauth2` | OAuth2 认证的 Iceberg REST Catalog | `scope`、`token_url`（`oauth2_server_uri`）、`client_id`、`client_secret`、`audience`（`oauth2_scope`） |
| `iceberg` | 通用 Iceberg REST Catalog | `scope`、`token`、`token_file`、`token_url`（`oauth2_server_uri`）、`client_id`、`client_secret`、`audience`（`oauth2_scope`） |

多个凭据按最长路径组件前缀 `scope` 匹配生效（未显式指定 `scope` 的对象存储凭据会自动收敛至目标桶或容器）；除非显式声明，对象存储一律关闭隐式宿主环境变量与 IMDS 探测；`.workspace show`、日志与错误诊断均自动脱敏凭据内容。

## `mount` 挂载类型与身份委派

| `kind` | 说明 | 只读属性 | 支持的属性 |
| --- | --- | --- | --- |
| `goose` | 单文件 `.goose` 原生列存数据库 | 可选（`read_only = true`） | `read_only`、`auth` |
| `directory` | 本地或对象存储目录（自动识别 `.parquet`、`.csv`、`.tsv`、`.jsonl`、`.ndjson`、`.goose` 及自定义格式插件） | 可选（`read_only = true`） | `read_only`、`auth`、`max_inflight_reads` |
| `iceberg` | 本地或对象存储数仓目录下的已注册 Iceberg 表 | 可选（`read_only = true`） | `read_only`、`auth` |
| `iceberg_rest` | Apache Iceberg REST Catalog（支持免认证、`Bearer`、`OAuth2` 与表级 `vended-credentials`） | 可选（`read_only = true`） | `read_only`、`warehouse`、`prefix`、`endpoint`、`auth`（`secret.<id>` 或 `auth.passthrough`） |
| `remote` | 客户端绑定同名的服务端目录 | 只读 | 无 |
| `sample` | 内置确定性示例数据集（`tpch`、`telemetry`、`market`） | **恒为 `true`** | `read_only`、`sf`（`scale_factor`）、`seed` |

可写的 `iceberg` 挂载允许将其数仓路径下的已有 Iceberg 表注册进目录。声明 `mount lake iceberg "s3://analytics/warehouse"` 后可执行：

```sql
REGISTER TABLE lake.sales.events USING ICEBERG LOCATION 's3://analytics/warehouse/events';
SHOW TABLES FROM lake.sales;
SELECT * FROM lake.sales.events LIMIT 10;
```

也可以直接在挂载上新建表，或使用 `LOCATION` 指定数仓下的空子目录（`lake.sales.clicks` 默认落于数仓下的 `sales/clicks`）：

```sql
CREATE TABLE lake.sales.clicks (id BIGINT);
INSERT INTO lake.sales.clicks VALUES (42);
CREATE TABLE lake.sales.archive LOCATION 's3://analytics/warehouse/imports/archive'
AS SELECT * FROM lake.sales.clicks;
```

每次写入原子发布一个新表版本；并发写入若竞争提交失败会收到冲突错误，重新提交 SQL 即可基于最新版本执行。注册已有表时，传入表目录会自动发现最新元数据版本，传入具体的 `*.metadata.json` 路径则固定到该快照（注册操作原地保留数据文件并返回表名与 Iceberg UUID；独立外部写入者后续产生的提交不会自动推进该指针）。

除非被自定义 `mount sample ...` 遮蔽，每个会话默认挂载 `sample` 目录（`sample.tpch.*`、`sample.telemetry.*`、`sample.market.*`，默认 `sf = 0.01`）。未加引号的 SQL 标识符仅解析已挂载的 Catalog 表；直接扫描单文件或通配路径请使用单引号路径 `'path'` 或 `read_*()` 表函数。

结合调用方 JWT 的出站身份委派配置示例：

```hcl
mount lake iceberg_rest "https://catalog.example.com" {
  auth               = auth.passthrough
  token_exchange_uri = "https://id.example.com/oauth/token" # 可选 oauth2_server_uri、subject_token_type、requested_token_type
  audience           = "lake"
  scope              = "catalog.read"
}

mount events directory "s3://analytics/events" {
  auth     = auth.oidc_sts
  role_arn = "arn:aws:iam::123456789012:role/EventsReader"   # 可选 sts_endpoint、role_session_name、session_policy
  region   = "us-east-1"
}
```

省略 `token_exchange_uri` 时直接向 REST Catalog 透传调用方 JWT；安全边界详见 [安全与多租户部署](/zh/guide/cluster/security-and-deployment)。

## 文件模式、CLI 自动发现与 `SIGHUP` 热更新

- **文件模式 vs. 交互式 REPL**：`Goosefile` 中的相对路径锚定文件所在目录，拒绝重复名称且禁止 `unmount` / `unset`；REPL 内联语句锚定当前工作目录，允许覆盖同名声明，且字面量 `secret` 块绝不写入 `~/.goose_history`。
- **`goose sql` 加载顺序**：优先读取 `-w` / `--workspace <FILE>`（或 `GOOSE_WORKSPACE`）；本地模式在未传 `--no-workspace` 时自动依次查找 `./Goosefile` 与 `~/.config/goose/workspace.goose`。远程模式（指定 `--endpoint` 或 `GOOSE_ENDPOINT`）跳过自动发现，仅在显式传入 `-w` 或 `GOOSE_WORKSPACE` 时按远程策略加载。使用 `goose sql --init-workspace [PATH]` 可生成初始模板。
- **`goose serve` 与热更新**：Coordinator 仅通过 `-w` / `--workspace <FILE>`、`GOOSE_WORKSPACE` 或 `[server].workspace` 加载工作区（绝不自动加载当前目录的 `./Goosefile`），并在收到 Unix `SIGHUP` 时原子校验与切换新配置。

如需在受信任宿主机上拉取存放在私有对象存储上的远程 `Goosefile`，可将 `GOOSE_WORKSPACE_AUTH_FILE` 指向一份包含对应桶/前缀凭据的本地引导文件：

```hcl
secret bootstrap s3 {
  scope  = "s3://config-bucket/workspaces"
  key_id = file("/run/secrets/workspace-id")
  secret = file("/run/secrets/workspace-key")
}
```

未设置引导文件时，远程 `Goosefile` 按匿名方式读取；远程客户端会话不能加载宿主机引导凭据。

## 宿主机与远程策略及 HTTP 作业 JSON 结构

| 执行上下文 | 允许的能力 | 拒绝的能力 |
| --- | --- | --- |
| **受信任宿主（`serve -w`、本地 `sql -w`、可写 Python/C 嵌入）** | `env(...)`、`file(...)`、`aws_chain(...)`、云实例角色、本地 `.goose` 与 `directory` 挂载 | 超出配置本地根目录（且未开 `--allow-local-paths`）的越界路径 |
| **远程不可信（`POST /api/v1/jobs`、`--endpoint` REPL、`read_only` 嵌入）** | 单次请求字面量临时凭据、`auth.passthrough`、`auth.oidc_sts`、公网 HTTPS 存储端点 | `env(...)`、`file(...)`、`aws_chain(...)`、`token_file`、`credential_path`、本地目录挂载，以及回环/私网/CGNAT/ULA/链路本地/元数据地址 |

在 `POST /api/v1/jobs` 请求体中内联单次作业的 `workspace` 覆盖：

```json
{
  "sql": "SELECT region, SUM(amount) AS rev FROM lake.orders GROUP BY 1",
  "wait_ms": 1000,
  "workspace": {
    "use": "lake.analytics",
    "settings": { "timezone": "Asia/Singapore" },
    "secrets": {
      "ephemeral_s3": {
        "kind": "s3",
        "scope": "s3://raw-events/tenant-42/",
        "key_id": "ASIA...",
        "secret": "...",
        "session_token": "..."
      }
    },
    "mounts": {
      "lake": {
        "kind": "iceberg_rest",
        "uri": "https://catalog.example.com",
        "warehouse": "prod",
        "auth": { "mode": "passthrough" }
      }
    }
  }
}
```

按请求传入的 `workspace` 仅在该单次作业的内存生命周期内有效（零磁盘持久化），其规范化 `blake3` 摘要会自动混入 `idempotency_key` 校验中以防止跨工作区幂等键碰撞。

## 远程读取并发控制（`max_inflight_reads`）

将 `max_inflight_reads` 设为正整数可限制单条查询在每个 Worker 上的在途远程读取请求数；也可以在单个 `mount` 上为特定存储源设置独立上限（指向同一存储桶或 HTTP 源的多个挂载共享其中最小的限额）：

```hcl
set max_inflight_reads = 64
mount events directory "s3://analytics/events" { max_inflight_reads = 16 }
```

HTTP 作业也可通过 `limits.max_inflight_reads` 为单次提交收紧并发上限（会话、工作区与请求级设置只能收紧运维基线，不能突破宿主机默认的 `128` 全局准入许可）。同一查询在单个 Worker 上的所有 Parquet 扫描、文件读取与重试共享该配额，每个请求在响应体读完或释放前持续持有许可；若有 $N$ 个参与 Worker、每节点上限为 $K$，则全集群并发上限为 $N \times K$。混合负载建议从 `32`–`64` 起步，同时观测短查询 p99 延迟与大扫描吞吐。

Coordinator 的 `/metrics` 端点通过 `goose_object_read_inflight` 与 `goose_object_read_inflight_bytes` 报告当前主机的在途物理 GET 请求数及已知请求范围字节数（未知长度的读取计入 `goose_object_read_inflight_unknown_size`），并通过 `goose_object_read_attempt_p99_microseconds` 统计最近 `256` 次请求（含错误与取消，从发出请求到响应体释放）的 p99 微秒耗时。
