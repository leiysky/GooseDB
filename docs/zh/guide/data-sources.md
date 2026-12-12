---
title: 数据源、Iceberg 与云对象存储
description: 使用 GooseDB 显式配置云对象存储凭证，并直接查询与写入本地及远端的 Parquet、CSV、JSONL 与 Apache Iceberg 表。
---

# 数据源、Iceberg 与云对象存储

GooseDB 直接在本地文件系统与云对象存储上读写 Apache Parquet、Apache Iceberg（支持读取 v1–v3、写入 v2–v3）、CSV/TSV、JSON Lines 与 `.goose` 文件。为杜绝隐式环境凭证泄漏与越权访问，GooseDB 将纯声明式 SQL 与存储认证彻底分离，所有外部对象存储与数据目录（`Catalog`）凭证均通过 `Goosefile` 或 SDK 的工作区配置显式声明。

## 显式凭证安全边界（`Goosefile`）

GooseDB 默认**绝不隐式读取**宿主机的 `AWS_*` 环境变量、`~/.aws/credentials` 共享配置文件或云主机实例元数据服务（IMDS）。只有当你在 `Goosefile` 或 `apply_workspace(...)` 中显式声明 `secret` 块时，引擎才会按最长路径前缀（`scope`）匹配并注入凭证；所有密钥在 `.workspace show`、错误诊断、执行日志与 REPL 历史记录中均自动脱敏。

> [!IMPORTANT]
> `env(...)`、`file(...)`、`aws_chain(...)` 以及 `sources = ["imds"]` / `["aliyun_ecs"]` 等宿主机凭证源仅允许在**受信宿主机**（如本地 `goose sql -w`、`goose serve -w` 或可写嵌入式会话）上求值；通过 `POST /api/v1/jobs` 提交的远程作业与 `read_only` 嵌入会话仅接受字面量作用域临时凭证、`auth.passthrough` 或 `auth.oidc_sts`。

以下 `Goosefile` 片段展示了主流云对象存储的标准 `secret` 声明语法：

```hcl
# 1. Amazon S3：静态密钥或显式读取指定环境变量 / 文件
secret s3_lake s3 {
  scope  = "s3://company-analytics/lake/"
  region = "ap-southeast-1"
  key_id = env("GOOSE_S3_KEY_ID")
  secret = file("./secrets/s3_secret_key")
}

# 2. Amazon EC2 实例角色：必须显式声明 aws_chain() 与 sources = ["imds"]（使用 IMDSv2）
secret ec2_warehouse s3 {
  scope   = "s3://company-analytics/warehouse/"
  region  = "us-east-1"
  auth    = aws_chain()
  sources = ["imds"]
}

# 3. 阿里云 OSS（静态 AccessKey，使用 S3 兼容 HTTPS 端点）
secret oss_static s3 {
  scope    = "s3://my-oss-bucket/events/"
  region   = "cn-hangzhou"
  endpoint = "https://s3.oss-cn-hangzhou.aliyuncs.com"
  key_id   = env("OSS_ACCESS_KEY_ID")
  secret   = env("OSS_ACCESS_KEY_SECRET")
}

# 4. 阿里云 ECS 实例 RAM 角色（受信宿主机 Goosefile，通过 IMDSv2 自动获取并在到期前刷新）
secret oss_ecs_ram s3 {
  scope          = "s3://my-oss-bucket/"
  region         = "cn-hangzhou"
  endpoint       = "https://s3.oss-cn-hangzhou-internal.aliyuncs.com"
  auth           = aws_chain()
  sources        = ["aliyun_ecs"]
  refresh_before = "2m"
}

# 5. Cloudflare R2（S3 兼容端点，region 设为 "auto"）
secret cf_r2 r2 {
  scope    = "s3://my-r2-bucket/"
  region   = "auto"
  endpoint = "https://<account_id>.r2.cloudflarestorage.com"
  key_id   = env("R2_ACCESS_KEY_ID")
  secret   = env("R2_SECRET_ACCESS_KEY")
}

# 6. Google Cloud Storage（支持 credential_path、token 或 token_file）
secret gcs_lake gcs {
  scope           = "gs://analytics-gcs-bucket/"
  credential_path = "./secrets/gcp-service-account.json"
}

# 7. Azure Blob Storage / ADLS Gen2（支持 account_name + sas_token 或 key_id + secret）
secret az_lake azure {
  scope        = "abfss://lake@myaccount.dfs.core.windows.net/"
  account_name = "myaccount"
  sas_token    = env("AZURE_STORAGE_SAS_TOKEN")
}
```

配置阿里云 ECS 实例 RAM 角色（`sources = ["aliyun_ecs"]`）时，`endpoint` 必须使用 HTTPS S3 兼容 OSS 域名（公网 `s3.oss-<region>.aliyuncs.com` 或内网 `s3.oss-<region>-internal.aliyuncs.com`，默认采用虚拟主机寻址），不可使用原生 OSS 域名且不可同时指定 `role_arn`。你可以使用 `goose workspace check` 在离线状态下验证 `Goosefile` 语法与作用域冲突，详见 [Workspace DSL（`Goosefile`）](/zh/reference/workspace-dsl)。

## 查询与写入 Parquet、CSV 及 JSONL

配置好 `Goosefile`（或针对本地文件直接运行）后，可以通过单引号路径、通配符（`*`、`**`）、Hive 分区路径（`dt=2026-01-*`）或 `read_*` 表函数直接扫描文件，也可以将文件目录挂载为只读或可写 `Catalog`。

### 直接文件扫描与导出

```sql
-- Parquet：自动利用 RowGroup 统计信息、PageIndex 与字典下推裁剪，支持附加虚拟 filename 列
SELECT dt, COUNT(*) AS rows
FROM './events/dt=2026-01-*/part-*.parquet'
GROUP BY dt
ORDER BY dt;

SELECT filename, COUNT(*) AS rows
FROM read_parquet('s3://company-analytics/lake/logs/*.parquet', filename = true)
GROUP BY filename;

-- CSV / TSV：自动识别 .gz 与 .zst 压缩流并并行解析记录块
SELECT *
FROM read_csv('./raw/*.csv.gz', delim = ',', header = true, nullstr = 'N/A', ignore_errors = true);

-- JSON Lines：嵌套结构自动提升为 Variant 类型
SELECT payload ->> 'service' AS svc, COUNT(*) AS cnt
FROM read_json('./logs/events.jsonl')
GROUP BY ALL;

-- 写出分区 Parquet（支持 fast_query、balanced、compact_archive 编码配置档）
COPY (SELECT * FROM sample.tpch.orders)
TO './exports/orders/' (FORMAT PARQUET, PARTITION_BY (o_orderstatus), PROFILE 'balanced', MODE OVERWRITE);
```

### 将文件目录挂载为 `Catalog`

在 `Goosefile` 中使用 `mount <alias> directory "<uri>"` 可将本地或对象存储路径挂载为 `Catalog`，其下的 `.parquet`、`.csv`、`.tsv`、`.jsonl` 与 `.goose` 文件可作为 `Catalog` 表按名称查询：

```hcl
mount raw directory "s3://company-analytics/lake/landing" {
  read_only = true
  auth      = secret.s3_lake
}
```

```sql
SHOW TABLES FROM raw;
SELECT COUNT(*) FROM raw.default.daily_clicks;
```

## Apache Iceberg 实战（读 v1–v3，写 v2–v3）

GooseDB 原生读取 Apache Iceberg v1–v3 表（涵盖分区清单裁剪、v2 位置/等值删除文件与 v3 Puffin 删除向量），并支持写入 v2 与 v3 表（默认写入 **`FORMAT_VERSION = 3`**）。根据元数据管理方式，共有四种接入模式。

### 1. 路径直读、快照回溯与 `COPY` 写出

无需预先配置 `Catalog`，直接按本地或对象存储表根目录读写 Iceberg 表，或按 `snapshot_id` 执行时间旅行查询：

```sql
-- 将查询结果直接写出为 Iceberg v3 表（如需 v2 可加 FORMAT_VERSION 2）
COPY (SELECT * FROM sample.tpch.orders)
TO './warehouse/orders' (FORMAT ICEBERG, MODE OVERWRITE);

-- 追加新快照
COPY (SELECT * FROM sample.tpch.orders WHERE o_orderpriority = '1-URGENT')
TO './warehouse/orders' (FORMAT ICEBERG, MODE APPEND);

-- 读取最新快照或指定历史快照
SELECT COUNT(*) FROM read_iceberg('./warehouse/orders');
SELECT * FROM iceberg_scan('s3://company-analytics/warehouse/orders', snapshot_id = 48291042);
```

### 2. 仓库目录挂载（`mount ... iceberg`）与 `REGISTER TABLE`

将本地或对象存储前缀挂载为 `iceberg` 类型的 `Catalog` 后，既可以通过 `REGISTER TABLE` 原地注册已有 Iceberg 表（不移动任何底层数据文件），也可以通过标准 DDL/DML 创建与更新表：

```hcl
mount lake iceberg "s3://company-analytics/warehouse" {
  auth = secret.ec2_warehouse
}
use lake.sales
```

```sql
-- 注册仓库下已有的 Iceberg 表目录（也可指向具体 *.metadata.json 固定版本）
REGISTER TABLE lake.sales.events USING ICEBERG LOCATION 's3://company-analytics/warehouse/events';

-- 在挂载的 Iceberg Catalog 上创建分区表并写入数据
CREATE ICEBERG TABLE lake.sales.orders (
  order_id BIGINT NOT NULL ENCODING 'delta',
  order_date DATE NOT NULL,
  amount DECIMAL(15, 2) ENCODING 'byte_stream_split' COMPRESSION 'zstd(6)'
) PARTITIONED BY (order_date)
WITH (FORMAT_VERSION = 3, COMPRESSION = 'snappy');

INSERT INTO lake.sales.orders VALUES (1001, DATE '2026-03-01', 299.50);

-- 对已挂载的 Catalog 表按快照 ID 查询历史版本
SELECT * FROM lake.sales.orders VERSION AS OF 48291042;
```

### 3. Iceberg REST Catalog（`mount ... iceberg_rest`）

对接标准 Apache Iceberg REST Catalog 时，支持 `oauth2`、`bearer`、`iceberg` 密钥、服务端下发临时存储凭证（`vended-credentials`）以及调用方 JWT 透传或交换（`auth.passthrough`）：

```hcl
secret catalog_oauth oauth2 {
  token_url     = "https://idp.example.com/oauth/token"
  client_id     = env("GOOSE_CATALOG_CLIENT_ID")
  client_secret = file("./secrets/catalog_client_secret")
  audience      = "iceberg-prod"
}

mount prod_lake iceberg_rest "https://catalog.example.com" {
  warehouse = "analytics"
  auth      = secret.catalog_oauth
}
```

```sql
SHOW SCHEMAS IN prod_lake;
SELECT region, SUM(amount) FROM prod_lake.mart.revenue GROUP BY 1;
```

### 4. 表压缩与元数据维护（`OPTIMIZE TABLE`）

对于路径直管的 Iceberg 表，可以使用 `OPTIMIZE TABLE` 合并碎片数据文件、重写 Manifest 清单、过期旧快照并清理孤儿文件：

```sql
OPTIMIZE TABLE './warehouse/orders' (
  ALL,
  TARGET_FILE_SIZE_MB 128,
  SORT_BY (o_orderdate, o_orderkey),
  RETAIN_LAST 5
);
```

注意：由文件目录挂载或 REST Catalog 托管的命名 Iceberg 表需要通过对应 `Catalog` 协调元数据提交，GooseDB 会拒绝直接对这类表名执行 `OPTIMIZE`。完整的编码属性与 DDL 选项请参阅 [开放表与文件格式参考 (EN)](/reference/formats/open-formats) 与 [DDL 与 DML 参考 (EN)](/reference/sql/dml-and-ddl)。
