---
title: Parquet, Iceberg & Cloud Storage
description: Query and write Apache Parquet, Apache Iceberg v1-v3, CSV/TSV, and JSON Lines across local files, Amazon S3, Cloudflare R2, MinIO, GCS, Azure Blob Storage, and Alibaba Cloud OSS.
---

# Parquet, Iceberg & Cloud Storage

GooseDB reads and writes Apache Parquet, Apache Iceberg (v1–v3 read, v2–v3 write), CSV/TSV, and JSON Lines directly on local filesystems and cloud object storage. Storage credentials and catalog mounts live outside SQL in a declarative [`Goosefile`](/reference/workspace-dsl) or session overlay, so queries remain identical from laptop scripts to stateless clusters.

> [!IMPORTANT]
> **Zero ambient cloud credentials by default**: GooseDB never implicitly reads host `AWS_*` environment variables, `~/.aws/credentials`, or cloud instance metadata endpoints (IMDS). Remote object-store requests run anonymously unless you explicitly declare a `secret` block in a trusted `Goosefile` or call `db.apply_workspace(...)`.

## 1. Local Files, Globs & `COPY ... TO`

Wrap file paths or glob patterns (`*`, `?`, `**`) in single quotes, or pass options to `read_parquet`, `read_csv`, `read_tsv`, and `read_json`:

```sql
-- Scan partitioned Parquet directories and inspect schemas
SELECT * FROM './events/dt=2026-01-*/part-*.parquet' LIMIT 10;
DESCRIBE './events/dt=2026-01-*/part-*.parquet';

-- Include the source path as a virtual column
SELECT filename, COUNT(*) AS rows
FROM read_parquet('./orders/*.parquet', filename = true)
GROUP BY filename;

-- Parse compressed CSV, TSV, and newline-delimited JSON
SELECT * FROM read_csv('./raw/*.csv.gz', header = true, nullstr = 'N/A');
SELECT payload ->> 'service' AS svc, COUNT(*) AS events
FROM read_json('./logs/*.jsonl')
GROUP BY 1;
```

Export query results to Parquet (default), partitioned directories, CSV, or JSON Lines with `COPY ... TO`:

```sql
COPY (SELECT * FROM sample.tpch.orders)
TO './exports/orders.parquet' (FORMAT PARQUET, COMPRESSION 'ZSTD(3)');

COPY (SELECT * FROM sample.tpch.orders)
TO './exports/orders_by_status/' (FORMAT PARQUET, PARTITION_BY (o_orderstatus), MODE OVERWRITE);

COPY (SELECT * FROM sample.market.instruments)
TO './exports/instruments.jsonl' (FORMAT JSONL);
```

## 2. Cloud Object Storage (`secret` & `mount`)

Declare scoped credentials and directory mounts in a `Goosefile` (loaded automatically by local `goose sql`, via `goose serve -w Goosefile`, or via `pygoose.connect(workspace="./Goosefile")`). GooseDB matches object URIs against the longest `scope` prefix and redacts secret values from logs and `.workspace show`.

### Amazon S3, Cloudflare R2, MinIO & Alibaba Cloud OSS

```hcl
# Amazon S3 via explicit environment variables
secret prod_s3 s3 {
  scope  = "s3://company-lake/"
  region = "us-east-1"
  key_id = env("AWS_ACCESS_KEY_ID")
  secret = env("AWS_SECRET_ACCESS_KEY")
}

# Amazon S3 via local shared profile or EC2 IMDSv2 role (opt-in)
secret role_s3 s3 {
  scope   = "s3://analytics-warehouse/"
  region  = "us-west-2"
  auth    = aws_chain()
  sources = ["imds"]
}

# Cloudflare R2
secret logs_r2 r2 {
  scope    = "s3://edge-logs/"
  region   = "auto"
  endpoint = "https://<account_id>.r2.cloudflarestorage.com"
  key_id   = env("R2_ACCESS_KEY_ID")
  secret   = env("R2_SECRET_ACCESS_KEY")
}

# Local MinIO or custom path-style S3 endpoint
secret local_minio s3 {
  scope     = "s3://staging/"
  region    = "us-east-1"
  endpoint  = "http://127.0.0.1:9000"
  url_style = "path"
  key_id    = env("MINIO_ROOT_USER")
  secret    = env("MINIO_ROOT_PASSWORD")
}

# Alibaba Cloud OSS (S3-compatible endpoint or ECS RAM role via sources = ["aliyun_ecs"])
secret cn_oss s3 {
  scope    = "s3://analytics-hz/"
  region   = "cn-hangzhou"
  endpoint = "https://s3.oss-cn-hangzhou.aliyuncs.com"
  key_id   = env("OSS_ACCESS_KEY_ID")
  secret   = env("OSS_ACCESS_KEY_SECRET")
}

mount raw directory "s3://company-lake/landing" {
  auth      = secret.prod_s3
  read_only = true
}
```

### Google Cloud Storage & Azure Blob Storage

```hcl
# Google Cloud Storage (gs:// or gcs://)
secret analytics_gcs gcs {
  scope           = "gs://analytics-gcs/"
  credential_path = "./secrets/gcp-service-account.json"
}

# Azure Blob Storage / ADLS Gen2 (az://, azblob://, abfs://, abfss://)
secret warehouse_az azure {
  scope        = "abfss://warehouse@acct.dfs.core.windows.net/"
  account_name = "acct"
  sas_token    = env("AZURE_SAS_TOKEN")
}

mount gcs_raw directory "gs://analytics-gcs/events" {
  auth      = secret.analytics_gcs
  read_only = true
}
```

### Applying Credentials Dynamically in `pygoose`

Pass a `Goosefile` path to `pygoose.connect(workspace="./Goosefile")` or apply Workspace DSL statements inline on an open session:

```python
import os
import pygoose

with pygoose.connect() as db:
    db.apply_workspace(
        f"""
        secret lake_s3 s3 {{
          scope  = "s3://company-lake/"
          region = "us-east-1"
          key_id = "{os.environ['AWS_ACCESS_KEY_ID']}"
          secret = "{os.environ['AWS_SECRET_ACCESS_KEY']}"
        }}
        mount raw directory "s3://company-lake/landing" {{
          auth      = secret.lake_s3
          read_only = true
        }}
        """
    )
    db.sql("SELECT COUNT(*) FROM 's3://company-lake/landing/orders/*.parquet'").show()
```

When connected to a remote `goose serve` coordinator, per-job workspace overlays accept literal scoped credentials, `auth.passthrough`, and `auth.oidc_sts`, while rejecting host `env(...)`, `file(...)`, and `aws_chain(...)` expressions.

## 3. Apache Iceberg: Three Ways to Query and Write

GooseDB reads Iceberg v1–v3 tables (including v2 positional/equality deletes and v3 Puffin deletion vectors) and writes v2 or v3 tables (default **v3**).

### Way 1: Direct Table Path (`read_iceberg` & `CREATE ... LOCATION`)

Scan or create an Iceberg table directory on local disk or object storage without configuring a catalog service:

```sql
-- Read the latest snapshot or pin a historical snapshot ID
SELECT * FROM read_iceberg('s3://company-lake/warehouse/sales/orders') LIMIT 10;
SELECT * FROM iceberg_scan('s3://company-lake/warehouse/sales/orders', snapshot_id = 48291042);

-- Create a new partitioned Iceberg v3 table at a path
CREATE ICEBERG TABLE orders_v3 (
  order_id BIGINT NOT NULL ENCODING 'delta',
  order_date DATE NOT NULL,
  amount DECIMAL(15, 2) COMPRESSION 'zstd(3)'
)
PARTITIONED BY (order_date)
LOCATION 's3://company-lake/warehouse/sales/orders_v3'
WITH (FORMAT_VERSION = 3);
```

### Way 2: Mount an Iceberg Warehouse or REST Catalog

Mount a storage-backed `iceberg` warehouse or an `iceberg_rest` catalog in your `Goosefile` to query tables by three-part name (`catalog.namespace.table`) and run `VERSION AS OF` time travel:

```hcl
secret catalog_oauth oauth2 {
  token_url     = "https://idp.example.com/oauth/token"
  client_id     = env("ICEBERG_CLIENT_ID")
  client_secret = file("./secrets/iceberg_client_secret")
  audience      = "iceberg-prod"
}

mount rest_lake iceberg_rest "https://catalog.example.com" {
  warehouse = "prod"
  auth      = secret.catalog_oauth
}

mount storage_lake iceberg "s3://company-lake/warehouse" {
  auth = secret.prod_s3
}

use rest_lake.sales
```

```sql
SHOW TABLES FROM rest_lake.sales;
SELECT * FROM orders VERSION AS OF 48291042 LIMIT 10;

CREATE TABLE storage_lake.sales.daily_revenue AS
SELECT o_orderdate, SUM(o_totalprice) AS revenue
FROM sample.tpch.orders
GROUP BY 1;
```

### Way 3: Register Existing Iceberg Tables (`REGISTER TABLE`)

Attach an existing Iceberg table directory (or a pinned `*.metadata.json` file) into a writable `iceberg` warehouse mount without copying data files:

```sql
REGISTER TABLE storage_lake.sales.events
USING ICEBERG LOCATION 's3://company-lake/warehouse/events';

SHOW TABLES FROM storage_lake.sales;
SELECT COUNT(*) FROM storage_lake.sales.events;
```

## Working Sets & Table Maintenance

- **Compact Iceberg tables**: Run `OPTIMIZE TABLE './orders_iceberg' (ALL, TARGET_FILE_SIZE_MB 128)` to rewrite small data files, compact manifests, expire old snapshots, and clean up orphan files.
- **Single-file `.goose` working sets**: Mount or open `.goose` containers (`mount work goose "./working.goose"`) when you want a self-contained local multi-table file with snapshot isolation.

See [Open Formats](/reference/formats/open-formats), [Workspace DSL (`Goosefile`)](/reference/workspace-dsl), [DML, DDL & Maintenance](/reference/sql/dml-and-ddl), and [Native `.goose` Format](/reference/formats/goose-format) for full syntax specifications.
