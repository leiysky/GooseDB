# Declarative Workspace DSL (`Goosefile`)

Declare catalog mounts, scoped credentials, default namespaces, and session settings outside SQL in a `Goosefile`, REPL commands, or job JSON.

> **Tip:** Looking for copy-paste cloud storage and catalog recipes? See [Data Sources & Catalogs](/guide/data-sources) for S3, GCS, Cloudflare R2, Alibaba Cloud OSS, and Apache Iceberg configurations.

## Inspect and format a Goosefile

Run these commands next to the Goosefile or give a file path after the subcommand.

```sh
goose workspace check
goose workspace check candidate.goose --posture remote --format json
goose workspace plan --format json
goose workspace fmt --check
goose workspace fmt --write
```

`check` validates declarations, references, endpoints and equal-scope conflicts offline. Nested scopes use the longest matching path prefix. `plan` lists declared settings, mounts, statically known sample tables and credential sources. Its JSON `settings` object only includes values declared in the file. Use `.settings` in the REPL to see session overrides. A directory or catalog with unknown contents is marked for runtime discovery. Expressions such as `env(...)` and `file(...)` are evaluated at execution time. Both commands accept `--format json` and omit credential values.

| Declaration | Trusted host (default) | Remote job |
| --- | --- | --- |
| Host expression in a secret | `token = env("CATALOG_TOKEN")` is deferred | Host expressions are rejected. Literal scoped credentials are supported. |
| File-backed mount | `mount raw directory "./data"` is allowed | Local directories are rejected. A sample mount such as `mount demo sample "tpch"` is allowed. |
| Storage endpoint | Loopback can be used for a local service | Public storage endpoints are allowed. Loopback, private and metadata destinations are blocked. |
| ECS instance role | Explicit `aliyun_ecs` with an HTTPS S3-compatible OSS endpoint is allowed. A native OSS hostname is rejected. | Workload credential sources are rejected. |

`fmt` writes the complete formatted configuration to stdout, including literals you typed. It keeps comments and declaration and property order. Use `--write` to replace the file, preserving its permissions and following a symlink to its target. In CI, `check` and `fmt --check` exit 0 on success, 1 on a validation or formatting difference, and 2 on usage or file errors.

In the SQL REPL, inspect session values with `.settings` or `.settings stage_execution_mode`. Enter `set stage_execution_mode = "batch";` to override the value for future queries and `unset stage_execution_mode;` to restore the loaded workspace value. Each submitted remote job retains its own settings. The coordinator validates edits before the REPL records them. The existing `.set` command controls terminal display settings.


## Read local and remote catalogs in one session

Bind a catalog to a named connection in the region where the data lives. The coordinator must already expose a catalog with the same name. To try this example, add `mount prod sample "tpch"` to its server workspace.

Save these two lines in the client Goosefile.

```hcl
mount prod remote "sg"
mount files directory "./data" { read_only = true }
```

Define the destination and token file in a trusted `client.toml`. Use letters, digits and underscores for the connection name, starting with a letter or underscore.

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

The first query runs locally. The second returns `{"compute":"sg","workspace":{}}` without contacting the coordinator or opening tables. The third returns 5 from the remote sample catalog. The last reads a local file such as `data/customers.csv`. Substitute your own table name.

- Select the workspace explicitly with `-w`, `GOOSE_WORKSPACE` or a trusted `client.workspace` setting. The CLI accepts connections from user, system or explicit `--config` files. Automatic project discovery alone cannot enable offload.
- A read can reference several catalogs on the same connection. With `use prod`, unqualified names resolve there after registered session tables. Paths and table functions count as local sources. Mixed sources, multiple connections and remote writes fail before submission.
- The client sends SQL, bound parameters, the applicable default namespace and native settings. Local mounts, storage secrets and `custom.*` settings stay on the client. Remote job workspaces reject `remote` declarations. Connection errors propagate to the caller.
- Submit a background job with `goose sql --config client.toml -w Goosefile --detach -c 'SELECT * FROM prod.region'`. The CLI prints a numeric ID scoped to the lifetime of the original coordinator. Fetch the result from that coordinator with `goose job --config client.toml --connection sg result <id>`. See the [Python example](/guide/embed/python).

## Example `Goosefile`

```hcl
use lake.analytics
set timezone = "Asia/Singapore"
// OAuth2 credentials for an Iceberg REST catalog
secret catalog_oauth oauth2 {
  token_url     = "https://idp.example.com/oauth/token"
  client_id     = env("GOOSE_CATALOG_CLIENT_ID")
  client_secret = file("./secrets/catalog_client_secret")
  audience      = "iceberg-prod"
}
# Scoped S3 credentials via AWS credential chain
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

- `secret` and `mount` blocks are order-independent, checked with line/column diagnostics before execution, and allow `#` or `//` comments.
- Local `goose`, `directory` and `iceberg` mounts resolve relative paths from the directory containing the Goosefile. The same rule applies to `file(...)`, `token_file` and `credential_path`. A leading `~` expands to the home directory. URIs stay unchanged.

## Grammar & Statements

| Statement | Scope | Purpose |
| --- | --- | --- |
| `use <catalog>[.<namespace>]` | File & REPL | Set default catalog (and optional namespace) for unqualified table names |
| `set <key> = <scalar>` | File & REPL | Set a session variable |
| `secret <id> <kind> { ... }` | File & REPL | Declare a scoped credential (`s3`, `aws`, `r2`, `gcs`, `azure`, `bearer`, `oauth2`, `iceberg`) |
| `mount <alias> <kind> "<uri>" [{ ... }]` | File & REPL | Register a lazy catalog mount (`goose`, `directory`, `iceberg`, `iceberg_rest`, `sample`, `remote`) |
| `unmount <alias>` | REPL only | Remove a mount (restores built-in `sample` if shadowed) |
| `unset <key>` | REPL only | Clear a session setting |

Each file accepts one `use` declaration and one `set` per key. Repeating a key reports the location of the second declaration. Interactive edits can replace earlier values.

| Session setting | Accepted values |
| --- | --- |
| `stage_execution_mode` | `"auto"` (default), `"interactive"` for pipelined execution, or `"batch"` for materialized stages and replay |
| `max_inflight_reads` | Positive 32-bit integer |
| `max_cell_input_rows` | Positive integer |
| `max_cell_input_bytes` | Positive byte count or size string such as `"128MiB"` |
| `timezone` | Nonempty string |
| `custom.<name>` | Application value, either a scalar or a list of scalars |

Unknown keys fail validation in Goosefiles, interactive edits and job JSON. For application variables, rename both the declaration and the lookup, for example from `enabled` to `custom.enabled`. Use `secret` for credentials because settings appear in inspection output. Configure startup resources at launch and tenant identity through the session or coordinator.

### Value & Reference Expressions (scalars, `[scalar, ...]` lists, or references)

| Expression | Behavior | Allowed Remotely? |
| --- | --- | --- |
| `env("VAR")` | Reads a host environment variable | **No** |
| `file("/path")` | Reads a host file (`<= 1 MiB`, trims trailing newline) | **No** |
| `aws_chain()` / `aws_chain("profile")` | Reads AWS INI/env chain (`~/.aws/config`, `~/.aws/credentials`, `AWS_*`) | **No** |
| `secret.<id>` | Binds a declared secret to a mount | **Yes** (if secret is allowed) |
| `auth.passthrough` | Forwards or exchanges the caller JWT to Iceberg REST | **Yes** |
| `auth.oidc_sts` | Requests temporary S3 credentials via `AssumeRoleWithWebIdentity` | **Yes** |

### AWS workload credentials

On an EC2 coordinator with an attached instance role, select IMDSv2 explicitly.

```hcl
secret warehouse s3 {
  scope = "s3://analytics/warehouse/"
  region = "us-east-1"
  auth = aws_chain()
  sources = ["imds"]
}
```

With an explicit `sources` list, GooseDB tries `env`, `profile`, `web_identity`, `container` and `imds` in the order you specify. GooseDB advances when a provider reports that it has no credentials. A provider error stops the chain. For example, with `["imds", "env"]`, disabling IMDS skips it, while failure to obtain an IMDSv2 session token stops resolution before the environment provider runs. For an OIDC workload, set `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE` on the host and select `["web_identity"]`. For EKS Pod Identity or ECS task roles, select `["container"]`. For cross-account access, add `role_arn` and optionally `external_id`, `role_session_name`, or `duration = "1h"`. STS uses the regional HTTPS endpoint by default. Set `sts_endpoint` to the regional or global AWS STS URL for this partition to select it explicitly. A named profile can also specify `source_profile` and a role ARN.

On Alibaba Cloud ECS, configure the instance RAM role as the source in a trusted Goosefile. The client obtains an IMDSv2 token and refreshes the role credentials before expiration. Public and internal S3-compatible OSS endpoints (`s3.oss-<region>.aliyuncs.com` and `s3.oss-<region>-internal.aliyuncs.com`) use virtual-hosted addressing by default.

```hcl
secret analytics s3 {
  scope = "s3://goosedb-test/"
  region = "cn-hangzhou"
  endpoint = "https://s3.oss-cn-hangzhou-internal.aliyuncs.com"
  auth = aws_chain()
  sources = ["aliyun_ecs"]
}
```


The default refresh lead is five minutes, capped at half the credential lifetime. Override it with `refresh_before = "2m"`. A transient refresh error can use the previous lease until it expires. Each worker receives a scoped credential snapshot with its expiration. Sources and refresh handles stay on the trusted host. Omitting `sources` preserves the existing environment and shared-profile behavior.

## Secret Kinds

| `kind` | Target Schemes / Catalogs | Supported Properties |
| --- | --- | --- |
| `s3` / `aws` / `r2` | `s3://`, `s3a://`, `s3n://` | `scope`, `region`, `endpoint`, `url_style` (`path` \| `virtual` \| `virtual_hosted`), `key_id` (`access_key_id`), `secret` (`secret_access_key`), `session_token`, `auth = aws_chain(...)` |
| `gcs` | `gs://`, `gcs://` | `scope`, `credential_path`, `token`, `token_file` |
| `azure` | `az://`, `azblob://`, `abfs://`, `abfss://` | `scope`, `account_name`, `sas_token`, `key_id`, `secret`, `endpoint` |
| `bearer` | Bearer Iceberg REST catalogs | `scope`, `token`, `token_file` |
| `oauth2` | OAuth2 Iceberg REST catalogs | `scope`, `token_url` (`oauth2_server_uri`), `client_id`, `client_secret`, `audience` (`oauth2_scope`) |
| `iceberg` | General Iceberg REST catalogs | `scope`, `token`, `token_file`, `token_url` (`oauth2_server_uri`), `client_id`, `client_secret`, `audience` (`oauth2_scope`) |

Longest path-component `scope` prefix wins (unscoped object secrets narrow to the target bucket/container); object stores disable ambient env/IMDS lookups unless explicitly declared; `.workspace show`, logs, and diagnostics redact secret values.

## Mount Kinds & Delegated Credentials

| `kind` | Description | Read-Only? | Supported Properties |
| --- | --- | --- | --- |
| `goose` | Single-file `.goose` columnar database | Optional (`read_only = true`) | `read_only`, `auth` |
| `directory` | Local or object-store directory (`.parquet`, `.csv`, `.tsv`, `.jsonl`, `.ndjson`, `.goose`, custom plugins) | Optional (`read_only = true`) | `read_only`, `auth` |
| `iceberg` | Registered Iceberg tables in a local or object-store warehouse | Optional (`read_only = true`) | `read_only`, `auth` |
| `iceberg_rest` | Apache Iceberg REST catalog (`None`, `Bearer`, `OAuth2`, `vended-credentials`) | Optional (`read_only = true`) | `read_only`, `warehouse`, `prefix`, `endpoint`, `auth` (`secret.<id>` or `auth.passthrough`) |
| `remote` | Client binding to a same-named coordinator catalog | Read-only | None |
| `sample` | Built-in sample dataset (`tpch`, `telemetry`, `market`) | **Always `true`** | `read_only`, `sf` (`scale_factor`), `seed` |

A writable `iceberg` mount can register existing tables anywhere under its warehouse. After `mount lake iceberg "s3://analytics/warehouse"`, run:

```sql
REGISTER TABLE lake.sales.events USING ICEBERG LOCATION 's3://analytics/warehouse/events';
SHOW TABLES FROM lake.sales;
SELECT * FROM lake.sales.events LIMIT 10;
```

Create a new table directly on the mount, or use `LOCATION` to choose an empty directory under that warehouse. The default for `lake.sales.clicks` is `sales/clicks` under the warehouse.

```sql
CREATE TABLE lake.sales.clicks (id BIGINT);
INSERT INTO lake.sales.clicks VALUES (42);
CREATE TABLE lake.sales.archive LOCATION 's3://analytics/warehouse/imports/archive'
AS SELECT * FROM lake.sales.clicks;
```

Each write publishes a single table revision. A concurrent writer that loses the commit receives a conflict. Submit the SQL again to use the new revision.

Use a table directory to discover its current revision or supply an exact `*.metadata.json` file to pin one. Registration returns the table name and Iceberg UUID, and leaves the data files in place. Coordinate the handover with the previous writer before registration. Subsequent changes by an independent writer do not advance the catalog pointer. Repeating registration for the same name, location and UUID preserves the published revision.

Every session mounts `sample` (`sample.tpch.*`, `sample.telemetry.*`, `sample.market.*` at `sf = 0.01`) unless shadowed by `mount sample ...`. Unquoted SQL names resolve catalog tables only; use `'path'` or `read_*()` for file scans.

```hcl
mount lake iceberg_rest "https://catalog.example.com" {
  auth = auth.passthrough
  token_exchange_uri = "https://id.example.com/oauth/token" # or oauth2_server_uri, subject_token_type, requested_token_type
  audience = "lake"
  scope = "catalog.read"
}
mount events directory "s3://analytics/events" {
  auth = auth.oidc_sts
  role_arn = "arn:aws:iam::123456789012:role/EventsReader"   # optional sts_endpoint, role_session_name, session_policy
  region = "us-east-1"
}
```

Omit `token_exchange_uri` to forward the caller JWT directly; see [Security & Deployment](/guide/cluster/security-and-deployment).

## File Mode, CLI Discovery & `SIGHUP`

- **File vs. REPL**: Files anchor relative paths to the `Goosefile` directory, reject duplicate names, and forbid `unmount`/`unset`; interactive REPL statements anchor to CWD and overwrite duplicate names.
- **`goose sql`**: Loads `-w` / `--workspace <FILE>` (`GOOSE_WORKSPACE`), or auto-discovers `./Goosefile` then `~/.config/goose/workspace.goose` for local SQL unless `--no-workspace` is passed. Remote SQL (`--endpoint` or `GOOSE_ENDPOINT`) skips auto-discovery and loads a client workspace only when `-w` or `GOOSE_WORKSPACE` is set. Scaffold a starter file with `goose sql --init-workspace [PATH]`.
- **`goose serve`**: Loads `-w` / `--workspace <FILE>`, `GOOSE_WORKSPACE`, or `[server].workspace` (never auto-loading `./Goosefile`). Unix `SIGHUP` validates and swaps the updated file atomically.

To fetch a private remote Goosefile on a trusted host, set `GOOSE_WORKSPACE_AUTH_FILE` to the path of a local Goosefile containing a secret scoped to the remote object. For example:

```goose
secret bootstrap s3 {
  scope = "s3://config-bucket/workspaces"
  key_id = file("/run/secrets/workspace-id")
  secret = file("/run/secrets/workspace-key")
}
```

Without a bootstrap file, remote workspace reads are anonymous. Remote client sessions cannot load host bootstrap credentials. For ordinary secrets, supply values explicitly or use trusted Goosefile field expressions such as `env(...)` and `file(...)`. The legacy `env`, `file` and `credential_chain` provider names have been removed.

- **REPL**: Run workspace statements inline, use `.workspace [show|init [path]|load <file>|reset]`, or switch targets with `.connect <url>`. Literal `secret` blocks never write to `~/.goose_history`.

## Host vs. Remote Policy & JSON Envelope

| Context | Allowed Capabilities | Rejected |
| --- | --- | --- |
| **Host (`serve -w`, local `sql -w`, writable Python/C)** | `env(...)`, `file(...)`, `aws_chain(...)`, local `.goose` / `directory` mounts | Paths outside `--allow-local-paths` / configured local roots |
| **Remote (`POST /api/v1/jobs`, `--endpoint` REPL, `read_only` embed)** | Ephemeral literal secrets, `auth.passthrough`, `auth.oidc_sts`, public HTTPS endpoints | `env(...)`, `file(...)`, `aws_chain(...)`, `token_file`, `credential_path`, local mounts, loopback/private/CGNAT/ULA/link-local/metadata URLs |

```json
{
  "sql": "SELECT region, SUM(amount) AS rev FROM lake.orders GROUP BY 1",
  "wait_ms": 1000,
  "workspace": {
    "use": "lake.analytics",
    "settings": { "timezone": "Asia/Singapore" },
    "secrets": { "ephemeral_s3": { "kind": "s3", "scope": "s3://raw-events/tenant-42/", "key_id": "ASIA...", "secret": "...", "session_token": "..." } },
    "mounts": { "lake": { "kind": "iceberg_rest", "uri": "https://catalog.example.com", "warehouse": "prod", "auth": { "mode": "passthrough" } } }
  }
}
```

Per-request overlays stay in memory for one job only (zero secret persistence) and mix a canonical `blake3` digest into `idempotency_key` hashes.

## Remote read concurrency

Set `max_inflight_reads` to a positive integer to cap outstanding remote reads for one query on each worker. A mount can also set a limit for its storage authority. Multiple mounts on the same bucket or HTTP origin share the smallest configured limit.

```text
set max_inflight_reads = 64
mount events directory "s3://analytics/events" { max_inflight_reads = 16 }
```

HTTP jobs can supply `limits.max_inflight_reads` for a single submission. The job captures the operator's read limits at submission. Session, workspace and request settings can tighten those limits. The worker applies the query limit across all its storage reads and enforces each configured storage authority limit within that same query. All of a query's Parquet scans, files and retry attempts share the permits on that worker. Each attempt holds its permit until the response body completes or drops. The host scheduler still admits all transfers and defaults to 128. An unset cap uses existing host admission. For mixed workloads, start with 32–64 reads per query and measure short-query p99 alongside large-scan throughput. Lower values leave more host capacity available to other queries. With N participating workers and a cap of K, the combined upper bound is N × K.

On the coordinator's metrics endpoint, `goose_object_read_inflight` and `goose_object_read_inflight_bytes` report outstanding physical GET attempts and known requested range bytes on this host. Unbounded GETs are counted in `goose_object_read_inflight_unknown_size`. `goose_object_read_attempt_p99_microseconds` appears after the first attempt retires and covers the most recent 256 attempts, including errors and cancellations. The timer covers dispatch through body release.
