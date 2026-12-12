# Protocols, Metrics & Web Console

`goose serve` exposes an HTTP/1.1 Jobs API, a Prometheus `/metrics` endpoint, and a self-contained single-file Web Console.

## HTTP API (`/api/v1/jobs` Control & Data Planes)

Transport limits cap each coordinator listener at `256` concurrent connections, a `15 s` I/O timeout, `64 KiB` of headers, and a `16 MiB` request body. JSON `POST` routes require `Content-Type: application/json` (`415`); duplicate critical HTTP headers return `400`, and foreign `Origin` headers or DNS-rebinding loopback `Host` headers return `403`.

When client authentication is enabled, `/api/v1/*` and `/metrics` require `Authorization: Bearer <token>` (`401` with `WWW-Authenticate: Bearer`, or `403` on missing scope). Internal worker routes accept only `--cluster-token-file`. Overriding `X-Goose-Tenant` (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`) or `X-Goose-Tenant-Weight` (`1..=10000`, default `100`) requires `cluster:admin` (`403` otherwise); unauthenticated loopback or `--insecure-no-auth` coordinators honor tenant headers directly.

For access to a specific job or a submission with `inputs`, send the original `X-Goose-Coordinator-Id` header. A mismatched coordinator returns HTTP 409 before looking up those IDs. A submission can bind previously materialized results with `"inputs":{"prior":42}`. Job ownership, availability, row limits and byte limits apply.

A job's `progress.pool_wait_ms` includes time waiting for capacity across attempts. Its `provisioning_ms` counts only the intervals in `PROVISIONING`. The CLI and Python use these job endpoints without requiring access to cluster metrics.

After dispatch, `progress.routing_reason` describes the decision.

| Value | Meaning |
| --- | --- |
| `warm_lease`, `pool_lease` | The pool granted workers immediately or through the admission queue. |
| `below_threshold`, `local_cost` | A small scan or estimated execution cost favored the coordinator. |
| `cold_prewarm`, `provision_timeout` | The coordinator ran the plan while requesting warm capacity or after a timeout allowed by policy. |
| `workers_disabled`, `local_only` | The worker limit was zero or the plan could only run on the coordinator. |
| `automatic`, `direct`, `sample_load`, `explain` | Routing without a pool, a direct statement, sample loading or a plan preview. |

| Method & Route | Plane | Scope / Auth | Purpose |
| --- | --- | --- | --- |
| `GET /`, `GET /index.html` | Ops | Unauthenticated | Embedded Web Console single-file HTML bundle |
| `GET /healthz` | Ops | Unauthenticated | Liveness probe (`{"status":"ok","draining":bool}`) |
| `GET /readyz` | Ops | Unauthenticated | Readiness probe (`200` ready, `503` draining) |
| `GET /metrics` | Ops | `cluster:admin` | Prometheus text exposition (`0.0.4`) |
| `POST /api/v1/jobs` | Control | `query:read` / `query:write` | Submit semicolon-separated pure SQL statements (or a single read-only statement when `result_mode` is `"stream_arrow"`) with optional `workspace`, `limits`, and `wait_ms` (`0..=5000`, default `1000`); returns `200`/`202` job metadata JSON (never inline rows) |
| `GET /api/v1/jobs` | Control | `query:read` / `query:write` / `cluster:admin` | List caller jobs (`?state=...&limit=50`), or all jobs with `cluster:admin` |
| `GET /api/v1/jobs/{id}` | Control | `query:read` / `query:write` / `cluster:admin` | Long-poll job state, progress, schema, and chunk manifest (`?wait_ms=0..5000`; `404` across callers) |
| `GET /api/v1/jobs/{id}/results` | Data | `query:read` / `query:write` / `cluster:admin` | Read a live cursor or page a completed result using zero-based `offset` or `chunk` and optional `limit`; select format via `Accept` |
| `DELETE /api/v1/jobs/{id}` | Control | `query:read` / `query:write` / `cluster:admin` | Idempotently cancel a job |
| `GET /api/v1/tables` | Introspection | `query:read` | Baseline catalog and mount listing |
| `GET /api/v1/tables/{name}/maintenance` | Introspection | `query:read` / `cluster:admin` | File counts, small files (`< 16 MiB`), deletes, snapshots, compaction check |
| `GET /api/v1/notebooks`, `GET /api/v1/notebooks/{name}` | Console | `query:read` | List or read saved SQL Studio notebooks |
| `PUT /api/v1/notebooks/{name}`, `DELETE /api/v1/notebooks/{name}` | Console | `query:write` (or same-origin local browser) | Save or delete a SQL Studio notebook; see local `Origin` policy below |
| `GET /api/v1/queries`, `GET /api/v1/queries/{id}` | Introspection | `cluster:admin` | Recent query history and profiles |
| `GET /api/v1/cluster` | Introspection | `cluster:admin` | Worker pool snapshot and sandbox posture |
| `POST /api/v1/admin/workers/{id}/drain` | Admin | `cluster:admin` | Drain the observed worker registration by sending its decimal-string `generation` from the cluster snapshot; an empty body drains the current registration |
| `GET /api/v1/cluster/worker-slots` | Introspection | `cluster:admin` | On-demand worker slot occupancy, WFQ CPU drivers, and arbitration events |
| `GET /api/v1/cache`, `GET /api/v1/cache/stats` | Introspection | `cluster:admin` | Coordinator and worker L1/L2 object `cache2` diagnostics |
| `GET /api/v1/autoscaler/metrics` | Introspection | `cluster:admin` | `desired_workers`, active/queued queries, `scale_to_zero_ready`, `drain_worker_ids` |
| `GET /api/v1/autoscaler/plan` | Worker pool | `cluster:admin` | Absolute target and per-registration release decisions for an [external controller](/guide/cluster/provisioning) |
| `/api/v1/internal/worker/*` | Internal | Cluster token (`--cluster-token-file`) | Worker bootstrap, registration, heartbeat, internal drain |

### Worker provisioning plan

`GET /api/v1/autoscaler/plan` returns the coordinator ID, the absolute worker target, pool bounds and live registrations. The coordinator ID also appears in `X-Goose-Coordinator-Id`. Echo it on subsequent reads. A different coordinator or an inactive pool returns HTTP 409. Discard the previous plan on any error.

```json
{
  "coordinator_id": "site-1",
  "min_workers": 0,
  "max_workers": 2,
  "desired_workers": 1,
  "workers": [
    {"worker_id": "a", "generation": "91", "state": "Healthy", "releasable": false},
    {"worker_id": "b", "generation": "92", "state": "Draining", "releasable": true}
  ]
}
```

- `Joining` and `Healthy` count toward the target. Only healthy workers can receive query work. Count resources still starting in the provider inventory as well, deduplicating by worker ID.
- `Draining` blocks new work. `releasable` is true only after active tasks, pool slots and maintenance leases are clear. The generation is an opaque decimal string. Act only on an owned resource with the same worker identity. Omitted or offline workers have no release authorization.
- The snapshot excludes credentials and bootstrap settings. Configure worker networking and internal authentication with the provider. Existing webhook and metrics payloads are unchanged.

### Job Control Guarantees

- **Multi-statement scripts vs. live Arrow streaming**: `POST /api/v1/jobs` executes semicolon-separated pure SQL scripts sequentially and returns the final statement's result. The coordinator verifies write scopes across the entire script before executing any statement. Setting `"result_mode": "stream_arrow"` requires a single read-only SQL statement. Empty inputs, imperative session commands (`ATTACH`, `DETACH`, `USE`, `SET`), and `TEMP TABLE` DDL are rejected.
- **Request fields & quotas**:
  - Top-level fields: `sql`, optional `params`, `idempotency_key`, `wait_ms`, `stage_execution_mode`, `result_mode`, `workspace`, and `limits` (`timeout_ms`, `memory_limit`, `max_scan_bytes`, `max_inflight_reads`).
  - Supplying a non-empty `workspace` overlay requires `query:write`, applies ephemerally in memory for that single job, and never persists credentials. Oversized materialized results spill to `<scratch-dir>/results` or in-memory Parquet chunks.
  - Resource limits clamp to `min(server_default, principal_cap, request_limit)`; exceeding `max_concurrency` returns `429` (`quota_exceeded`, `Retry-After: 1`).
- **Idempotency & response envelope**:
  - `idempotency_key` binds to the caller's tenant, subject, SQL, parameters, workspace digest, limits, and result mode, returning `409 cas_conflict` on mismatched reuse.
  - Responses set `X-Goose-Coordinator-Id` and include `owner_subject`, `tenant_id`, output `schema`, live `progress` counters (`phase`, stages, splits, `rows_scanned`, `bytes_scanned`, `estimated_scan_bytes`, `spilled_bytes`, `active_workers`), and terminal `result` metadata (`total_rows`, `total_bytes`, `chunk_count`, `preferred_chunk_rows: 65536`, `expires_at_ms`).

### Data-Plane Negotiation (`/results`)

The default materialized result mode and `spill_parquet` allow repeated paged reads after `SUCCEEDED`. Pending jobs return `409`, expired results return `410`, unknown jobs or chunks return `404`, and unsupported `Accept` media types return `406` (`Vary: Accept`).

For single-statement read-only streaming, submit `"result_mode": "stream_arrow"` and immediately request `GET /api/v1/jobs/{id}/results?wait_ms=5000` on the same coordinator (`X-Goose-Coordinator-Id`). Repeat while `202` JSON records indicate the first batch is pending; once `200` arrives, one reader streams the response body with backpressure. Closing the stream early cancels the job, and re-reading a consumed live cursor returns `410`. In `pygoose`, `RemoteSession.sql()` uses `stream_arrow` automatically while `submit()` retains results for repeated reads.

| `Accept` Header | Format & Lossless Types |
| --- | --- |
| `application/vnd.apache.arrow.stream` (default / `*/*`) | Arrow IPC Stream preserving `Decimal`, `TimestampMicros`, `Date32`, `UInt64`, `Binary`, `goose.variant_json`, duplicate names, and 0-row schemas |
| `application/x-ndjson` | Streaming NDJSON; `Int64`/`UInt64` beyond `±(2^53 - 1)` and `Decimal` as decimal strings, `Binary` as hex (duplicate column names append `_2`, `_3`, ... skipping collisions) |
| `text/csv` / `text/tab-separated-values` | RFC 4180 CSV or escaped TSV |
| `application/json` | `{ chunk_index, chunk_count, row_count, rows: [[...], ...] }` using the same lossless decimal/hex encoding |

### Unauthenticated Local Notebook Writes (`Origin` Policy)

In unauthenticated loopback mode, `PUT /api/v1/notebooks/{name}` and `DELETE /api/v1/notebooks/{name}` require a browser same-origin `Origin` header matching `Host` (plus `Sec-Fetch-Site: same-origin` when present) and reject DNS-rebinding `Host` mismatches. This prevents external web pages from mutating local notebooks via cross-origin requests.

Automation scripts or `curl` callers without a browser `Origin` header should start `goose serve` with client authentication enabled (`--token`, `--token-file`, or OIDC granting `query:write`) and send `Authorization: Bearer <token>`.

## Prometheus `/metrics`

`GET /metrics` (`cluster:admin`) exposes Prometheus text format (`0.0.4`) across five metric families:

- **Build & lifecycle**: `goose_build_info`, `goose_draining`, and `goose_scale_to_zero_ready`.
- **Query & job throughput**: `goose_queries_total`, `goose_active_queries`, `goose_queued_queries`, `goose_queued_jobs`, and `goose_provisioning_jobs`.
- **Worker pool**: `goose_desired_workers`, `goose_healthy_workers`, and `goose_draining_workers`.
- **Memory, spill & WFQ**: `goose_spill_bytes_total` and `goose_tenant_*` fairness counters.
- **Storage & cache**: `goose_io_queue_*`, `goose_object_read_*`, and `goose_object_cache_*` L1/L2 counters.

## Embedded Web Console

`GET /` serves a self-contained air-gapped HTML bundle (`crates/goose-control/assets/console.html`) with zero external network requests, `Paper` / `Slate` / `Dark` themes, `Cmd/Ctrl+K` navigation, configurable auto-refresh (`Off` to `30s`), and an in-memory/`sessionStorage` Bearer token unlock modal.

| View | Capabilities |
| --- | --- |
| **Overview** | Coordinator liveness/readiness, sandbox posture, worker/slot/cache KPIs, `1m`–`1h` recent query list with profile click-through, and client connection snippets. |
| **SQL Studio** *(default)* |<ul><li>Multi-tab CodeMirror SQL editor with multi-cell notebook mode, live catalog autocomplete, mount tree browser, and curated SQL templates.</li><li>Goosefile Workspace drawer supporting offline `Check`, `Plan`, and `Format` (`POST /api/v1/jobs/validate-workspace`).</li><li>Sequential multi-statement execution with partial-result preservation, inline syntax diagnostics, live progress polling, and active job cancellation.</li><li>Viewport-windowed `/results` grid with column distribution sparklines, CSV/JSONL/TSV/JSON exports, and on-demand execution profile / optimizer trace drawers for slow (`>= 2 s`), spilled, or distributed queries.</li></ul> |
| **Jobs & Batch** | State-filtered job queue (`QUEUED` through `CANCELLED`), live progress counters, cancellation, paged result viewer, and profile links. |
| **Data Sources** | Searchable catalog and mount explorer, 25-row table previews, `.goose` and Iceberg file-fragmentation diagnostics, and one-click `OPTIMIZE`. |
| **Cluster** | Worker health probes, live per-worker task and L1 cache charts, graceful worker drain (`cluster:admin`), and WFQ slot-arbitration timelines (`GET /api/v1/cluster/worker-slots`). |
| **Cache** | Coordinator and worker two-tier L1 RAM / L2 disk `cache2` hit ratios and capacity diagnostics (`GET /api/v1/cache/stats`). |
