# Protocols, Metrics & Web Console

`goose serve` exposes an HTTP/1.1 Jobs API, Prometheus `/metrics`, and an embedded Web Console.

## HTTP API (`/api/v1/jobs` Control & Data Planes)

Limits: `256` connections, `15 s` I/O timeout, `64 KiB` headers, `16 MiB` body. JSON `POST` routes require `Content-Type: application/json` (`415`); duplicate `Host`/`Origin`/`Authorization`/`Content-Type`/`Content-Length`/`X-Goose-Tenant*` headers return `400`; foreign `Origin` headers or DNS-rebinding loopback `Host` headers return `403`.

When client auth is enabled, `/api/v1/*` and `/metrics` require `Authorization: Bearer <token>` (`401` with `WWW-Authenticate: Bearer` or `403` on missing scope), and worker routes accept only `--cluster-token-file`. Passing `X-Goose-Tenant` (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`) differing from the token tenant or `X-Goose-Tenant-Weight` (`1..=10000`, default `100`) requires `cluster:admin` (`403` otherwise); unauthenticated loopback/`--insecure-no-auth` servers honor tenant headers directly.

| Method & Route | Plane | Scope / Auth | Purpose |
| --- | --- | --- | --- |
| `GET /`, `GET /index.html` | Ops | Unauthenticated | Embedded Web Console single-file HTML bundle |
| `GET /healthz` | Ops | Unauthenticated | Liveness probe (`{"status":"ok","draining":bool}`) |
| `GET /readyz` | Ops | Unauthenticated | Readiness probe (`200` ready, `503` draining) |
| `GET /metrics` | Ops | `cluster:admin` | Prometheus text exposition (`0.0.4`) |
| `POST /api/v1/jobs` | Control | `query:read` / `query:write` | Submit 1 pure SQL statement + optional `workspace`, `limits`, `wait_ms` (`0..=5000`, default `1000`); returns `200`/`202` job metadata JSON (never inline rows) |
| `GET /api/v1/jobs` | Control | `query:read` / `query:write` / `cluster:admin` | List caller jobs (`?state=...&limit=50`), or all jobs with `cluster:admin` |
| `GET /api/v1/jobs/{id}` | Control | `query:read` / `query:write` / `cluster:admin` | Long-poll job state, progress, schema, and chunk manifest (`?wait_ms=0..5000`; `404` across callers) |
| `GET /api/v1/jobs/{id}/results` | Data | `query:read` / `query:write` / `cluster:admin` | Read a live cursor or page a completed result using zero-based `offset` or `chunk` and optional `limit`. Select the format with `Accept` |
| `DELETE /api/v1/jobs/{id}` | Control | `query:read` / `query:write` / `cluster:admin` | Idempotently cancel a job |
| `GET /api/v1/tables` | Introspection | `query:read` | Baseline catalog and mount listing |
| `GET /api/v1/tables/{name}/maintenance` | Introspection | `query:read` / `cluster:admin` | File counts, small files (`< 16 MiB`), deletes, snapshots, compaction check |
| `GET /api/v1/notebooks`, `GET /api/v1/notebooks/{name}` | Console | `query:read` | List or read saved SQL Studio notebooks |
| `PUT /api/v1/notebooks/{name}`, `DELETE /api/v1/notebooks/{name}` | Console | `query:write` (or same-origin local browser) | Save or delete a SQL Studio notebook; see local `Origin` policy below |
| `GET /api/v1/queries`, `GET /api/v1/queries/{id}` | Introspection | `cluster:admin` | Recent query history and profiles |
| `GET /api/v1/cluster` | Introspection | `cluster:admin` | Worker pool snapshot and sandbox posture |
| `POST /api/v1/admin/workers/{id}/drain` | Admin | `cluster:admin` | Drain the observed worker registration by sending its decimal-string `generation` from the cluster snapshot; an empty request drains the current registration |
| `GET /api/v1/cluster/worker-slots` | Introspection | `cluster:admin` | On-demand worker slot occupancy, WFQ CPU drivers, and arbitration events |
| `GET /api/v1/cache`, `GET /api/v1/cache/stats` | Introspection | `cluster:admin` | Coordinator and worker L1/L2 object cache2 diagnostics |
| `GET /api/v1/autoscaler/metrics` | Introspection | `cluster:admin` | `desired_workers`, active/queued queries, `scale_to_zero_ready`, `drain_worker_ids` |
| `/api/v1/internal/worker/*` | Internal | Cluster token (`--cluster-token-file`) | Worker bootstrap, registration, heartbeat, internal drain |

### Job Control Guarantees

- **SQL jobs** execute semicolon-separated statements in order and return the last result. The coordinator checks access before starting a script that writes. Jobs reject empty input, session DDL (`ATTACH`, `DETACH`, `CREATE/DROP/SHOW SECRET`, `USE`, `SET`), and `TEMP TABLE` DDL.
- **Request schema & quotas**: `{ sql, params?, idempotency_key?, wait_ms?, timeout_ms?, memory_limit?, max_scan_bytes?, limits?: { timeout_ms?, memory_limit?, max_scan_bytes? }, result_mode?, workspace? }`. Non-empty `workspace` requires `query:write`, applies ephemerally in memory (oversized results use `<scratch-dir>/results` or `memory://job_<id>.parquet`), and never persists secrets. Limits clamp to `min(server_default, principal_cap, request_limit)`; exceeding `max_concurrency` returns `429` (`quota_exceeded`, `Retry-After: 1`).
- **Idempotency & progress**: `idempotency_key` binds to `(tenant_id, owner_subject, hash(sql, params, workspace_fingerprint, limits, result_mode))` (`409 cas_conflict` on mismatch). Responses set `X-Goose-Coordinator-Id` and return `owner_subject`, `tenant_id`, `schema`, live `progress` (`phase`, `current_stage`/`total_stages`, `splits_done`/`splits_total`, `rows_scanned`, `bytes_scanned`, `estimated_scan_bytes`, `spilled_bytes`, `active_workers`), and `result` (`total_rows`, `total_bytes`, `chunk_count`, `preferred_chunk_rows: 65536`, `binary_encoding: "hex"`, `expires_at_ms`).

### Data-Plane Negotiation (`/results`)

The default result mode and `spill_parquet` support repeated reads after the job succeeds. A pending job returns `409`, an expired result returns `410`, and an unknown job or chunk returns `404`. The response sets `Vary: Accept` and returns `406` for an unsupported format.

For a single read-only statement, submit `"result_mode": "stream_arrow"` and immediately request `GET /api/v1/jobs/{id}/results?wait_ms=5000` on the same coordinator. A `202` JSON job record means the first batch is pending. Repeat the GET until the server returns `200` with the requested Arrow, NDJSON, CSV or TSV body. The cursor accepts one reader. A slow reader applies backpressure and closing the connection early cancels the job. After a truncated response, read the job record for its terminal error. A consumed live cursor returns `410`.

Python remote `sql()` opens the live Arrow cursor. Use `submit()` to retain the result for later reads.

| `Accept` Header | Format & Lossless Types |
| --- | --- |
| `application/vnd.apache.arrow.stream` (default / `*/*`) | Arrow IPC Stream preserving `Decimal`, `TimestampMicros`, `Date32`, `UInt64`, `Binary`, `goose.variant_json`, duplicate names, 0-row schemas |
| `application/x-ndjson` | Streaming NDJSON; `Int64`/`UInt64` beyond `±(2^53 - 1)` and `Decimal` as decimal strings, `Binary` as hex (repeated columns add `_2`, skipping existing names: `a, a, a_2, a` → `a, a_3, a_2, a_4`) |
| `text/csv` / `text/tab-separated-values` | RFC 4180 CSV or escaped TSV |
| `application/json` | `{ chunk_index, chunk_count, row_count, rows: [[...], ...] }` with identical string/hex encoding |

### Unauthenticated Local Notebook Writes (`Origin` Policy)

In unauthenticated local mode (loopback `goose serve` without client auth), `PUT /api/v1/notebooks/{name}` and `DELETE /api/v1/notebooks/{name}` intentionally require a browser same-origin `Origin` header matching `Host` (plus `Sec-Fetch-Site: same-origin` when present) and reject DNS-rebinding requests whose `Host` does not match the bound socket (`matches_socket`). This prevents untrusted web pages from modifying local notebooks via cross-origin requests.

Scripts or `curl` callers that write or delete notebooks without a browser `Origin` should run `goose serve` with client authentication enabled (`--auth-token` or OIDC granting the `query:write` scope) and send `Authorization: Bearer <token>`.

## Prometheus `/metrics`

`GET /metrics` (`cluster:admin`) exposes standard Prometheus text exposition (`0.0.4`) covering `goose_build_info`, `goose_queries_total`, `goose_spill_bytes_total`, `goose_desired_workers`, `goose_healthy_workers`, `goose_draining_workers`, `goose_active_queries`, `goose_queued_queries`, `goose_queued_jobs`, `goose_provisioning_jobs`, `goose_scale_to_zero_ready`, `goose_draining`, `goose_io_queue_*`, `goose_tenant_*`, and `goose_object_cache_*` families.

## Embedded Web Console

Served at `GET /` as a single self-contained offline HTML bundle (`crates/goose-control/assets/console.html`, compiled from `console/` via `npm --prefix console run build`) with zero external requests, `Paper`/`Slate`/`Dark` palettes, `Cmd/Ctrl+K` quick jump, configurable polling (`Off`/`2s`/`5s`/`15s`/`30s`) with manual refresh, and a `401` unlock modal storing validated Bearer tokens only in tab `sessionStorage` / memory (`GET /api/v1/jobs?limit=0`):

1. **Overview**: Coordinator health (`/healthz`/`/readyz`), sandbox posture, worker/slot/cache2 KPI summary, recent queries table (with `1m`/`5m`/`15m`/`1h` filter and click-through to SQL Studio profile), and quick-connect snippets.
2. **SQL Studio** (default landing page): Multi-tab CodeMirror SQL editor with on-demand multi-cell notebook mode, auto-sizing editor height, column-first live catalog autocomplete, collapsible catalog and object-storage mount tree, curated SQL snippets, Goosefile Workspace drawer with `Check`, `Plan`, and `Format` (`POST /api/v1/jobs/validate-workspace`), live progress polling, viewport-based `/results` reads with full-result scrolling, column distribution sparklines, run timestamp and outdated-result indicator, active job cancellation, full-result CSV/JSONL/TSV/JSON downloads, sequential multi-statement execution with partial-result preservation, and inline editor diagnostics. Slow queries (at least two seconds), spills, and multi-worker execution expose a details menu with the profile, optimizer trace, and plans.
3. **Jobs & Batch**: Filterable queue (`QUEUED`..`CANCELLED`), live progress inspection, cancellation, chunked results, and direct profile jump.
4. **Data Sources**: Searchable catalogs/mounts, 25-row previews, `.goose`/Iceberg maintenance inspection and `OPTIMIZE`.
5. **Cluster**: `/healthz`/`/readyz` probes, per-worker live activity time-series & snapshot charts (active tasks, cache2 L1 RAM, cache hit ratio), worker drain button (`cluster:admin`), and an on-demand slot-arbitration timeline drawer (`GET /api/v1/cluster/worker-slots`).
6. **Cache**: Coordinator and worker two-tier L1/L2 object `cache2` diagnostics (`GET /api/v1/cache/stats`).
