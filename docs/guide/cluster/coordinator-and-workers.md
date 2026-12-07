# Coordinator & Workers

Scale SQL horizontally across stateless active-active coordinators (`goose serve`) and direct-TCP elastic workers (`goose worker`).

A coordinator started with `--memory-limit 128MiB` can dispatch a stage to a worker with a 1,280 MiB budget. By default the stage can use that worker budget. A job’s `limits.memory_limit` accepts bytes and caps each stage, subject to the caller’s quota and the worker’s own limit. For example, 536870912 limits that worker to 512 MiB.

The root of a completed distributed job’s JSON profile contains `stage_memory`. Each entry records the stage ID, the requested ceiling in bytes (null when omitted), and the distinct effective ceilings reported by participating workers (null for an unbounded pool). The worker pool covers the whole stage, including exchange buffers. Concurrent stages also share the worker’s process budget.

## Starting a Coordinator & Workers

```sh
# 1-command local cluster (1 coordinator + 2 workers + embedded Web Console at :8080)
docker compose -f deploy/compose.yaml up --build

# Or run natively (loopback runs unauthenticated; non-loopback requires client auth, --dev-token, or --insecure-no-auth)
goose serve -w /etc/goose/Goosefile --http 127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token

# Direct-TCP worker (binds 0.0.0.0:0 and auto-detects its coordinator-facing IP by default;
# pass --direct-bind 0.0.0.0:9001 or --advertise <HOST:PORT> for fixed firewall/NetworkPolicy ports)
goose worker --join http://127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token --threads 4 --idle-exit-secs 120
```

See [Operations Runbook](/guide/cluster/operations-runbook) for production Kubernetes manifests, Prometheus alerts, Grafana dashboards, hot `Goosefile` reload, and upgrade procedures.

**Shared outputs**: `goose serve` rejects relative local output paths (`COPY ... TO './out.goose'`); write to a mounted catalog, object-store URI, or absolute shared path.

### Worker Transport & Isolation

| Setting | Flags / Env | Registration & Liveness |
| --- | --- | --- |
| **Direct TCP P2P (Default)** | `--join <COORDINATOR_URL>` (or `GOOSE_COORDINATOR_URL`), optional `--direct-bind <HOST:PORT>` (defaults to `0.0.0.0:0` with cluster auth or `GOOSE_INSECURE_NO_AUTH=true`, else loopback `127.0.0.1:0`), optional `--advertise <HOST:PORT>` / `GOOSE_ADVERTISE_HOST` / `POD_IP`, and `--cluster-token-file <PATH>` | Discovers coordinator metadata from `GET /api/v1/internal/worker/bootstrap`, registers via `POST /api/v1/internal/worker/register`, authenticates RPCs with the cluster token, heartbeats every `3s` (`30s` eviction), and drains via `POST /api/v1/internal/worker/{id}/drain` (or `/api/v1/admin/workers/{id}/drain` for `cluster:admin`). |

`--cluster-token-file` (`GOOSE_CLUSTER_TOKEN_FILE`, `[auth].cluster_token_file`) isolates worker HTTP and direct TCP RPCs from client Bearer auth. When `--advertise`, `GOOSE_ADVERTISE_HOST`, and `POD_IP` are unset on a wildcard bind (`0.0.0.0` / `::`), the worker selects its outbound local IP toward the coordinator automatically via UDP route lookup. Workers hold no catalog state or host secrets: the coordinator embeds pre-pruned scan descriptors and table-scoped storage grants per stage, receives live progress updates, and drains active stage handlers on cancellation.

## Adaptive Scale-Up & Shuffle

1. **Small scan (`< --scale-out-threshold`, default `64MiB`)**: Runs on the coordinator at `0 ms` scheduling overhead.
2. **Cold cluster + medium scan (`< max(1GiB, --scale-out-threshold)`)**: Runs locally immediately and pre-warms workers asynchronously.
3. **Full distributed**: Leases `ceil(scan_bytes / 256MiB)` workers (`1..=--max-workers`), retrying read-only OOM queries with `2×` workers up to `--max-workers`.

Partitions exchange across **64 virtual shuffle buckets** (`32 MiB` credit window; `2 GiB` or 15% cgroup worker inbox cap). Inter-stage AQE switches small join inputs to broadcast (`<= 16 MiB`), coalesces buckets toward `64 MiB`/worker, and splits skewed buckets (`>= 64 MiB` and `>= 8×` median).

| `--shuffle-mode` | Behavior |
| --- | --- |
| `auto` (default) | Uses `direct-tcp` worker-to-worker shuffle. |
| `direct-tcp` | Direct worker-to-worker TCP shuffle. |
| `object-store` | Exchanges partitions under `<shuffle_uri>/job_<id>/...` with automatic cleanup. |

## Multi-Tenant Fair Scheduling

Tenants (`tenant_id`, default `"default"`, `weight` `1..=10_000`, default `100`) share CPU, I/O, and worker slots proportionally while keeping uncontended queries on a `~1 ns` fast path:
- **CPU**: Cooperative `2.5 ms` quanta with caller parking under multi-tenant contention.
- **Object I/O**: Caps concurrent remote range fetches (`128` permits) ordered by tenant byte virtual time, releasing permits on abort or `LIMIT`.
- **Cluster worker slots**: Schedules queued jobs by lowest tenant virtual runtime (`>= 30 s` starvation preemption, intra-tenant shortest-job-first) and propagates caller weights to workers.

## Provisioners & Pool Flags

Select an autoscaler with `--provisioner <KIND>` (`GOOSE_PROVISIONER`, `[pool].provisioner`):

| Provisioner | Flags | Behavior |
| --- | --- | --- |
| `manual` (default) | None | Exposes `desired_workers` at `GET /api/v1/autoscaler/metrics` for KEDA or external scalers. |
| `webhook` | `--provisioner-webhook <URL>`, optional `--provisioner-webhook-token` | Sends desired pool JSON on state changes (SSRF-checked). |

| Flag | Default | Description |
| --- | --- | --- |
| `--min-workers` / `--max-workers` | `0` / `16` | Desired worker bounds |
| `--idle-ttl-secs` | `120` | Idle warm worker drain timeout |
| `--scale-out-threshold` | `64MiB` | Local scan threshold when warm workers exist |
| `--drain-timeout-secs` | `25` | Graceful drain timeout on `SIGTERM`/`SIGINT` |
| `--idle-exit-secs` | none | Idle self-exit (`0`) for `serve` and `worker` |

Defaults also manage cold scale-out (`1 GiB`), worker sizing (`256 MiB`/worker, `4` concurrent slots/worker), and provisioning grace/timeout (`3s`/`60s`).

## TOML Configuration & `SIGHUP` Reload

Pass `--config /etc/goose/server.toml` (`GOOSE_SERVER_CONFIG`); unknown keys fail startup:

```toml
[server]
http = "0.0.0.0:8080"
workspace = "/etc/goose/Goosefile"
scratch_dir = "/scratch"
shuffle_mode = "auto"
drain_timeout_secs = 25
[auth]
cluster_token_file = "/etc/goose-auth/cluster-token"
token_file = "/etc/goose-auth/token" # or [[auth.tokens]], hmac_* (HS256), oidc_* (RS256/ES256 JWKS; see /guide/cluster/security-and-deployment)
[execution]
threads = 4
memory_limit = "512MiB" # optional; defaults to cgroup / 8 per slot (4 slots)
[cache]
cache_disk = "4GiB"
[pool]
provisioner = "manual"
min_workers = 0
max_workers = 16
idle_ttl_secs = 120
```

On Unix, `SIGHUP` re-validates `-w`/`--workspace` (`Goosefile`) and swaps it atomically without interrupting running queries or discarding the prior config on failure.

**Multi-coordinator sticky routing**: Coordinators hold job state in memory only with no peer state sharing; route `/api/v1/jobs/{id}*` on `X-Goose-Coordinator-Id` (or load-balancer stickiness).
