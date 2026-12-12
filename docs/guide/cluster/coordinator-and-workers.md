---
title: Coordinator & Workers
description: Run stateless GooseDB HTTP coordinators and direct-TCP elastic workers with adaptive local/distributed routing, autoscaling, and multi-coordinator sticky routing.
---

# Coordinator & Workers

GooseDB scales horizontally by pairing stateless HTTP coordinators (`goose serve`) with stateless direct-TCP execution workers (`goose worker`). Neither role requires an external metadata database: coordinators plan against object-store catalogs and dispatch self-contained stage fragments with scoped storage grants to workers.

## Starting a Coordinator & Workers

Launch a 1-coordinator + 2-worker local cluster with Docker Compose, or run `goose serve` and `goose worker` directly:

```sh
# Local 3-node cluster + embedded Web Console at http://127.0.0.1:8080
docker compose -f deploy/compose.yaml up --build

# Or run natively on a host:
goose serve -w /etc/goose/Goosefile --http 127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token

goose worker --join http://127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --threads 4 --scratch-dir /var/tmp/goose-worker --idle-exit-secs 120
```

- **Shared write targets**: `goose serve` rejects relative local sink paths (`COPY ... TO './out.parquet'`). Write distributed outputs to object-store URIs, mounted catalogs, or absolute shared paths.
- **Stage memory ceilings**. A worker shares its memory pool across concurrent stages. The pool normally gets half the detected cgroup limit or, without a cgroup limit, half the detected host memory. Omit `--memory-limit` to let each stage use the shared pool. An explicit worker limit must be positive and fit in that pool. Otherwise the worker reports the requested and available bytes before registering. The coordinator's own memory budget is independent.
- **Job ceilings**. A job can set `limits.memory_limit` in bytes. The caller quota and each worker's own budget can reduce the actual ceiling. Compare `dispatched_bytes` and `effective_bytes` in the completed job's `stage_memory` profile.

## Worker Registration & Network Topology

Workers hold no persistent catalog state and no host secrets. Each worker connects outbound to the coordinator, binds a direct-TCP peer listener for stage RPCs and shuffles, and drains cleanly on shutdown:

- **Internal cluster auth**: `--cluster-token-file <PATH>` (`GOOSE_CLUSTER_TOKEN_FILE`, `[auth].cluster_token_file`) authenticates worker registration, heartbeats (`3 s` interval, `30 s` eviction), and peer TCP streams separately from client Bearer tokens.
- **Bind & advertise addresses**: `--direct-bind <HOST:PORT>` defaults to `0.0.0.0:0` when cluster auth is configured (or `127.0.0.1:0` on unauthenticated loopback). On Kubernetes or firewalled networks, bind a fixed port (`--direct-bind 0.0.0.0:9001`) and set `POD_IP` or `--advertise <HOST:PORT>` if outbound route auto-detection does not match the routable address.

## Adaptive Routing & Shuffle Modes

Coordinators automatically choose local or distributed execution based on planned scan volume and warm worker availability:

1. **Small queries (`< --scale-out-threshold`, default `64MiB`)**: Execute directly on the coordinator with zero RPC scheduling overhead.
2. **Cold pool + medium scan (`< max(1GiB, --scale-out-threshold)`)**: Execute locally immediately while asynchronously signaling the provisioner to warm workers.
3. **Distributed scale-out**: Lease `1..=--max-workers` proportional to scan bytes (`256 MiB` target per worker). Read-only distributed queries that encounter `MemoryLimitExceeded` retry once with `2×` workers up to `--max-workers`.

| `--shuffle-mode` | Behavior |
| --- | --- |
| `auto` (default) | Streams compressed partitions worker-to-worker over direct TCP. |
| `direct-tcp` | Requires direct worker-to-worker TCP connectivity on the worker RPC port. |
| `object-store` | Exchanges shuffle partitions through `<shuffle_uri>/job_<id>/...` with automatic cleanup. |

Multi-tenant workloads share CPU, remote object-store range permits, and worker slots proportionally by `tenant_id` and `weight` (`1..=10,000`, default `100`). See [Distributed Execution](/architecture/distributed) for adaptive query execution (broadcast switching, partition coalescing, skew splitting) and three-layer fair-scheduling internals.

## Autoscaling & Pool Flags

Configure elastic worker scaling via CLI flags, environment variables, or `[pool]` in `server.toml`:

| Flag | Env Var | Default | Purpose |
| --- | --- | --- | --- |
| `--provisioner <KIND>` | `GOOSE_PROVISIONER` | `manual` | `manual` exposes `desired_workers` at `GET /api/v1/autoscaler/metrics` (for KEDA); `webhook` posts pool state changes to `--provisioner-webhook <URL>` |
| `--min-workers` / `--max-workers` | `GOOSE_MIN_WORKERS` / `GOOSE_MAX_WORKERS` | `0` / `16` | Minimum warm workers (`0` enables scale-to-zero) and upper pool bound |
| `--idle-ttl-secs <N>` | `GOOSE_IDLE_TTL_SECS` | `120` | Seconds before idle warm workers are marked for scale-down |
| `--scale-out-threshold <SIZE>` | `GOOSE_SCALE_OUT_THRESHOLD` | `64MiB` | Minimum scan size routed to warm workers |
| `--drain-timeout-secs <N>` | `GOOSE_DRAIN_TIMEOUT_SECS` | `25` | Graceful drain window on `SIGTERM` / `SIGINT` |
| `--idle-exit-secs <N>` | `GOOSE_IDLE_EXIT_SECS` | none | Optional self-exit timeout when a coordinator or worker is completely idle |

## Server TOML & `SIGHUP` Reload

Pass `--config /etc/goose/server.toml` (`GOOSE_SERVER_CONFIG`) for reproducible deployments (unknown keys fail startup):

```toml
[server]
http = "0.0.0.0:8080"
workspace = "/etc/goose/Goosefile"
scratch_dir = "/scratch"
shuffle_mode = "auto"
drain_timeout_secs = 25

[auth]
cluster_token_file = "/etc/goose-auth/cluster-token"
token_file = "/etc/goose-auth/client-token"

[execution]
threads = 4

[cache]
cache_disk = "4GiB"

[pool]
provisioner = "manual"
min_workers = 0
max_workers = 16
idle_ttl_secs = 120
```

- **Atomic `Goosefile` reload**: Sending `SIGHUP` to `goose serve` on Unix re-validates `-w` / `workspace` and swaps mounts and secrets atomically for new jobs while in-flight queries finish undisturbed.
- **Multi-coordinator sticky routing**: Because coordinators keep job state in memory without peer gossip, configure your load balancer for session affinity or route `/api/v1/jobs/{id}*` using the `X-Goose-Coordinator-Id` response header (handled automatically by `pygoose`, TypeScript, and Go SDKs).

Continue to [Security & Deployment](/guide/cluster/security-and-deployment) and [Operations Runbook](/guide/cluster/operations-runbook) for authentication, Kubernetes manifests, and production monitoring.
