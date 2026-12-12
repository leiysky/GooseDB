---
title: Coordinator & Workers
description: Start a coordinator, keep a fixed worker pool or verify a cold start, and inspect how each job used workers.
---

# Coordinator & Workers

The client chooses a coordinator. That coordinator plans the query and decides whether to run it itself or lease workers. Try [the same SQL locally and remotely](/guide/local-to-cluster) to check the first decision, then use this page to inspect the second.

Coordinators plan against mounted catalogs and dispatch stage fragments with scoped storage grants over TCP. Workers keep no persistent catalog. The coordinator tracks jobs in memory, so follow-up requests must return to the original instance.

## Starting a Coordinator & Workers

Use two terminals for a fixed local pool. Run one command in each, then press Ctrl+C in the worker terminal first when finished.

```sh
goose serve --http 127.0.0.1:8080 --min-workers 1
```

```sh
goose worker --join http://127.0.0.1:8080
```

`--min-workers` sets the warm capacity to keep. With the default `manual` provisioner, you or an external controller manage processes. For a fixed pool, start that many workers and leave worker idle exit disabled.

For two warm workers, use [Docker Compose](/guide/cluster/operations-runbook) from the repository root. For a shared deployment, configure [authentication and shared storage](/guide/cluster/security-and-deployment). The next example assumes the workspace and token files already exist. Run the commands in separate terminals with a controller that can replace idle workers.

```sh
goose serve -w /etc/goose/Goosefile --http 127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --token-file /etc/goose-auth/client-token

goose worker --join http://127.0.0.1:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --threads 4 --scratch-dir /var/tmp/goose-worker --idle-exit-secs 120
```

- **Shared write targets**: `goose serve` rejects relative local sink paths (`COPY ... TO './out.parquet'`). Write distributed outputs to object-store URIs, mounted catalogs, or absolute shared paths.
- **Stage memory ceilings**: Workers execute stages under their own memory budget (`L / 8` per slot across `4` slots in a Linux cgroup, or `--memory-limit`). A job's `limits.memory_limit` caps each participating worker stage (clamped to caller quota and worker capacity), and completed job profiles report effective limits under `stage_memory`.

## Worker Registration & Network Topology

Workers receive scoped storage grants for their work. Each worker connects outbound to the coordinator, binds a direct-TCP peer listener for stage RPCs and shuffles, and drains cleanly on shutdown:

- **Internal cluster auth**: `--cluster-token-file <PATH>` (`GOOSE_CLUSTER_TOKEN_FILE`, `[auth].cluster_token_file`) authenticates worker registration, heartbeats (`3 s` interval, `30 s` eviction), and peer TCP streams separately from client Bearer tokens.
- **Bind & advertise addresses**: `--direct-bind <HOST:PORT>` defaults to `0.0.0.0:0` when cluster auth is configured (or `127.0.0.1:0` on unauthenticated loopback). On Kubernetes or firewalled networks, bind a fixed port (`--direct-bind 0.0.0.0:9001`) and set `POD_IP` or `--advertise <HOST:PORT>` if outbound route auto-detection does not match the routable address.

## Adaptive Routing & Shuffle Modes

The default `--scale-out-threshold` determines when to consider distributed execution. Even with warm workers, the coordinator can choose to run a plan itself based on CPU capacity, exchange cost and plan shape. Setting `--max-local-scan` requires workers above that estimate.

| Job field `progress.routing_reason` | What happened |
| --- | --- |
| `below_threshold` | The scan estimate fell below the normal scale-out threshold, 64 MiB by default. |
| `cold_prewarm` | The pool was cold and the scan was below the cold threshold. The coordinator ran the query and requested capacity for later work. |
| `local_cost` | Workers were available but the cost model favored execution on the coordinator. |
| `warm_lease` / `pool_lease` | The job obtained workers directly from warm capacity or through pool admission. |

The default cold threshold is the larger of 1 GiB and the scale-out threshold. Initial demand targets 256 MiB per worker, capped by pool size. A distributed read that runs out of memory can retry once with twice the workers up to that cap.

| `--shuffle-mode` | Behavior |
| --- | --- |
| `auto` (default) | Streams compressed partitions worker-to-worker over direct TCP. |
| `direct-tcp` | Requires direct worker-to-worker TCP connectivity on the worker RPC port. |
| `object-store` | Exchanges shuffle partitions through `<shuffle_uri>/job_<id>/...` with automatic cleanup. |

Multi-tenant workloads share CPU, remote object-store range permits, and worker slots proportionally by `tenant_id` and `weight` (`1..=10,000`, default `100`). See [Distributed Execution](/architecture/distributed) for adaptive query execution (broadcast switching, partition coalescing, skew splitting) and three-layer fair-scheduling internals.

## Protect a small coordinator

Set `--max-local-scan 32MiB` on the coordinator to require a worker lease when a plan's estimated scan exceeds 32 MiB. This takes precedence over warm and cold thresholds. A plan with local-only inputs fails with `quota_exceeded` above the limit. A provisioning timeout returns a transport error. The default leaves local execution unrestricted by this estimate.

Use the job's `max_scan_bytes` for scan accounting and `--memory-limit` for memory. The placement check uses estimates and cannot bound actual reads or memory usage.

A retained inline result can join another table on workers. All aliases share a transfer budget based on the configured pool width, broadcast threshold and memory limits. Results spilled to Parquet and inline inputs that exceed this budget require coordinator execution.

### Try a cold pool on one machine

From the repository root, run the following commands with Python 3.10 or newer. The script uses a temporary authenticated loopback webhook to start two worker processes on demand.

```sh
cargo build --bin goose
python3 scripts/verify-provisioning.py
```

The test sets `--max-local-scan 4MiB` so the first aggregate must wait for workers. The script starts two processes in response to the webhook. Expect `pool_lease` on the first query and `warm_lease` on the second. The script stops workers after idle drain and checks that the coordinator can still answer a small query.

### Compare a job with its worker pool

With the unauthenticated loopback server above running, inspect a small job and the entire pool from a third terminal. On an authenticated deployment, the pool endpoint requires `cluster:admin`.

```sh
export GOOSE_ENDPOINT=http://127.0.0.1:8080
job_id=$(goose sql --detach "SELECT 42")
goose job wait "$job_id"
curl -fsS "$GOOSE_ENDPOINT/api/v1/autoscaler/metrics"
```

The job's `needed_workers` describes that query. The pool's `desired_workers` gives the target total. During prewarming, the first can be zero while the second is positive. The [job timings](/reference/api/protocols-and-console) include `provisioning_ms` within `pool_wait_ms`.

The `manual` provisioner exposes demand and `webhook` sends it to an external service. The controller should reconcile existing instances against the target total and tolerate repeated `drain_worker_ids`. Idle expiry marks excess workers for drain. Check the process manager or container runtime to confirm they exited.

To run a local controller or write an adapter, see [Connect a compute provider](/guide/cluster/provisioning).

## Autoscaling & Pool Flags

Configure elastic worker scaling via CLI flags, environment variables, or `[pool]` in `server.toml`:

| Flag | Env Var | Default | Purpose |
| --- | --- | --- | --- |
| `--provisioner <KIND>` | `GOOSE_PROVISIONER` | `manual` | `manual` exposes `desired_workers` at `GET /api/v1/autoscaler/metrics` (for KEDA); `webhook` posts pool state changes to `--provisioner-webhook <URL>` |
| `--min-workers` / `--max-workers` | `GOOSE_MIN_WORKERS` / `GOOSE_MAX_WORKERS` | `0` / `16` | Minimum warm workers (`0` enables scale-to-zero) and upper pool bound |
| `--idle-ttl-secs <N>` | `GOOSE_IDLE_TTL_SECS` | `120` | Seconds before idle warm workers are marked for scale-down |
| `--max-local-scan <SIZE>` | `GOOSE_MAX_LOCAL_SCAN` | unset | Require workers above this estimated scan size |
| `--scale-out-threshold <SIZE>` | `GOOSE_SCALE_OUT_THRESHOLD` | `64MiB` | Scan estimate at which to consider warm workers |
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
