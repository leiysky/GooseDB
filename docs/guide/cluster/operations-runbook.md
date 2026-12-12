---
title: Operations Runbook
description: Day-2 operations for GooseDB clusters — Docker Compose, Kubernetes rollouts, zero-downtime upgrades, SIGHUP reloads, Prometheus/Grafana monitoring, JSON execution logs, and failure triage.
---

# Operations Runbook

GooseDB is engineered for minimal operational overhead: one stateless binary (`goose`), zero external coordinator metadata store, automatic cgroup CPU/memory sizing, `readOnlyRootFilesystem: true`, and an embedded air-gapped Web Console.

## 1. 60-Second Local Cluster (Docker Compose)

Spin up a 1-coordinator + 2-worker elastic cluster with the embedded Web Console:

```sh
docker compose -f deploy/compose.yaml up --build
```

Open `http://127.0.0.1:8080` and unlock the Web Console with the default local dev token (`goose-dev-token`), or override credentials via `GOOSE_CLIENT_TOKEN` and `GOOSE_CLUSTER_TOKEN`. Scale workers live:

```sh
docker compose -f deploy/compose.yaml up -d --scale worker=4
```

## 2. Production Kubernetes Rollout

```sh
kubectl create secret generic goose-auth \
  --from-file=token=/secure/path/to/client-token \
  --from-file=cluster-token=/secure/path/to/cluster-token

kubectl apply -f deploy/k8s/coordinator.yaml \
              -f deploy/k8s/worker.yaml \
              -f deploy/k8s/networkpolicy.yaml

# Optional: KEDA scale-to-zero (0..16 workers)
kubectl apply -f deploy/k8s/keda-scaledobject.yaml
```

The included manifests enforce:
- **Pod Security Standards (`restricted`)**: `runAsNonRoot: true`, UID/GID `10001`, `seccompProfile: RuntimeDefault`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `defaultMode: 0400` on auth secrets.
- **Zero-downtime drains**: `RollingUpdate` (`maxUnavailable: 0`, `maxSurge: 1`), `preStop: sleep 5` before `SIGTERM`, and `terminationGracePeriodSeconds: 40` (matching GooseDB's default `--drain-timeout-secs 25`).
- **Automatic cgroup sizing**. Omit `--threads` and `--memory-limit` on workers to size the CPU pool and shared memory pool automatically. The worker pool normally gets 50% of the container memory limit. The shuffle inbox is capped at 15% of that limit when a cgroup limit is detected.
- **Network isolation (`networkpolicy.yaml`)**: Worker RPC port `9001` accepts traffic exclusively from `app: goose-coordinator` and peer `app: goose-worker` pods, while coordinator port `8080` serves client API, Console, probes, and worker registration/heartbeats.

## 3. Zero-Downtime Upgrades & Worker Protocol Compatibility

The worker protocol is **v1**. Handshake and job admission check the layout marker for exchange hashes and CTE profile identifiers.

- **Within the same protocol version and layout**: Roll `goose-coordinator` (`RollingUpdate`), then roll `goose-worker`.
- **Across a protocol version or layout change**:
  1. Ensure client traffic uses sticky routing on `X-Goose-Coordinator-Id` (or run a brief blue/green coordinator+worker pair).
  2. Roll workers and coordinator together to the matching image tag; verify all workers report `HEALTHY` in Console **Cluster** or via `goose_healthy_workers == goose_desired_workers`.

## 4. Hot-Reloading `Goosefile` Without Restart

Update `ConfigMap/goose-workspace` (or `/etc/goose/Goosefile` on bare metal) and send `SIGHUP` to `goose serve`:

```sh
kill -HUP "$(pidof goose)"
```

GooseDB re-parses and validates the `Goosefile` atomically before swapping it into active sessions. In-flight queries finish against their original snapshot; invalid syntax or unreachable mounts leave the previous configuration intact and log an error.

## 5. Graceful Worker Drain & Maintenance

Drain a specific worker before node maintenance via the Web Console (**Cluster → Drain**) or HTTP API (`cluster:admin` scope required):

```sh
curl -X POST http://goose-coordinator:8080/api/v1/admin/workers/goose-worker-abcde/drain \
  -H "Authorization: Bearer $GOOSE_ADMIN_TOKEN"
```

Draining stops new split/stage assignments immediately, waits for active fragments to finish, and lets the worker exit cleanly. For scheduled worker scale-down, KEDA or `--idle-exit-secs` drains idle pods automatically.

## 6. Credential Rotation Without Downtime

- **Client JWT / OIDC (`GOOSE_OIDC_*` / `GOOSE_HMAC_*`)**: Rotate keys at your IdP (JWKS refreshes automatically) or add the next scoped `[[auth.tokens]]` entry in `server.toml`, roll coordinators, then retire the old token.
- **Internal `--cluster-token-file`**: Update `Secret/goose-auth`, roll workers and coordinators in lockstep (or use a blue/green cluster pair for zero interruption on long-running distributed queries).

## 7. Observability (Prometheus & Grafana)

`goose serve` exposes Prometheus text metrics on `GET /metrics` (pre-annotated on `deploy/k8s/coordinator.yaml`).

- **Alerting rules**: Apply [`deploy/observability/prometheus-alerts.yaml`](https://github.com/GeeseLabs/GooseDB/blob/main/deploy/observability/prometheus-alerts.yaml) for coordinator liveness, stuck drains, provisioning stalls, queue backlogs, I/O contention, and L2 disk cache overloads.
- **Grafana dashboard**: Import [`deploy/observability/grafana-dashboard.json`](https://github.com/GeeseLabs/GooseDB/blob/main/deploy/observability/grafana-dashboard.json) to monitor worker elasticity, active/queued concurrency, L1/L2 object cache hit rates, query & disk spill rates, I/O queue pressure, and per-tenant WFQ utilization.

## 8. Following a Distributed Job in JSON Execution Logs

`goose serve` and `goose worker` write one JSON object per execution event to `stderr` through `logforth`. The startup banner also appears on `stderr`. To save only execution events from a captured log, run:

```sh
jq -Rc 'fromjson? | select(.event != null)' coordinator.stderr > coordinator.jsonl
```

Use `0` or `1` for the coordinator switches `GOOSE_AQE_DISABLE`, `GOOSE_AQE_SWAP_BUILD`, `GOOSE_SHUFFLE_PROFILE` and `GOOSE_PROFILE_TASK_DETAILS`. Task details require shuffle profiling. For object-store shuffle, supply a nonempty `--shuffle-uri` or a remote warehouse. Remove `GOOSE_SHUFFLE_INBOX_LIMIT` from worker environments. The worker sizes this pool automatically.

At startup, check `slot_capacity`, the worker and shuffle pools, the per-stage budget, the descriptor limits and the free space on the scratch filesystem. The startup event reports `scratch_configured` without disclosing the path. A `null` budget indicates an unbounded or inapplicable limit.

Compare the request, quota and job ceiling in `job_limits.context` with the coordinator's `execution_started.context`, which includes the execution mode, shuffle policy, broadcast and adaptive query execution (AQE) settings. The worker's `fragment_finished.context` reports the dispatched and effective bytes and the limiting budget. Equal limits are attributed to the dispatch first, then the explicit worker limit. These objects contain only selected resource values and modes. They omit SQL, credentials, paths and environment variables.

1. Find its `scheduling_decision` by `job_id`. The candidates list identifies the selected workers. Pool admission also records requested and granted widths, leased slots, and workers excluded from consideration.
2. If a worker is missing, match its registration generation to `worker_offline` or `worker_probe_failed`. A missed heartbeat and a failed transport probe have distinct reasons. A worker reports unsuccessful heartbeats and whether it will re-register. Match a worker's `registration_failed` to the coordinator warning using the worker ID and HTTP status to find the probe error code and `errno`. Healthy heartbeats do not produce a record per interval.
3. Match `fragment_dispatch`, `fragment_started` and `fragment_finished` on `execution_id`, `stage`, `fragment` and `attempt`. Replayable fragments carry an attempt ID even when returning final results. A non-replayable dispatch can have a null attempt on both sides. Use `execution_started` to map the execution ID back to the public job ID. Result attempt IDs require a matching coordinator and worker layout. Follow the layout-change upgrade procedure above.
4. On success, inspect rows out, operator output bytes, scanned bytes, elapsed microseconds, spilled bytes, and peak memory. On Linux the FD peak is a process-wide sample taken at fragment boundaries and approximately every `100 ms` during execution. Concurrent fragments share the process count and a shorter spike can fall between samples. When the Linux `procfs` directory size is zero, the sampler counts entries in `/proc/self/fd` and excludes the descriptor it opened for the count. Unsupported measurements are `null`.
5. On failure, match the error code and available OS `errno` to a resource event. File categories distinguish retained exchange frames, receiver batches, operator spill, and data files. Transport probe errors identify sockets. Recovery records identify a fragment replay or a job retry.

The default filter is `warn,goose_execution=info`. Set `RUST_LOG=warn,goose_execution=off` on the coordinator and every worker for a logging-disabled comparison. Execution events omit SQL, credentials, request bodies, and row data.

## 9. Common Failure Modes & Quick Triage

| Symptom | Likely Cause | Action |
| --- | --- | --- |
| Startup fails: `non-loopback bind requires auth` | Bound `0.0.0.0` without client or cluster credentials | Mount `--token-file` + `--cluster-token-file` (or `--dev-token` for local trials). |
| Jobs stuck in `PROVISIONING` | Scaler not launching workers, bad `cluster-token`, wrong worker `POD_IP` advertise address, or worker port `9001` blocked | Check `goose_desired_workers` vs `goose_healthy_workers`, worker logs, `POD_IP`, and `networkpolicy.yaml`. |
| `401 Unauthorized` / `403 AccessDenied` | Missing/expired Bearer token, insufficient scope (`cluster:admin` required for `/api/v1/cluster`, `/api/v1/cache*`, `/api/v1/admin/*`), or untrusted per-job local/private URL | Verify token scopes; declare shared mounts in the server `Goosefile` instead of per-request local paths. |
| `409 Conflict` on `POST /api/v1/jobs` | Reused `idempotency_key` with different SQL, params, workspace, or `stage_execution_mode` | Generate a fresh `idempotency_key` whenever request parameters change. |
| `429 Too Many Requests` | Tenant or principal concurrency quota reached | Inspect `goose_tenant_active_queries`, `goose_queued_jobs`, or raise `PrincipalQuota.max_concurrency`. |
| OOM or heavy disk spill | Memory limit exceeded on wide joins/aggregations | Verify disk-backed `/scratch` (`emptyDir`, not `Memory` tmpfs), check Console **Profile DAG** spill metrics, switch large multi-stage ETL to `stage_execution_mode = "batch"`, or raise worker memory limits. |
| `404` polling `/api/v1/jobs/{id}` behind multi-coordinator LB | Follow-up request landed on a different coordinator | Enable sticky routing on `X-Goose-Coordinator-Id` (or load-balancer session affinity). |
