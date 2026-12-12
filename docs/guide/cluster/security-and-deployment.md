---
title: Security & Deployment
description: Fail-closed authentication, RBAC scopes, local path confinement, outbound SSRF guards, and hardened Kubernetes deployment for GooseDB clusters.
---

# Security & Deployment

GooseDB enforces fail-closed authentication, tenant isolation, path confinement, and outbound SSRF protections across multi-tenant clusters.

## Isolation & Confinement

- **Two-scope runtime**: Coordinator startup builds a host baseline from `<WAREHOUSE>` and `-w` / `--workspace <Goosefile>` (hot-reloaded atomically on Unix `SIGHUP`). Each `POST /api/v1/jobs` request clones that baseline into an ephemeral per-job session dropped on completion. No job or secret files persist on disk, secrets never appear in SQL or logs, and `TEMP` tables cannot leak across jobs.
- **Local path confinement**: Local `.goose` and `directory` mounts in the startup baseline define the allowed local roots. Out-of-root paths, dangling symlinks, write symlinks, and `..` globs fail with HTTP `403` unless `--allow-local-paths` is passed (which never relaxes SSRF or credential checks).
- **Ambient isolation**: Object stores disable host environment and cloud IMDS lookups by default. AWS metadata access requires an explicit trusted `Goosefile` source using IMDSv2 with redirects and proxies disabled. Remote job `workspace` JSON rejects `env(...)`, `file(...)`, `aws_chain(...)`, `token_file`, `credential_path`, local mounts, and operator secret names, allowing only literal secrets, `auth.passthrough`, and `auth.oidc_sts`.
- **Outbound HTTP / SSRF checks**: OIDC JWKS fetches require `https://` or loopback `http://` with no userinfo and zero redirects. They block link-local (`169.254.0.0/16`, `fe80::/10`), AWS IPv6 IMDS (`fd00:ec2::254`), Alibaba metadata (`100.100.100.200`), and `metadata.google.internal`. Remote job workspaces additionally block loopback (`localhost`, `*.localhost`, `127.0.0.0/8`, `::1`, `0.0.0.0`, `::`), RFC 1918 private ranges, CGNAT (`100.64.0.0/10`), benchmark (`198.18.0.0/15`), IPv6 ULA (`fc00::/7`), documentation/multicast/broadcast ranges, and IPv4-mapped IPv6 across URL parsing, DNS resolution, disabled proxies, and up to 10 redirects.

## Stateless Authentication (AuthN)

GooseDB stores no user database; every Bearer token resolves to `(subject, tenant, roles, scopes, quota)`.

### Internal Cluster Token (`--cluster-token-file`)

- `/api/v1/internal/worker/*` HTTP routes, direct worker TCP RPCs, and distributed `OPTIMIZE` accept only `--cluster-token-file <PATH>` (`GOOSE_CLUSTER_TOKEN_FILE` or `[auth].cluster_token_file`).
- Client credentials are rejected on worker endpoints, and cluster credentials return `401` on `/api/v1/*` and `/metrics`. When client authentication is enabled without a cluster credential, the coordinator generates an unprinted internal secret.
- Token files (`<= 32 KiB`, trailing `\r`/`\n` trimmed, printable ASCII `0x21..=0x7E`) compare with constant-time SHA-256 without echoing secrets.

### Bind Policy & Client AuthN Modes

Loopback `--http` (`127.0.0.1`, `::1`, `localhost`) runs unauthenticated with `Host`, `Origin`, and `415` defenses. Non-loopback `--http` fails startup unless configured with one exclusive mode:

1. **Client AuthN mode** via CLI/env or `--config` TOML (`[auth]`):
   - **Single static token**: `--token` or `--token-file` (`GOOSE_TOKEN`, `GOOSE_TOKEN_FILE`, `[auth].token*`) granting `query:read`, `query:write`, and `cluster:admin`.
   - **Scoped tokens (`[[auth.tokens]]`)**: `subject`, `tenant`, `token` or 64-hex `sha256` (no empty or duplicate digests), optional `roles`, `scopes`, and optional `quota`. `scopes` accepts a subset of `query:read`, `query:write`, and `cluster:admin`; `scopes = []` grants zero permissions, while omitting `scopes` intersects `roles` or grants full scopes when `roles` is empty.
   - **HMAC (`HS256`) / OIDC + JWKS (`RS256`, `ES256`)**: Configure `[auth].hmac_secret*` (`>= 32` B) with `hmac_issuer`/`hmac_audience` (`GOOSE_HMAC_*`), or `oidc_jwks_uri`, `oidc_issuer`, and `oidc_audience` (`GOOSE_OIDC_*`). Rejects `alg: none`, `crit`, and `b64`, and caches JWKS keys (`300 s` TTL, `5 s` refresh cooldown, `256 KiB` / `128`-key cap). Validates `iss`, `aud`, `exp`/`nbf` (`60 s` skew), `sub`, `tenant_claim` (`GOOSE_TENANT_CLAIM`, default `"tenant"`, failing closed if missing), `roles`/`scope`/`scp`, and optional quota claims.
2. **`--dev-token`**: Prints one ephemeral 256-bit Bearer token to `stderr` only.
3. **`--insecure-no-auth`** (`GOOSE_INSECURE_NO_AUTH=true`): Allows unauthenticated non-loopback traffic with a `WARN` banner.

```toml
[auth]
cluster_token_file = "/etc/goose-auth/cluster-token"
[[auth.tokens]] # Option A: Scoped static tokens (exclusive with hmac_* and oidc_*)
sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
subject = "svc:analytics-reader"
tenant = "acme"
scopes = ["query:read"]
quota = { max_memory_bytes = 1073741824, max_timeout_ms = 30000, max_scan_bytes = 5368709120, max_concurrency = 4 }
# Option B: oidc_jwks_uri = "https://idp.example.com/.well-known/jwks.json"
#           oidc_issuer = "https://idp.example.com/", oidc_audience = "goose-prod", tenant_claim = "org_id"
```

## Outbound Catalog & S3 Delegation

JWT-authenticated jobs can delegate verified identity to mounts (static, dev, cluster, and anonymous callers cannot). Configure `auth.passthrough` on Iceberg REST mounts (direct JWT forward or RFC 8693 `token_exchange_uri`, delivering table-scoped vended credentials to workers) or `auth.oidc_sts` on S3 mounts. Exchanged credentials cache in memory bounded by caller token, mount config, and earliest expiration while enforcing SSRF checks ([Workspace DSL](/reference/workspace-dsl)).

## Authorization, Quotas & Transport Guards

| Scope | Permitted Operations |
| --- | --- |
| `query:read` | Read SQL (`SELECT`, `WITH`, `VALUES`, `SHOW`, `DESCRIBE`, `EXPLAIN`, `CALL tpch` / `sample_query`), `GET /api/v1/tables`, and the caller's own jobs |
| `query:write` | Supported write SQL (`CREATE`, `DROP`, `INSERT`, `COPY`, `REGISTER`, `OPTIMIZE`, `CALL` sample loaders), notebook writes, and per-job `workspace` overrides |
| `cluster:admin` | `/metrics`, `/api/v1/cluster`, `/api/v1/cluster/worker-slots`, `/api/v1/tables/{name}/maintenance`, `/api/v1/queries*`, `/api/v1/cache`, `/api/v1/cache/stats`, `/api/v1/autoscaler/metrics`, worker drain, cross-caller jobs, and `X-Goose-Tenant*` headers |

Scopes are independent (`cluster:admin` does not grant `query:read` or `query:write`; missing scopes return `403`). Unsupported DML or DDL verbs (such as `ALTER`, `DELETE`, `UPDATE`, or `MERGE`) are also classified under `query:write` during pre-execution authorization before the SQL binder rejects them.

- **Job isolation & quotas**: Non-admin callers see only their own jobs (`404` on others), `idempotency_key` is isolated per caller and workspace, and `X-Goose-Tenant*` requires `cluster:admin` when AuthN is active (`403`). Per-job `memory_limit`, `timeout_ms`, and `max_scan_bytes` clamp to `min(server, caller, request)`, while `max_concurrency` violations return `429` (`Retry-After: 1`).
- **HTTP, worker TCP & TLS**: Missing or duplicate security headers return `400`, untrusted `Origin` or loopback `Host` mismatches return `403`, and non-JSON `POST` bodies return `415`. Pre-auth worker TCP handshakes cap frames at `64 KiB` (`256` max concurrent connections). `--cors-allow-origin` requires exact origins (rejecting `*`), permits `Authorization`, `Content-Type`, `X-Goose-Tenant*`, and `X-Goose-Timeout-Ms`, and exposes `X-Goose-Coordinator-Id`. Terminate HTTPS at a reverse proxy or Ingress.

## Container Image & Kubernetes (`deploy/k8s/`)

```sh
docker build -t goose:local .
docker run --rm -p 8080:8080 goose:local serve --http 0.0.0.0:8080 --dev-token
docker build --target cabi --output dist .   # export Linux libgoose_dataframe.{so,a} and goose.h
```

The `debian:bookworm-slim` image runs as UID `10001` exposing `8080` (coordinator HTTP) and `9001` (worker RPC). Shipped Kubernetes manifests run `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `/healthz` and `/readyz` probes, `ConfigMap/goose-workspace` (`/etc/goose/Goosefile`), and separated secrets:

```sh
kubectl create secret generic goose-auth \
  --from-file=token=/secure/path/to/client-token \
  --from-file=cluster-token=/secure/path/to/cluster-token
kubectl apply -f deploy/k8s/coordinator.yaml
kubectl apply -f deploy/k8s/worker.yaml
```

`coordinator.yaml` mounts both `token` and `cluster-token`; `worker.yaml` mounts only `cluster-token`. Default `--provisioner manual` pairs with KEDA (`GET /api/v1/autoscaler/metrics` + `deploy/k8s/keda-scaledobject.yaml`) or `--provisioner webhook`.

On `4Gi` pods, omitting `--memory-limit` budgets `512MiB` per slot across `4` slots inside the `2048MiB` (50%) container envelope (or set `--memory-limit` explicitly up to `2048MiB`). Mount a disk-backed `emptyDir` (`8Gi`) on `--scratch-dir /scratch` rather than `Memory`-medium `tmpfs` so external spills stay outside the RAM envelope.
