# Security & Deployment

goose enforces fail-closed authentication, tenant isolation, path confinement, and outbound SSRF protections across multi-tenant clusters.

## Isolation & Confinement

- **Two-scope runtime**: Coordinator startup builds a host baseline from `<WAREHOUSE>` and `-w` / `--workspace <Goosefile>` (hot-reloaded atomically on Unix `SIGHUP`). Each `POST /api/v1/jobs` request clones that baseline into an ephemeral per-job session dropped on completion — no persistent job/secret files on disk, no secrets in SQL or logs, and no cross-job `TEMP TABLE`.
- **Local path confinement**: Local `.goose` and `directory` mounts in the startup baseline define allowed local roots. Out-of-root paths, dangling symlinks, write symlinks, and `..` globs fail with HTTP `403` unless `--allow-local-paths` is passed (which never relaxes SSRF or credential checks).
- **Ambient isolation**: AWS metadata access requires an explicit trusted Goosefile source. Its private transport uses the AWS metadata addresses, disables redirects and proxies, and requires an IMDSv2 token for metadata reads. General object-store URLs retain their metadata restrictions. By default object stores disable host env and cloud IMDS lookups; remote job `workspace` JSON rejects `env(...)`, `file(...)`, `aws_chain(...)`, `token_file`, `credential_path`, local mounts, and operator secret names, allowing only literal secrets, `auth.passthrough`, and `auth.oidc_sts`.
- **Outbound HTTP / SSRF checks**: OIDC JWKS fetches (`https://` or loopback `http://`, no userinfo, 0 redirects) block link-local (`169.254.0.0/16`, `fe80::/10`), AWS IPv6 IMDS (`fd00:ec2::254`), Alibaba metadata (`100.100.100.200`), and `metadata.google.internal`. Remote job workspaces additionally block loopback (`localhost`, `*.localhost`, `127.0.0.0/8`, `::1`, `0.0.0.0`, `::`), RFC 1918 (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), CGNAT (`100.64.0.0/10`), benchmark (`198.18.0.0/15`), IPv6 ULA (`fc00::/7`), doc/multicast/broadcast ranges, and IPv4-mapped IPv6 across URL parsing, custom DNS resolution, disabled proxies, and up to 10 redirects.

## Stateless Authentication (AuthN)

GooseDB stores no user database; every Bearer token resolves to `(subject, tenant, roles, scopes, quota)`.

### Internal Cluster Token (`--cluster-token-file`)

- `/api/v1/internal/worker/*` HTTP routes, direct worker TCP RPCs, and distributed `OPTIMIZE` accept only `--cluster-token-file <PATH>` (`GOOSE_CLUSTER_TOKEN_FILE` or `[auth].cluster_token_file`).
- Client credentials are rejected on worker endpoints, and cluster credentials return `401` on `/api/v1/*` and `/metrics`. When client authentication is enabled without a cluster credential, the coordinator generates an unprinted internal secret.
- Token files (`<= 32 KiB`, trims trailing `\r`/`\n`, printable ASCII `0x21..=0x7E`) compare with constant-time SHA-256 without echoing secrets.

### Bind Policy & Client AuthN Modes

Loopback `--http` (`127.0.0.1`, `::1`, `localhost`) runs unauthenticated with `Host`/`Origin`/`415` defenses; non-loopback `--http` fails startup unless configured with one exclusive mode:

1. **Client AuthN mode** via CLI/env or `--config` TOML (`[auth]`):
   - **Single static token**: `--token` / `--token-file` (`GOOSE_TOKEN`, `GOOSE_TOKEN_FILE`, `[auth].token*`) granting `query:read`, `query:write`, `cluster:admin`.
   - **Scoped tokens (`[[auth.tokens]]`)**: `subject`, `tenant`, `token` or 64-hex `sha256` (no empty/duplicate digests), optional `roles`, `scopes` (subset of `query:read`, `query:write`, `cluster:admin`; empty `scopes = []` grants zero; omitting `scopes` intersects `roles` or defaults to full scopes when `roles` is empty), and optional `quota`.
   - **HMAC (`HS256`) / OIDC + JWKS (`RS256`, `ES256`)**: `[auth].hmac_secret*` (`>= 32` B) + `hmac_issuer`/`hmac_audience` (`GOOSE_HMAC_*`); or `oidc_jwks_uri`, `oidc_issuer`, `oidc_audience` (`GOOSE_OIDC_*`, rejects `alg: none`/`crit`/`b64`, caches keys `300 s` TTL, `5 s` cooldown, `256 KiB`/`128`-key cap). Validates `iss`, `aud`, `exp`/`nbf` (`60 s` skew), `sub`, `tenant_claim` (`GOOSE_TENANT_CLAIM`, default `"tenant"`, fails closed when custom claim is missing), `roles`/`scope`/`scp`, and optional quota claims.
2. **`--dev-token`**: Prints one ephemeral 256-bit Bearer token to `stderr` only.
3. **`--insecure-no-auth`** (`GOOSE_INSECURE_NO_AUTH=true`): Allows unauthenticated non-loopback with a `WARN` banner.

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

JWT-authenticated jobs can delegate verified identity to mounts (static/dev/cluster/anonymous callers cannot). Configure `auth.passthrough` on Iceberg REST (direct JWT forward or RFC 8693 `token_exchange_uri`, delivering table-scoped vended credentials to workers) or `auth.oidc_sts` on S3 mounts. Exchanged credentials cache in memory bounded by caller token, config, and earlier expiration, and apply network SSRF checks ([Workspace DSL](/reference/workspace-dsl)).

## Authorization, Quotas & Transport Guards

| Scope | Permitted Operations |
| --- | --- |
| `query:read` | Read SQL (`SELECT`, `WITH`, `VALUES`, `SHOW`, `DESCRIBE`, `EXPLAIN`, `CALL tpch`/`sample_query`), `GET /api/v1/tables`, caller's own jobs |
| `query:write` | Write SQL (`CREATE`, `DROP`, `ALTER`, `INSERT`, `COPY`, `DELETE`, `UPDATE`, `MERGE`, `OPTIMIZE`, `CALL dbgen`/`load_sample`) and per-job `workspace` overrides |
| `cluster:admin` | `/metrics`, `/api/v1/cluster`, `/api/v1/cluster/worker-slots`, `/api/v1/tables/{name}/maintenance`, `/api/v1/queries*`, `/api/v1/cache`, `/api/v1/cache/stats`, `/api/v1/autoscaler/metrics`, worker drain, cross-caller jobs, `X-Goose-Tenant*` headers |

Scopes are independent (`cluster:admin` does not grant `query:read`/`query:write`; missing scopes return `403`).

- **Isolation & quotas**: Non-admin callers see only their own jobs (`404` on others), `idempotency_key` isolates per caller/workspace, `X-Goose-Tenant*` requires `cluster:admin` when AuthN is active (`403`), per-job `memory_limit`/`timeout_ms`/`max_scan_bytes` clamp to `min(server, caller, request)`, and `max_concurrency` returns `429` (`Retry-After: 1`).
- **HTTP, worker TCP & TLS**: Enforces missing/duplicate `Host`/`Origin`/`Authorization`/`Content-Type`/`Content-Length`/`X-Goose-Tenant*` (`400`), `Origin`/`Origin: null`/loopback `Host` checks (`403`), `Content-Type: application/json` (`415`), `64 KiB` pre-auth worker handshakes (`256` max connections), exact `--cors-allow-origin` origins (rejects `*`; allows `Authorization`, `Content-Type`, `X-Goose-Tenant*`, `X-Goose-Timeout-Ms`; exposes `X-Goose-Coordinator-Id`), and HTTPS termination at a reverse proxy/Ingress.

## Container Image & Kubernetes (`deploy/k8s/`)

```sh
docker build -t goose:local .
docker run --rm -p 8080:8080 goose:local serve --http 0.0.0.0:8080 --dev-token
docker build --target cabi --output dist .   # export Linux libgoose_dataframe.{so,a} and goose.h
```

The `debian:bookworm-slim` image runs as UID `10001` exposing `8080` (coordinator HTTP) and `9001` (worker RPC). Shipped Kubernetes manifests run `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, `/healthz`/`/readyz` probes, `ConfigMap/goose-workspace` (`/etc/goose/Goosefile`), and separated secrets:

```sh
kubectl create secret generic goose-auth \
  --from-file=token=/secure/path/to/client-token \
  --from-file=cluster-token=/secure/path/to/cluster-token
kubectl apply -f deploy/k8s/coordinator.yaml
kubectl apply -f deploy/k8s/worker.yaml
```

`coordinator.yaml` mounts both `token` and `cluster-token`; `worker.yaml` mounts only `cluster-token`. Default `--provisioner manual` works with KEDA (`GET /api/v1/autoscaler/metrics` + `deploy/k8s/keda-scaledobject.yaml`, or `--provisioner webhook`). On `4Gi` pods, omitting `--memory-limit` budgets `512MiB` per slot across `4` slots inside the `2048MiB` (50%) container envelope (or set `--memory-limit` explicitly up to `2048MiB`); mount disk-backed `emptyDir` (`8Gi`) on `--scratch-dir /scratch` rather than `Memory`-medium `tmpfs` so spills stay off the RAM envelope.
