# Coordinator service and CLI

The coordinator is the HTTP service that accepts SQL jobs, plans them, runs them on workers and stores their results. It lives in `goose-control` and is started with `goose serve`. A coordinator keeps jobs in memory and treats workers as interchangeable, so several coordinators can run side by side. How a job runs on workers is in [Distributed execution](distributed.md). User guides: [Coordinator and workers](/guide/cluster/coordinator-and-workers), [Protocols and console](/reference/api/protocols-and-console).

## The `goose` CLI

`goose-cli` builds one binary, `goose`, with these subcommands:

| Subcommand | What it does |
| --- | --- |
| `sql` | Runs SQL locally, or against a coordinator. Also the REPL. |
| `serve` | Starts a coordinator. |
| `worker` | Starts a worker and joins a coordinator. |
| `profile` | Profiles one query locally or on a coordinator; see [Observability](observability.md#profiling-a-local-query). |
| `config` | Shows the effective client configuration and setting sources (`goose config show`). |
| `job` | Lists, inspects, waits for, reads results of, or cancels remote coordinator jobs (`ls`, `show`, `wait`, `result`, `cancel`). |
| `workspace` | Validates, summarizes, or formats a `Goosefile` offline (`check`, `plan`, `fmt`). |

**Local mode.** `goose sql` runs in-process, on an embedded database and session. Settings are resolved in this order, first wins: command-line flags, `GOOSE_*` environment variables, the `--config` TOML file, defaults.

**Workspace discovery.** The CLI loads `./Goosefile`, or else `~/.config/goose/workspace.goose`.

**REPL.** The REPL supports `.connect` and `.workspace` commands. Secrets are never written to the history file, `~/.goose_history`.

**Output.** Local and remote modes share one output module (`output.rs`). On an interactive terminal, a progress bar appears once a query has run for more than 2 seconds (`Duration::from_secs(2)`); once active, remote polling uses a 150 ms HTTP long-poll interval (`wait_ms=150`).

**Remote mode.** With `--endpoint`, the CLI sends the workspace as JSON with each request, so the coordinator needs no session state. Results come back as Arrow IPC.

## Jobs

`POST /api/v1/jobs` executes a single SQL statement or a semicolon-separated multi-statement SQL script in order and returns the final statement's result. Setting `result_mode: "stream_arrow"` requires a single read-only statement. Every remote job runs under the `RemoteUntrusted` workspace posture (see [Storage and formats](storage.md#workspace)) and may not create temporary tables.

Dynamic `PIVOT` must discover its column values before planning. The coordinator does this without taking a lock, against the job's own workspace snapshot, and within the job's budget, deadline and cancellation. If an ad-hoc write changes the data at the same time, the job fails with `409 CasConflict`.

Before a job starts, its quota is reserved (preflight). A concurrent conflicting change also returns `409 CasConflict`.

## Results

Results are stored as the job runs, owned by the attempt that produced them. They go to `<scratch-dir>/results`, or stay in memory (`memory://`) when there is no scratch directory.

`/api/v1/jobs/{id}/results` returns a job's result in the format the client asks for in `Accept`: Arrow IPC, lossless NDJSON, CSV, TSV or JSON.

With `result_mode: "stream_arrow"`, the client instead reads a live streaming cursor:

- Only one reader can attach, and attachment is synchronized.
- The retry latch closes when the first batch is published. After that, the job is not retried.
- Encoding finishes in two phases. The Arrow end-of-stream marker and the HTTP chunk terminator are withheld until the job's final state is committed. A client therefore never sees a clean end for a job that later fails.

## HTTP API

| Path | Purpose |
| --- | --- |
| `/api/v1/jobs*` | Submit, inspect and cancel jobs. |
| `/api/v1/jobs/{id}/results` | Fetch job results. |
| `/api/v1/tables*` | Tables, scoped to the tenant. |
| `/api/v1/cluster*` | Cluster membership. |
| `/api/v1/cache*` | Cache control. |
| `/metrics` | Prometheus metrics. |

The HTTP server accepts at most 256 connections at once (`MAX_CONNECTIONS`). Request headers are limited to 64 KiB (`MAX_HTTP_HEADER_BYTES`).

The web console is a single embedded HTML file. Its unlock dialog keeps the token in the browser's `sessionStorage`.

Authentication and request guards are in [Security](security.md).

## Scaling and reload

Coordinators run active-active. Workers are provisioned either by hand (`manual`) or by calling out to a webhook (`webhook`). Each coordinator identifies itself with the `X-Goose-Coordinator-Id` header.

The [worker plan](/guide/cluster/provisioning) combines membership and admission state under the pool lock. The pool withholds release permission while a draining worker holds a query slot or a maintenance lease, even between tasks. External providers own resource identity, startup and termination. A new process joins through normal registration and health checks.

On `SIGHUP`, a coordinator reloads its instance baseline (`InstanceBaseline`), the runtime settings shared by all jobs. The baseline is held as `RwLock<Arc<RuntimeContext>>`, so running jobs keep the version they started with.

## Code entry points

- `crates/goose-cli/src/cli.rs`, `sql.rs`, `repl/`, `output.rs`: CLI.
- `crates/goose-control/src/lib.rs`, `jobs/`: jobs and results.
- `crates/goose-control/src/http_server.rs`, `http_server/jobs.rs`, `http_protocol.rs`: HTTP API.
- `crates/goose-control/src/provisioner.rs`, `pool.rs` and `cluster.rs` implement admission and scaling.
- `console/`: web console source.
