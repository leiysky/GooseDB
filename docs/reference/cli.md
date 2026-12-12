# CLI Reference (`goose`)

The single `goose` binary runs interactive and batch SQL, coordinates distributed HTTP clusters, executes worker stages, captures operator profiles, manages remote jobs, and validates `Goosefile` workspaces. Passing a warehouse path or SQL string directly to `goose` invokes `goose sql` automatically.

## Subcommands Overview

| Subcommand | Purpose |
| --- | --- |
| `goose sql` (default) | Interactive SQL REPL and non-interactive local or remote query runner. |
| `goose serve` | Starts the HTTP/1.1 Jobs API coordinator, Prometheus `/metrics`, and embedded Web Console. |
| `goose worker` | Starts a stateless distributed execution worker and registers it with a coordinator. |
| `goose profile` | Captures an offline HTML/SVG execution, CPU, and memory timeline for one query, or re-exports a saved capture. |
| `goose config` | Displays effective client settings and their configuration sources (`goose config show`). |
| `goose job` | Lists, inspects, waits on, cancels, or downloads results for remote coordinator jobs. |
| `goose workspace` | Validates (`check`), summarizes (`plan`), or formats (`fmt`) a declarative `Goosefile`. |

## Global Flags

Configuration and authentication flags apply across `goose sql`, `goose config show`, and `goose job`:

| Flag | Env Var | Default | Description |
| --- | --- | --- | --- |
| `--config <FILE>` | `GOOSE_CONFIG` (`GOOSE_SERVER_CONFIG` on `serve`/`worker`) | Implicit layers | Explicit TOML configuration file path. |
| `--no-config` | `GOOSE_NO_CONFIG=1` | `false` | Skip implicit `/etc/goose/config.toml`, XDG user config, and `./goose.toml` files. |
| `--connection <NAME>` or `--flock <NAME>` | `GOOSE_CONNECTION` | `[client].connection` | Named coordinator entry from `[connection.<NAME>]` (conflicts with `--endpoint` and `--warehouse`). |
| `--endpoint <URL>` | `GOOSE_ENDPOINT` | none | Remote coordinator HTTP(S) base URL. |
| `--token <TOKEN>` | `GOOSE_TOKEN` | none | Bearer token for coordinator authentication (conflicts with `--token-file`). |
| `--token-file <PATH>` | `GOOSE_TOKEN_FILE` | none | File containing the Bearer token (conflicts with `--token`; keep mode `0600` on Unix). |

## Subcommand Flags

### `goose sql`

```sh
goose [WAREHOUSE] [SQL] [OPTIONS]
goose sql [WAREHOUSE] [SQL] [OPTIONS]
```

| Flag | Short / Alias | Env Var | Default | Description |
| --- | --- | --- | --- | --- |
| `--size <SIZE>` | — | — | none | Run a temporary read-only local Flock. Use a preset or a custom size such as `2:4GiB`. |
| `--max-nodes <N>` | — | — | 1 | Set the total node cap including the coordinator. Requires a size. |
| `--warehouse <DIR_OR_URI>` | `--database`, `<WAREHOUSE>` | `GOOSE_WAREHOUSE` | `:memory:` | `.goose` file, local directory, object-store URI, or `sample://...` URI. |
| `--workspace <FILE>` | `-w` | `GOOSE_WORKSPACE` | Auto-discovered locally | `Goosefile` path or URI (`./Goosefile` then `~/.config/goose/workspace.goose` locally; never auto-discovered with `--endpoint`). |
| `--no-workspace` | — | — | `false` | Disable automatic local `Goosefile` discovery. |
| `--init-workspace [PATH]` | — | — | `Goosefile` | Write a starter `Goosefile` without overwriting existing files and exit. |
| `--command <SQL>` | `-c`, `<SQL>` | — | Interactive REPL | Execute SQL string and exit. |
| `--file <FILE>` | `-f` | — | none | Execute SQL statements from `FILE` (`-f -` reads `stdin`). |
| `--detach` | — | — | `false` | Submit a remote job with `--endpoint` and print its job ID without waiting. |
| `--format <FMT>` | — | — | `box` (TTY) / `table` | `box`, `table`, `markdown`, `json`, `jsonl` (`ndjson`), `csv`, `tsv`, or `line`. |
| `--timing` / `--no-timing` | — | `GOOSE_TIMING=1` | `false` | Enable or suppress elapsed `Time: <ms> ms` output on `stderr`. |
| `--explain` | — | — | `false` | Print logical and physical plans to `stderr`. |
| `--profile` | — | — | `false` | Print operator execution profile to `stderr` (embedded under `profile` in `--format json`). |
| `--export <FILE>` | — | — | none | Export captured profile report (requires `--profile`; add `--no-sql` to redact query text). |
| `--threads <N>` | — | `GOOSE_THREADS` | Host CPUs | Morsel execution thread count (`>= 1`). |
| `--memory-limit <SIZE>` | — | `GOOSE_MEMORY_LIMIT` | Unbounded (`L / 2` in cgroup) | Per-query execution memory pool cap. |
| `--scratch-dir <DIR>` | — | `GOOSE_SCRATCH_DIR` | none (zero disk writes) | Enables `<DIR>/spill` and defaults `<DIR>/cache` (except on Linux `tmpfs`/`ramfs`). |
| `--cache-dir <DIR>` | — | `GOOSE_CACHE_DIR` | `<scratch-dir>/cache` | L2 disk object cache directory. |
| `--cache-disk <SIZE>` | — | `GOOSE_CACHE_DISK` | `1GiB` (`min(1GiB, L / 8)`) | L2 disk object cache capacity (`256 KiB` blocks). |
| `--cache-memory <SIZE>` | — | `GOOSE_CACHE_MEMORY` | `256MiB` (`min(256MiB, L / 4)`) | In-RAM object cache capacity. |

### `goose config sizes`

List the per-node execution limits and the maximum number of nodes that fit on this host. The presets XS, S, M, L, XL, 2XL and 4XL double in size from 4 threads and 16 GiB to 256 threads and 1 TiB. A zero in the last column means the preset is unavailable. Memory checks apply when the host reports capacity. The JSON list includes only available sizes.

```sh
goose config sizes
goose config sizes --size XS --max-nodes 2 --json
goose --size 1:1GiB "SELECT 42"
```

An invocation owns the temporary group. It cannot detach jobs or combine sizing with a warehouse, coordinator connection, credentials, or explicit execution and cache flags. Use `--flock analytics` to select an existing named CLI connection. Python context names stay inside Python.

### `goose serve`

`goose serve` never auto-loads `./Goosefile`; pass `-w Goosefile` or configure `[server].workspace`. Non-loopback bind addresses require client authentication unless `--insecure-no-auth` is set explicitly.

| Flag | Alias / Env Var | TOML Key | Default | Description |
| --- | --- | --- | --- | --- |
| `--http <HOST:PORT>` | `--listen`, `--bind` / `GOOSE_HTTP_ADDR` | `[server].http` | `127.0.0.1:8080` | HTTP listener address for `/api/v1/*`, `/metrics`, and the Web Console. |
| `--workspace <FILE>` | `-w` / `GOOSE_WORKSPACE` | `[server].workspace` | none | Baseline `Goosefile` (`SIGHUP` reloads atomically on Unix). |
| `--warehouse <DIR_OR_URI>` | `<WAREHOUSE>` / `GOOSE_WAREHOUSE` | `[server].warehouse` | none | Baseline warehouse path or URI. |
| `--token <TOKEN>` / `--token-file <PATH>` | `GOOSE_TOKEN` / `GOOSE_TOKEN_FILE` | `[auth].token_file` | none | Static client Bearer credential. |
| `--cluster-token-file <PATH>` | `GOOSE_CLUSTER_TOKEN_FILE` | `[auth].cluster_token_file` | Falls back to single static `--token*` | Shared secret authenticating `/api/v1/internal/worker/*` and direct TCP shuffle. |
| `--dev-token` | — | — | `false` | Generate a one-time 256-bit Bearer token and print it to `stderr`. |
| `--insecure-no-auth` | `GOOSE_INSECURE_NO_AUTH` | — | `false` | Allow unauthenticated non-loopback listening (logs a startup warning). |
| `--allow-local-paths` | `GOOSE_ALLOW_LOCAL_PATHS` | `[server].allow_local_paths` | `false` | Permit local filesystem reads outside declared mounts. |
| `--cors-allow-origin <ORIGIN>` | `GOOSE_CORS_ALLOW_ORIGIN` | `[server].cors_allow_origins` | `[]` | Allowed cross-origin browser origins (repeatable). |
| `--shuffle-mode <MODE>` | — | `[server].shuffle_mode` | `auto` | Distributed shuffle transport: `auto`, `direct-tcp`, or `object-store`. |
| `--shuffle-uri <URI>` | — | `[server].shuffle_uri` | none | Staging URI for `object-store` shuffle mode. |
| `--default-timeout-secs <N>` | — | `[server].default_timeout_secs` | none | Default per-job execution deadline in seconds. |
| `--default-max-scan <SIZE>` | `GOOSE_DEFAULT_MAX_SCAN` | `[server].default_max_scan` | none | Default per-job scan byte budget. |
| `--auto-compact` | — | `[server].auto_compact` | `false` | Enable background maintenance checks on writable mounts. |
| `--drain-timeout-secs <N>` | `GOOSE_DRAIN_TIMEOUT_SECS` | `[server].drain_timeout_secs` | `25` | Grace window for in-flight jobs on `SIGTERM`. |
| `--idle-exit-secs <N>` | `GOOSE_IDLE_EXIT_SECS` | `[server].idle_exit_secs` | none | Exit cleanly after `N` idle seconds with zero active jobs. |
| `--provisioner <KIND>` | `GOOSE_PROVISIONER` | `[pool].provisioner` | `manual` | Worker scaling backend (`manual` or `webhook`). |
| `--no-prewarm` | — | — | `false` | Suppress speculative worker starts for cold queries that execute on the coordinator. Sized local Flocks enable this flag. |
| `--min-workers <N>` / `--max-workers <N>` | `GOOSE_MIN_WORKERS` / `GOOSE_MAX_WORKERS` | `[pool].min_workers` / `max_workers` | `0` / `16` | Desired worker pool bounds for autoscaling. |
| `--idle-ttl-secs <N>` | `GOOSE_IDLE_TTL_SECS` | `[pool].idle_ttl_secs` | `120` | Worker idle TTL before scale-in drain recommendation. |
| `--max-local-scan <SIZE>` | `GOOSE_MAX_LOCAL_SCAN` | `[pool].max_local_scan` | Unset | Require a worker lease when the estimated scan exceeds this size, including on cold pools and after provisioning timeouts. |
| `--scale-out-threshold <SIZE>` | `GOOSE_SCALE_OUT_THRESHOLD` | `[pool].scale_out_threshold` | `64MiB` | Estimated scan bytes above which queries fan out across workers. |

`goose serve` also accepts `--config` (`GOOSE_SERVER_CONFIG`), `--threads`, `--memory-limit`, `--scratch-dir`, and `--cache-*`.

### `goose worker`

| Flag | Env Var | Default | Description |
| --- | --- | --- | --- |
| `--join <URL>` | `GOOSE_COORDINATOR_URL` | Required | Coordinator HTTP(S) URL for worker registration and heartbeats. |
| `--cluster-token-file <PATH>` | `GOOSE_CLUSTER_TOKEN_FILE` | none (loopback only) | Shared cluster secret file matching the coordinator. |
| `--config <FILE>` | `GOOSE_SERVER_CONFIG` | none | Explicit deployment TOML configuration file. |
| `--direct-bind <HOST:PORT>` | — | `0.0.0.0:0` (auth) / loopback | Worker TCP listener for stage dispatch and direct shuffle. |
| `--advertise <HOST:PORT>` | — | Coordinator-facing address | Externally reachable `HOST:PORT` advertised to peers. |
| `--id <WORKER_ID>` | — | Auto-generated | Unique worker identifier. |
| `--threads <N>` | `GOOSE_THREADS` | Host CPUs | Morsel driver threads per worker. |
| `--memory-limit <SIZE>` | `GOOSE_MEMORY_LIMIT` | Unbounded (`L / 8` per slot in cgroup) | Per-stage execution memory limit. |
| `--scratch-dir <DIR>` / `--cache-*` | `GOOSE_SCRATCH_DIR` / `GOOSE_CACHE_*` | none | Local spill directory and two-tier object cache limits. |
| `--drain-timeout-secs <N>` | `GOOSE_DRAIN_TIMEOUT_SECS` | `25` | Maximum seconds to drain active stages on `SIGTERM`. |
| `--idle-exit-secs <N>` | `GOOSE_IDLE_EXIT_SECS` | none | Self-exit after `N` seconds with zero active stages. |

### `goose profile`

```sh
goose profile "<SQL>" --out ./capture-dir [--svg] [--memory] [--no-sql]
goose profile -f query.sql --out ./capture-dir --endpoint https://goose.example.com
goose profile export ./capture-dir --out report.html [--no-sql]
```

| Flag / Subcommand | Description |
| --- | --- |
| `<SQL>` / `-f, --file <FILE>` | Single SQL statement or query file to execute and profile. |
| `--out <PATH>` | Output capture directory (or `.html` / `.svg` file for `goose profile export`). |
| `--svg` | Write a static vector timeline and sampled CPU flamegraph alongside the capture (local only). |
| `--memory` / `--memory-interval-ms <MS>` | Sample process RSS and allocator statistics every `MS` ms (default `15`, clamped `5..=1000`; local only). |
| `--no-sql` | Redact SQL query text and operator expression labels from the exported report. |
| `--endpoint <URL>` | Collect operator metrics and per-worker shuffle stats from a remote coordinator. |
| `--workspace`, `--threads`, `--memory-limit`, `--scratch-dir` | Local workspace and execution resource overrides for the profiled run. |
| `export <CAPTURE> --out <FILE>` | Render a previously saved capture directory to an offline `.html` or `.svg` file. |

### `goose config`, `goose job` & `goose workspace`

| Command | Flags & Arguments | Behavior |
| --- | --- | --- |
| `goose config show` | Global config/connection flags + `goose sql` option overrides | Prints effective client settings and their resolved sources without reading token contents. |
| `goose job ls` | `--endpoint`/`--connection`, `--token*` | Prints caller job records from `/api/v1/jobs` as JSON. |
| `goose job show <ID>` | `<ID>` (`u64`), auth flags | Prints the current JSON job record and progress counters for `<ID>`. |
| `goose job wait <ID>` | `<ID>` (`u64`), auth flags | Long-polls until `<ID>` finishes; exits non-zero if `FAILED` or `CANCELLED`. |
| `goose job cancel <ID>` | `<ID>` (`u64`), auth flags | Sends `DELETE /api/v1/jobs/<ID>` and prints the updated JSON record. |
| `goose job result <ID>` | `--format <FMT>`, auth flags | Streams and formats results for a `SUCCEEDED` job (`box`, `csv`, `jsonl`, etc.). |
| `goose workspace check [FILE]` | `--posture trusted\|remote`, `--format text\|json` | Validates syntax, secret references, scopes, and endpoint posture offline (`FILE` defaults to `Goosefile`). |
| `goose workspace plan [FILE]` | `--posture trusted\|remote`, `--format text\|json` | Lists declared mounts, static sample tables, and redacted credential sources. |
| `goose workspace fmt [FILE]` | `--check` or `--write` | Prints canonical formatting to `stdout`, verifies formatting (`--check`), or rewrites `FILE` atomically (`--write`). |

## `goose.toml` Configuration & Precedence

Settings resolve from lowest to highest precedence:

1. `/etc/goose/config.toml` (`sql` and `serve`)
2. `$XDG_CONFIG_HOME/goose/config.toml` (default `~/.config/goose/config.toml`; relative `XDG_CONFIG_HOME` values are ignored)
3. `./goose.toml` (`goose sql` only; implicit project files cannot redefine or auto-select authenticated connections)
4. Explicit `--config <FILE>`, `GOOSE_SERVER_CONFIG` (`serve`/`worker`), or `GOOSE_CONFIG`
5. `GOOSE_*` environment variables
6. Explicit CLI flags

Unknown TOML keys fail validation immediately. Byte-size strings accept integer values with `B`, `K`/`KB`, `M`/`MB`, `G`/`GB`, `T`/`TB` or `Ki`/`KiB`, `Mi`/`MiB`, `Gi`/`GiB`, `Ti`/`TiB`. When a Linux cgroup memory limit `L` is active, defaults scale automatically (`--memory-limit` = `L / 2` for `sql` and `L / 8` per slot for `serve`/`worker`; `--cache-memory` = `min(256MiB, L / 4)`; `--cache-disk` = `min(1GiB, L / 8)`).

| TOML Section | Supported Keys |
| --- | --- |
| `[client]` | `connection`, `warehouse`, `workspace`, `scratch_dir`, `endpoint`, `token_file` |
| `[connection.<name>]` | `endpoint`, `token_file` (resolved relative to the declaring TOML file) |
| `[execution]` | `threads`, `memory_limit` |
| `[cache]` | `cache_dir`, `cache_disk`, `cache_memory` |
| `[output]` | `format`, `timing` |
| `[repl]` | `format`, `history_hints`, `edit_mode` (`"emacs"` \| `"vi"`), `history_file`, `history_size`, `color` |
| `[server]` | `http`, `workspace`, `warehouse`, `allow_local_paths`, `cors_allow_origins`, `shuffle_mode`, `shuffle_uri`, `auto_compact`, `default_timeout_secs`, `default_max_scan`, `max_cell_input_rows`, `max_cell_input_bytes`, `notebooks_dir`, `drain_timeout_secs`, `idle_exit_secs` |
| `[auth]` | `token_file`, `cluster_token_file`, `tokens`, `hmac_secret_file`, `hmac_issuer`, `hmac_audience`, `oidc_issuer`, `oidc_audience`, `oidc_jwks_uri`, `tenant_claim` |
| `[pool]` | `provisioner`, `min_workers`, `max_workers`, `idle_ttl_secs`, `scale_out_threshold`, `max_local_scan`, `provisioner_webhook`, `provisioner_webhook_token` |

## Output Formats & Exit Codes

| Output Mode | Behavior |
| --- | --- |
| `box` | Default TTY mode: Unicode grid with column type subheaders, right-aligned numbers, and terminal-width clipping. |
| `table` | Default non-TTY mode: unclipped ASCII `+---+` grid. |
| `markdown` | GitHub-flavored Markdown pipe table with right-aligned numeric columns. |
| `line` | Vertical `column = value` record blocks. |
| `csv` / `tsv` | RFC 4180 CSV or escaped TSV (`NULL` renders as `""` unless overridden in the REPL). |
| `json` | Envelope object containing `query_id`, `routing_mode`, `wall_ms`, `total_rows`, `columns`, `rows`, `sink_summary`, `encode_report`, and `profile`. |
| `jsonl` (`ndjson`) | One JSON object per row (`Variant` inlined as JSON, `NULL` as `null`). |

| Exit Code | Meaning |
| --- | --- |
| `0` | Command succeeded, `--help`/`--version` printed, or downstream pipe closed cleanly (for example `head`). |
| `1` | SQL execution, authentication, configuration, transport, or `goose workspace check` / `fmt --check` validation failure. |
| `2` | CLI argument parse error or unreadable workspace input file. |
| `130` | Interrupted by `SIGINT` (`Ctrl-C`) during non-interactive execution. |

## Interactive REPL Dot-Commands

Start the REPL by running `goose` or `goose sql` without `-c`, `-f`, or positional SQL. Enter [Workspace DSL](/reference/workspace-dsl) statements (`mount`, `unmount`, `secret`, `use`, `set`, `unset`) inline at the prompt.

| Group | Command | Aliases | Behavior |
| --- | --- | --- | --- |
| **General** | `.help [command]` | `help`, `?`, `\?` | Show grouped command reference and sample SQL recipes. |
| **Catalog** | `.tables [pattern]` | `\dt` | List tables matching `*`, `%`, `?` wildcards or a substring. |
| **Catalog** | `.databases` | `\l` | Execute `SHOW DATABASES`. |
| **Catalog** | `.schema [table]` | `\d` | List all tables or run `DESCRIBE <table>`. |
| **Catalog** | `.describe <table>` | — | Run `DESCRIBE <table>`. |
| **Catalog** | `.summarize <table>` | — | Run `SUMMARIZE <table>`. |
| **Settings** | `.settings [key]` | — | Inspect effective SQL session settings (`timezone`, `stage_execution_mode`) and their sources. |
| **Workspace** | `.workspace [show\|init [path]\|load <file>\|reset]` | — | Show redacted workspace state, scaffold a `Goosefile`, load a file, or reset interactive edits. |
| **Display** | `.mode [format]` | `.format` | Show or change the active output format. |
| **Display** | `.maxrows [N\|off]` | — | Cap displayed rows in human-formatted modes (default `40` on a TTY). |
| **Display** | `.width [cols\|auto]` | — | Override terminal wrap width. |
| **Display** | `.nullvalue [text]` | — | Set display text for SQL `NULL` (default `"NULL"` in tables, `""` in CSV/TSV). |
| **Display** | `.headers [on\|off]` | — | Toggle column header rendering. |
| **Display** | `.timer [on\|off]` | `\timing` | Toggle `Time: <ms> ms` timing lines. |
| **Display** | `.profile [on\|off\|--export FILE]` | — | Toggle operator profile printing or export the next profile to `FILE`. |
| **Display** | `.explain [on\|off]` | — | Toggle plan printing before query results. |
| **Display** | `.echo [on\|off]` | — | Echo each SQL statement before execution. |
| **Preferences** | `.set <key> <value>` | — | Set session UI preferences (`edit_mode`, `history_hints`, `history_file`, `history_size`, `color`, `format`, `timing`). |
| **Session** | `.connect <target> [--token <tok> \| --token-file <path>]` | — | Switch live between `:memory:`, a local `.goose` file or directory, or a remote HTTP(S) coordinator. |
| **Session** | `.output [path\|stdout]` | — | Redirect all subsequent query results to `path` or restore `stdout`. |
| **Session** | `.once <path>` | — | Write only the next query's output to `path`. |
| **Session** | `.read <path>` | `\i` | Execute SQL statements from `path`. |
| **Session** | `.history [N\|clear]` | — | Print the last `20` (or `N`) history entries, or clear saved history. |
| **Session** | `.cd [path]` | — | Change the process working directory. |
| **Session** | `.clear` | `clear` | Clear the terminal screen. |
| **Session** | `.quit` | `.exit`, `\q`, `quit`, `exit` | Exit the REPL. |

REPL history is written to `$GOOSE_HISTORY` (default `~/.goose_history`, `2,000` entries, mode `0600`). Lines starting with whitespace, `secret` blocks, URIs containing userinfo or query strings, and lines containing credential keywords (`PASSWORD`, `ACCESS_KEY`, `SECRET_KEY`, `CLIENT_SECRET`, `SAS_TOKEN`, `SESSION_TOKEN`, `API_KEY`, `BEARER`, `AUTHORIZATION`) are omitted automatically.
