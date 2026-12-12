# CLI & REPL

Run local or remote SQL (`sql`), start a coordinator (`serve`), or join as a worker (`worker`).

## SQL errors

The CLI prints the source line on stderr and underlines the expression that caused a syntax or binding error. A type conflict can point to both operands. For example:

```text
error: [T0101] Incompatible types in CASE: Int64 and Utf8
 --> SQL:3:7
  |
2 |  WHEN TRUE THEN 1
  |                 - has type Int64
3 |  ELSE '错' END
  |       ^^^^ has type Utf8
```

File diagnostics use the original filename and line number, including earlier statements in a script. Tabs expand in the excerpt and the underline accounts for wide characters. The arrow reports a one-based character column. A location-only error is shown when displaying the SQL would expose credentials. A coordinator that supplies only an error message retains its text.

## Subcommands & Positional Shorthands

| Subcommand | Role |
| --- | --- |
| `sql` | Execute SQL non-interactively or open a local/remote interactive REPL |
| `profile` | Run one local SQL statement in a dedicated process and capture thread intervals and CPU stack samples |
| `serve` | Run a stateless HTTP coordinator exposing `/api/v1/*`, `/metrics`, and Web Console |
| `worker` | Join a coordinator as a stateless direct-TCP worker |
| `job` | List, inspect, wait for, cancel or read coordinator jobs |
| `config show` | Display effective client settings and their sources |

Running `goose` prints usage and examples. Use `goose sql` for an interactive session, or pipe SQL into `goose sql`. All subcommands (plus `goose help [subcommand]`, exiting `0`) accept `-h`/`--help` and `-V`/`--version`. When the first argument is not a subcommand, `help`, `--help`, or `--version`, `goose` inserts `sql` and hoists leading `--endpoint`, `--token`, and `--token-file`:

```sh
goose "<SQL>"
goose [sql] <WAREHOUSE> ["<SQL>"]
goose --endpoint <URL> ["<SQL>"]
```

A first argument becomes `--warehouse <ARG>` when it is a `sample://...` URI (no whitespace), an existing local file/directory (non-`.goose` files print guidance to use `SELECT * FROM '<path>'`), a `.goose` path, or a whitespace-free remote URI (`s3://`, `s3a://`, `s3n://`, `gs://`, `gcs://`, `az://`, `azblob://`, `abfs://`, `abfss://`, `http://`, `https://`) not starting with `-`, `/*`, or a SQL keyword (`SELECT`, `WITH`, `VALUES`, `CALL`, `CREATE`, `DROP`, `INSERT`, `COPY`, `DESCRIBE`, `DESC`, `EXPLAIN`, `SHOW`, `PIVOT`, `UNPIVOT`, `SUMMARIZE`, `OPTIMIZE`).

`goose sql` connects remotely when `--endpoint` is passed, or when `GOOSE_ENDPOINT` is set without a warehouse (printing a `stderr` notice so environment-selected remote runs are explicit); local runs execute in-process (`Ctrl-C` cancels directly) and remote runs submit `/api/v1/jobs` over Arrow IPC. Automatic `./Goosefile` and `~/.config/goose/workspace.goose` discovery applies only to local SQL; remote SQL loads `-w`/`GOOSE_WORKSPACE` under remote policy.

## Capture a local query

Install samply 0.13.1. Linux also requires `perf` with permission to sample a
child process. For function names in the flame graph, build with symbols:

```sh
cargo rustc --release --locked -p goose-cli --bin goose -- -C strip=none
target/release/goose profile --file query.sql --threads 4 --out capture
samply load capture/cpu.json
```

Pass one SQL statement directly or use `--file`. Each capture needs a new
directory. `result.json` contains the returned rows. Open `trace.json` in
Perfetto to see exclusive intervals on OS threads and separate tracks for
logical drivers. A driver waiting for input can share a time range with
another driver computing on the same thread. Its queue time begins when
work becomes eligible and ends at dispatch. Parallel work submitted inside an
operator carries the same operator ID onto the participating worker threads.
For hash builds the phase field distinguishes copying columns, preparing keys
and constructing the lookup table. Child intervals contribute CPU once. Input
rows are counted when the build begins. Exclusive wall intervals use fastant;
the system monotonic and Unix clocks align those intervals with external samples.

Double-click `capture/profile.html` to open the interactive report offline. The file includes its scripts, styles, operator metrics, timeline and available CPU samples. Use **Zoom in**, **Pan** and **Reset** to navigate. Hover for exclusive interval duration and recorded row counts. Click an interval, an operator in the tree, or choose a recorded group with the keyboard to inspect its wait reasons. **Show recorded interval** returns to the matching timeline region. Driver waits can overlap thread activity. Per-thread totals can exceed query wall time.

Export a saved capture without running SQL or starting a sampler:

```sh
goose profile export capture --out report.html
goose profile export capture --out shared.html --no-sql
goose profile export capture --out preview.svg
```

After a successful capture, report generation errors appear as warnings. The command prints the trace and CPU sample paths and exits successfully. An explicit `goose profile export` returns an error if it cannot write the requested file.

The SVG is a static preview for an issue or document. Add `--svg` during capture to also produce `profile.svg`. HTML reports include the recorded SQL when available. Use `--no-sql` to omit the SQL and plan arguments. Using it during capture also skips writing `query.sql`. Query result rows are excluded from reports.

A saved directory needs `trace.json` and `profile.json`. Optional `result.json` provides the tree, `cpu.json` provides sampled stacks, and `query.sql` provides the original statement. The tree links to waits through recorder instance IDs from the same capture. Older trees without these IDs display **Attribution unknown**. The recorded groups remain available individually in the selector. The report distinguishes unavailable metrics from measured zeros.

Each HTML or SVG is limited to 16 MiB. When necessary, the exporter combines nearby intervals on the same track and shows their time range, count and per-state accumulated duration. Operator summaries retain the original counts. The report lists capture-time drops separately. Re-exporting the same inputs with the same binary and options produces identical bytes. If the report still exceeds the limit, the error identifies the largest section and suggests how to inspect it. The previous file is preserved.

For the operator tree of an ordinary local or remote query, save it from the same execution:

```sh
goose sql --profile --export operators.html 'SELECT count(*) FROM sample.tpch.orders'
```

For a query routed to workers, open **Critical path** in the offline HTML report.
**Saved at 2×** estimates how much sooner the last reply would arrive if one
stage group took half as long. **Show all groups** reveals parallel branches
that can limit the gain. The [replay rules](../architecture/observability.md#critical-path-and-counterfactuals)
explain the measured window and the independent estimates.

In the REPL, enter `.profile --export operators.html` (or `.profile --export --no-sql operators.html`) and run a query. Each completed query replaces the profile in that file. Use `.profile off` to clear the export destination. SQL exports contain the operator metrics. Use `goose profile` when you also need the sampled CPU stacks and timeline.

`profile.json` records the query window, OS thread IDs, physical operator
instances, input and output row counts where observed, and exclusive thread CPU
nanoseconds when available. A scan's per-row cost uses emitted rows. Linux also
reports per-thread scheduler CPU and runqueue nanoseconds, voluntary and involuntary
context switch counts, and major page faults from two reads of procfs around
execution. A new thread contributes its counts since creation. Exited or reused
thread IDs yield null. The top-level `host_vcpu_steal` records steal ticks per
logical CPU in the process leader's affinity mask and the number of ticks per
second. Steal describes all workloads on those vCPUs during the sampling window.
Context switches and faults are event counts and do not measure time blocked. macOS records process-wide instructions and cycles.
Unavailable measurements appear as null. The timeline has a one-million-interval
limit. Its summary includes every observed interval and reports the first
omission and the number dropped.

`cpu.json` contains 199 Hz stack samples in the SQL execution window.
`sample-window.json` records the clock mapping and sample counts per OS thread.
Linux retains the original `perf.data` recording as `cpu.data`. Keep the
executable with symbols available to samply. On macOS keep its symbol sidecar
alongside the capture.

To measure the instruction cost of interval recording on macOS, repeat the
same profile with `GOOSE_PROFILE_COUNTERS_ONLY=1` and a fresh output directory.
The calibration run skips interval recording and reads the same two process
counters over the same execution window.

## Background jobs

With a coordinator selected, `goose sql --detach` accepts one SQL statement from an argument, a file or standard input. It writes the numeric job ID to stdout as soon as the coordinator accepts the statement. The coordinator keeps running the job after the client exits. Select the same endpoint and credentials when checking it from another shell.

```bash
export GOOSE_ENDPOINT=http://127.0.0.1:8080
id=$(goose sql --detach "SELECT count(*) AS n FROM range(10)")
goose job ls
goose job show "$id"
goose job wait "$id"
goose job result "$id" --format jsonl
```

`ls`, `show`, `wait` and `cancel` print coordinator metadata as JSON. `wait` exits with an error if the job fails or is cancelled. Use `goose job cancel "$id"` to request cancellation. For a local query, use shell job control or start a local coordinator with `goose serve`.

The coordinator keeps inline results in a byte-limited cache. A job can still show `SUCCEEDED` after its rows have been evicted. In that case, `goose job result` reports `Job results expired`. To keep a copy, redirect the result to a file while it is available.

## Configuration Precedence & Sizes

SQL and serve load `/etc/goose/config.toml` and `$XDG_CONFIG_HOME/goose/config.toml` (default `~/.config/goose/config.toml`). SQL then loads `./goose.toml`. Both commands accept an explicit `--config FILE` or `GOOSE_CONFIG`. For serve, `GOOSE_SERVER_CONFIG` takes precedence over `GOOSE_CONFIG`. Environment variables override file settings, and flags override the environment. Use `--no-config` or `GOOSE_NO_CONFIG=1` to skip implicit files. Workers accept an explicit deployment file. Use `[client]` for SQL warehouse, scratch and workspace settings and `[server]` for deployments. Relative XDG directories are ignored.


```toml
[execution]
threads = 4

[client]
connection = "dev"

[connection.dev]
endpoint = "https://dev.example.org"
token_file = "dev.token"

[output]
timing = true

[repl]
format = "box"
history_hints = true
edit_mode = "emacs"
history_file = "history"
history_size = 2000
color = true
```

Select a coordinator with `goose sql --connection dev` or `GOOSE_CONNECTION`. A higher-layer connection entry replaces the whole entry, including its credential. Connection token files and history paths resolve relative to the declaring file. Keep authenticated defaults and history-file paths in user or explicit configuration. An implicit project file can define and select anonymous connections and change display or execution limits. It cannot redefine or silently select an authenticated connection. An explicit token requires a trusted or explicitly selected endpoint. A project-selected coordinator is announced on stderr. Keep token files readable only by their owner (on Unix, mode 0600). Use `--no-timing` to override configured timing. Existing explicit server files still accept `[auth].token`; prefer `token_file`. Unknown TOML options produce an error.

`goose config show` displays effective client values and their sources, including connection name and endpoint, without loading token contents. `goose --no-config config show --config my.toml` inspects a single file with the current environment. `--timing`, `GOOSE_TIMING=1`, or `[output] timing = true` prints each completed query's elapsed milliseconds to stderr for all result formats.

Byte sizes accept integers with `B`, `K`/`KB`, `M`/`MB`, `G`/`GB`, `T`/`TB` or `Ki`/`KiB`, `Mi`/`MiB`, `Gi`/`GiB`, `Ti`/`TiB` (no decimals or negatives).

**Linux cgroup defaults (when limit `L` is set)**: `--memory-limit` = `L / 2` for `sql` and `L / 8` per slot (`4` slots) for `serve`/`worker`, worker shuffle inbox = `15%` of `L` (`2GiB` outside cgroup), `--cache-memory` = `min(256MiB, L / 4)` (`L1 = cache_memory / 8`), `--cache-disk` = `min(1GiB, L / 8)`.

## Subcommand Flags

`--help` groups options under **Workspace & Data**, **Network & Auth**, **Execution & Output**, and **Worker Pool**; tuning flags remain accepted on the CLI.

### `goose sql`

| Flag | Short / Alias | Env Var | Default | Notes |
| --- | --- | --- | --- | --- |
| `--warehouse` | `--database`, `<WAREHOUSE>` | `GOOSE_WAREHOUSE` | none | `.goose` file, directory, remote URI, or `sample://...` |
| `--workspace` | `-w` | `GOOSE_WORKSPACE` | local auto-discovers `./Goosefile` or `~/.config/goose/workspace.goose` | `Goosefile` path (missing explicit file fails) |
| `--no-workspace` | — | — | `false` | Disable automatic `Goosefile` discovery |
| `--init-workspace` | — | — | none | Write starter `Goosefile` (no overwrite) and exit |
| `--endpoint` | — | `GOOSE_ENDPOINT` | none | Remote coordinator URL |
| `--token` / `--token-file` | — | `GOOSE_TOKEN` / `GOOSE_TOKEN_FILE` | none | Bearer auth (mutually exclusive) |
| `--threads` | — | `GOOSE_THREADS` | host CPUs | Worker thread count (`>= 1`) |
| `--memory-limit` | — | `GOOSE_MEMORY_LIMIT` | unbounded (`L / 2` `sql`, `L / 8` `serve`/`worker` in cgroup) | Per-query memory limit |
| `--scratch-dir` | — | `GOOSE_SCRATCH_DIR` | none | Enables `<DIR>/spill` and defaults cache to `<DIR>/cache` (except on Linux `tmpfs`/`ramfs`) |
| `--cache-dir` | — | `GOOSE_CACHE_DIR` | `<scratch-dir>/cache` | Object cache under `<DIR>/sql` |
| `--cache-disk` / `--cache-memory` | — | `GOOSE_CACHE_DISK` / `GOOSE_CACHE_MEMORY` | `1GiB` / `256MiB` | Object cache disk and RAM limits (`256 KiB` blocks) |
| `--format` | — | — | `box` (TTY) / `table` | `box`, `table`, `markdown`, `json`, `jsonl` (`ndjson`), `csv`, `tsv`, `line` |
| `--explain` / `--profile` | — | — | `false` | Print plans or White-Box profile to `stderr` (`json` embeds `profile`) |
| `--command` / `--file` / `<SQL>` | `-c` / `-f` | — | interactive REPL | Non-interactive SQL input (`-f -` reads `stdin`) |

### `goose serve`

Accepts shared warehouse, `-w`/`--workspace` (`GOOSE_WORKSPACE`, `[server].workspace`), `--token*`, `--threads`, `--memory-limit`, `--scratch-dir`, and `--cache-*` flags plus:

| Flag | Env Var | TOML Key | Default |
| --- | --- | --- | --- |
| `--config <FILE>` | `GOOSE_SERVER_CONFIG` | — | none |
| `--http <HOST:PORT>` (`--listen`) | `GOOSE_HTTP_ADDR` | `[server].http` | `127.0.0.1:8080` (non-loopback requires auth) |
| `--cluster-token-file <PATH>` | `GOOSE_CLUSTER_TOKEN_FILE` | `[auth].cluster_token_file` | none (falls back to single static `--token*` only) |
| `--dev-token` | — | — | `false` (prints one-time 256-bit token to `stderr`) |
| `--insecure-no-auth` | `GOOSE_INSECURE_NO_AUTH` | — | `false` (unauthenticated non-loopback with `WARN`) |
| `--allow-local-paths` | `GOOSE_ALLOW_LOCAL_PATHS` | `[server].allow_local_paths` | `false` |
| `--cors-allow-origin <ORIGIN>` | `GOOSE_CORS_ALLOW_ORIGIN` | `[server].cors_allow_origins` | `[]` |
| `--shuffle-mode <MODE>` | — | `[server].shuffle_mode` | `auto` (`direct-tcp`, `object-store`) |
| `--shuffle-uri <URI>` | — | `[server].shuffle_uri` | none |
| `--default-timeout-secs <N>` | — | `[server].default_timeout_secs` | none |
| `--default-max-scan <SIZE>` | `GOOSE_DEFAULT_MAX_SCAN` | `[server].default_max_scan` | none |
| `--auto-compact` | — | `[server].auto_compact` | `false` |
| `--drain-timeout-secs <N>` / `--idle-exit-secs <N>` | `GOOSE_DRAIN_TIMEOUT_SECS` / `GOOSE_IDLE_EXIT_SECS` | `[server].*_secs` | `25` / none |
| `--provisioner <KIND>` | `GOOSE_PROVISIONER` | `[pool].provisioner` | `manual` (`webhook`) |
| `--min-workers` / `--max-workers` / `--idle-ttl-secs` | `GOOSE_MIN_WORKERS` / `GOOSE_MAX_WORKERS` / `GOOSE_IDLE_TTL_SECS` | `[pool].*` | `0` / `16` / `120` |
| `--scale-out-threshold <SIZE>` | `GOOSE_SCALE_OUT_THRESHOLD` | `[pool].scale_out_threshold` | `64MiB` |

`goose serve` never auto-loads `./Goosefile` (pass `-w Goosefile`). See [Security & Deployment](/guide/cluster/security-and-deployment) and [Coordinator & Workers](/guide/cluster/coordinator-and-workers) for `[auth]`, `[pool]`, webhook (`--provisioner-webhook*`), and `goose worker` flags.

## Catalog Discovery

```sql
SHOW CATALOGS;          -- alias of SHOW DATABASES
SHOW SCHEMAS IN sample; -- or SHOW NAMESPACES FROM sample
SELECT table_schema, table_name, table_type FROM information_schema.tables WHERE table_catalog = 'sample' ORDER BY 1, 2;
SELECT column_name, ordinal_position, data_type, is_nullable FROM information_schema.columns
WHERE table_catalog = 'sample' AND table_schema = 'tpch' AND table_name = 'region' ORDER BY ordinal_position;
```

Read-only `information_schema.schemata`, `tables`, and `columns` cover all mounts (`default` schema on flat mounts; `memory.default` for session `TEMP` tables).

## Output Modes & Exit Codes

| Mode | Behavior |
| --- | --- |
| `box` | Default TTY mode: Unicode box grid, type subheaders, right-aligned numbers, width clipping (`TIOCGWINSZ`/`COLUMNS`/`120`) |
| `table` | Default non-TTY mode: unclipped ASCII grid (`+-+`) |
| `markdown` | GFM pipe table (`\| ... \|`) with right-aligned numeric columns (`---:`) |
| `line` | Vertical `column = value` blocks |
| `csv` / `tsv` | Delimited output (RFC 4180 CSV; escaped TSV); `NULL` defaults to `""` |
| `json` | Object with `query_id`, `routing_mode`, `wall_ms`, `total_rows`, `columns`, `rows`, `sink_summary`, `encode_report`, `profile` |
| `jsonl` (`ndjson`) | One JSON object per row (`Variant` as JSON, `NULL` as `null`) |

`EXPLAIN ANALYZE` prints one numbered execution tree. Each operator shows its
input and output rows, accumulated wall time, and cardinality estimate when the
logical and physical operators can be matched. The query header gives elapsed
time. Parallel workers accumulate wall time simultaneously. A dash indicates
that the corresponding CPU or wait measurement was unavailable.

`EXPLAIN ANALYZE VERBOSE` adds full estimate provenance, certified bounds,
scan timing samples, and join search details. An executed-scan reference maps a
component and leaf in that search to the numbered scan in the tree when the
underlying relation identifies one scan.

Local scan nodes in analyzed text and `--profile` JSON report sampled thread CPU
and elapsed time for the same source-read intervals. The scan pauses both clocks
while a batch goes to a downstream operator. Sampling rotates across morsels and
selects about one in 32 intervals. Divide `sampled_source_cpu_ms` by
`sampled_source_wall_ms` to estimate the CPU fraction of the sampled work.
`cpu_samples` and `read_intervals` in JSON give the coverage. The CPU field is
null when no selected interval has a working thread CPU clock.

`claim_ms` sums time spent acquiring work from the scan dispatcher or cursor.
A deferred source can parse input in its cursor, so this duration can overlap
the existing scan wall time. Distributed worker profiles carry operator metrics
without the local `scan_timing` block.

CSV, TSV, JSON, line, and `--profile` runs emit `ETL Sink Commit` on `stderr`. Set `NO_COLOR=1` to disable ANSI color.

| Exit Code | Meaning |
| --- | --- |
| `0` | Success, `--help`/`--version`, or broken pipe when piped (e.g. `head`) |
| `1` | SQL, auth, config, or transport error (`stderr`) |
| `2` | CLI argument parse error |
| `130` | Non-interactive `SIGINT` / `Ctrl-C` |

## Interactive REPL

Prompts show `goose (local:.../...)> ` or `goose (remote:.../...)> ` with `   ..> ` multiline continuation, a one-line greeting with mounted catalogs, help and exit instructions, and query progress on an interactive stderr after two seconds. A pipe on stdout can consume the results. For joins and other multi-scan plans, the percentage uses a fixed total when the catalog already knows the storage bytes for every projected input and static filter. Runtime pruning can skip some of those planned bytes. When the total is unavailable at planning time, the percentage uses the ranges reported by the executing scans once their inventories are complete. For Parquet and Iceberg, the weights use the compressed chunks of the selected columns. A query can keep running joins or aggregates after its scan finishes. When the input size is unknown, the line shows the decoded bytes read so far. Rows/s and MB/s use decoded scan output over the last second. The `scan` label gives the percentage of planned scan bytes completed. On a color terminal the `cpu` dot display shows the last eight seconds of this query’s executor CPU usage. Each column covers half a second. The newest column is on the right. Full height represents the configured worker capacity. For example, `cpu 3.2/8` means the query used an average of 3.2 cores in the latest measured half-second. CPU sampling continues during joins and aggregation. In distributed execution the reading covers worker executors. Coordinator work is outside this measurement. A worker that finishes early retains its CPU total and capacity until the job ends. A failed poll leaves a gap. When a worker counter restarts, its contribution resumes once it passes the previous total. After the last planned byte, `finishing` stays visible while the query runs. Use `.set color off` or set `NO_COLOR=1` for a plain progress line without animation. While a query runs, the stage number can advance as execution discovers new stages. The summary includes the final stage count. The successful query summary shows elapsed time, decoded scan volume and average scan speed. When available, it includes average executor CPU in cores. On narrower terminals secondary fields disappear so the line fits. A join with an empty build side can skip its probe scan, so the last running update may still show a partial percentage or only the byte count. Cancellation clears the line. Enter [Workspace DSL](/reference/workspace-dsl) statements inline or switch endpoints with `.connect <target> [--token <tok> | --token-file <path>]`.

| Group | Command | Aliases | Behavior |
| --- | --- | --- | --- |
| **General** | `.help [command]` | `help` | Grouped command help and sample recipes |
| **Catalog** | `.tables [pattern]` | `\dt` | List tables (`*`/`%`/`?` wildcards or substring) |
| **Catalog** | `.databases` | `\l` | Run `SHOW DATABASES` |
| **Catalog** | `.schema [table]` | `\d` | List tables or run `DESCRIBE <table>` |
| **Catalog** | `.describe <table>` | — | Run `DESCRIBE <table>` |
| **Catalog** | `.summarize <table>` | — | Run `SUMMARIZE <table>` |
| **Session settings** | `.settings [key]` | — | Show effective SQL session settings and sources. Use `set key = value;` or `unset key;` for subsequent submissions. |
| **Workspace** | `.workspace [show\|init [path]\|load <file>\|reset]` | — | Inspect redacted workspace, scaffold `Goosefile`, load file, or reset overrides |
| **Display** | `.mode [format]` | `.format` | Show or set output mode |
| **Display** | `.maxrows [N\|off]` | — | Row cap in human modes (`40` TTY, unlimited piped) |
| **Display** | `.width [cols\|auto]` | — | Override output width |
| **Display** | `.nullvalue [text]` | — | Override `NULL` string (default `"NULL"` human, `""` CSV/TSV) |
| **Display** | `.headers [on\|off]` | — | Toggle column headers |
| **Display** | `.timer [on\|off]` | `\timing` | Toggle `Time: <ms> ms` line |
| **Display** | `.profile [on\|off\|--export FILE]` | — | Toggle operator profile |
| **Display** | `.explain [on\|off]` | — | Toggle plan output |
| **Display** | `.echo [on\|off]` | — | Echo SQL before execution |
| **Session** | `.connect <target> [--token <tok> \| --token-file <path>]` | — | Switch live between `:memory:`, local `.goose`/dir, or HTTP(S) coordinator |
| **Session** | `.output [path\|stdout]` | — | Redirect query output |
| **Session** | `.once <path>` | — | Redirect next statement only |
| **Session** | `.read <path>` | `\i` | Execute SQL file |
| **Session** | `.history [N\|clear]` | — | Print last `20` (or `N`) entries or clear history |
| **Session** | `.cd [path]` | — | Change working directory |
| **Session** | `.clear` | `clear` | Clear terminal screen |
| **Session** | `.quit` | `.exit`, `\q`, `quit`, `exit` | Exit REPL |

Type `?`, `help`, `\?` or `.help` on its own line for commands and sample queries. Change session preferences with `.set key value`, for example `.set edit_mode vi`, `.set history_hints off`, `.set history_file ./session.history`, `.set history_size 500`, `.set color off`, `.set format csv` or `.set timing on`. A nonempty `NO_COLOR` disables colors. These changes last until the session exits.

History saves to `$GOOSE_HISTORY` (default `~/.goose_history`, `2,000` entries, mode `0600`) and skips leading-space lines, `secret ...` blocks, URIs with userinfo/`?`/`#`, and credential keywords (`PASSWORD`, `ACCESS_KEY`, `SECRET_KEY`, `KEY_ID`, `CLIENT_SECRET`, `SAS_TOKEN`, `SESSION_TOKEN`, `REFRESH_TOKEN`, `API_KEY`, `PRIVATE_KEY`, `BEARER`, `AUTHORIZATION`, `X-AMZ-SIGNATURE`, `X-AMZ-CREDENTIAL`, `X-GOOG-SIGNATURE`).

### Following a distributed job in the execution log

`goose serve` and `goose worker` write one JSON object per execution event to
stderr through logforth. The startup banner also appears on stderr. To save only
execution events from a captured log, run:

```sh
jq -Rc 'fromjson? | select(.event != null)' coordinator.stderr > coordinator.jsonl
```

At startup, check the service version, thread count, memory limit, file descriptor
limits and available bytes on the configured scratch filesystem. Worker startup
includes the shared worker pool, shuffle pool and default per-stage limit in bytes.
A coordinator reports its requested remote stage limit. A null budget indicates
an unbounded or inapplicable limit. A job can request a smaller stage limit. For a job,
follow these records in order:

1. Find its `scheduling_decision` by `job_id`. The candidates list identifies
   the selected workers. Pool admission also records requested and granted
   widths, leased slots and workers excluded from consideration.
2. If a worker is missing, match its registration generation to `worker_offline`
   or `worker_probe_failed`. A missed heartbeat and a failed transport probe
   have distinct reasons. A worker reports unsuccessful heartbeats and whether
   it will re-register. Match a worker's `registration_failed` to the coordinator
   warning using the worker ID and HTTP status to find the probe error code and errno. Healthy heartbeats do not produce a record per interval.
3. Follow `execution_started.execution_id` from the coordinator to the worker.
   Each `fragment_dispatch` identifies the stage, logical fragment, destination
   RPC address and replay flag. The worker records the start and terminal outcome.
   Fields unavailable at an event are JSON null. Worker-local events use
   `execution_id` to join back to the coordinator's public job ID.
4. On success, inspect rows out, operator output bytes, scanned bytes, elapsed
   microseconds, spilled bytes and peak memory. On Linux the FD peak is a
   process-wide sample taken at fragment boundaries and approximately every
   100 ms during execution. Concurrent fragments share the process count and a
   shorter spike can fall between samples. When the Linux procfs directory size
   is zero, the sampler counts entries in `/proc/self/fd` and excludes the
   descriptor it opened for the count. Unsupported measurements are null.
5. On failure, match the error code and available OS errno to a resource event.
   File categories distinguish retained exchange frames, receiver batches,
   operator spill and data files. Transport probe errors identify sockets.
   Recovery records identify a fragment replay or a job retry.

The default filter is `warn,goose_execution=info`. Set
`RUST_LOG=warn,goose_execution=off` on the coordinator and every worker for
a logging-disabled comparison. Execution events omit SQL, credentials, request
bodies and row data.
