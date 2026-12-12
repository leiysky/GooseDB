---
title: CLI & Interactive REPL
description: Everyday workflow with the goose CLI — subcommands, SQL shorthands, interactive REPL dot-commands, output modes, workspace validation, and remote background jobs.
---

# CLI & Interactive REPL

The single `goose` binary runs local in-process SQL, connects to remote coordinators, validates `Goosefile` workspaces, profiles queries, and hosts stateless coordinator and worker nodes. Build `goose` from source with Rust `1.98.0+` (see [Installation & Platforms](/guide/installation)).

## Subcommands & Shorthands

| Subcommand | Purpose |
| --- | --- |
| `goose sql` | Run SQL non-interactively or open an interactive local or remote REPL |
| `goose serve` | Start a stateless HTTP coordinator exposing `/api/v1/*`, `/metrics`, and the Web Console |
| `goose worker` | Join a coordinator as a stateless direct-TCP execution worker |
| `goose profile` | Capture thread timelines, operator metrics, and CPU stack samples in an offline HTML report |
| `goose workspace` | Validate (`check`), inspect (`plan`), and format (`fmt`) a `Goosefile` offline |
| `goose job` | List (`ls`), inspect (`show`), wait for (`wait`), fetch (`result`), or cancel (`cancel`) remote jobs |
| `goose config show` | Print effective client settings and their TOML, environment, or flag sources |

When the first argument is not a subcommand, `goose` defaults to `goose sql`:

```sh
goose "SELECT o_orderstatus, COUNT(*) FROM './orders.parquet' GROUP BY 1"
goose sql -f report.sql --format markdown
printf 'id,amount\n1,125\n2,340\n' | goose sql -c "SELECT * FROM read_csv('-')" --format jsonl
goose --endpoint http://127.0.0.1:8080 --token goose-dev-token "CALL tpch(6)"
```

Local `goose sql` auto-discovers `./Goosefile` (then `~/.config/goose/workspace.goose`) unless `--no-workspace` is passed. Remote runs (`--endpoint` or `GOOSE_ENDPOINT`) skip auto-discovery and send `-w` / `GOOSE_WORKSPACE` as a job overlay.

When syntax or type errors occur, `goose` prints the offending SQL line on `stderr` with 1-based column underlines while redacting statements that contain credentials.

## Output Formats & Exit Codes

Select an output mode with `--format <MODE>` (default `box` on a TTY, `table` when piped):

- **Human & docs**: `box` (Unicode grid with column types), `table` (ASCII grid), `markdown` (GitHub pipe table), `line` (`column = value` blocks).
- **Machine & ETL**: `jsonl` (`ndjson`), `json` (envelope with `rows`, `columns`, `wall_ms`, and optional `profile`), `csv`, `tsv`.

`goose` exits with `0` on success (including broken pipes such as `| head`), `1` on SQL/auth/transport errors, `2` on CLI flag parse errors, and `130` on `Ctrl-C`.

## Interactive REPL

Run `goose sql` in a terminal to open the interactive REPL with multiline editing, live scan/CPU progress bars after two seconds, and credential-scrubbed history (`~/.goose_history`, mode `0600`):

```sql
goose (local:memory/default)> SHOW CATALOGS;
goose (local:memory/default)> .tables
goose (local:memory/default)> .timer on
goose (local:memory/default)> .mode markdown
goose (local:memory/default)> SELECT * FROM sample.tpch.region;
goose (local:memory/default)> .connect http://127.0.0.1:8080 --token goose-dev-token
goose (remote:http://127.0.0.1:8080)> .quit
```

| Dot-Command | Aliases | Action |
| --- | --- | --- |
| `.help [cmd]` | `help`, `\?` | Show grouped REPL commands and sample queries |
| `.tables [pattern]` / `.databases` | `\dt` / `\l` | List tables (with `*`/`%` wildcards) or mounted catalogs |
| `.schema [table]` / `.summarize <table>` | `\d` | Run `DESCRIBE` or `SUMMARIZE` on a table |
| `.workspace [show\|init\|load <file>\|reset]` | — | Inspect redacted workspace, scaffold a `Goosefile`, or reload mounts |
| `.settings [key]` | — | Inspect SQL session settings (`set key = val;` / `unset key;`) |
| `.mode <fmt>` / `.maxrows <N\|off>` / `.timer [on\|off]` | `.format` / `\timing` | Switch output format, TTY row cap (default `40`), or elapsed timing |
| `.explain [on\|off]` / `.profile [on\|off\|--export FILE]` | — | Toggle query plans or export per-query HTML operator profiles |
| `.connect <target>` | — | Switch live between `:memory:`, a local `.goose`/directory, or an HTTP(S) coordinator |
| `.read <path>` / `.output [path\|stdout]` / `.once <path>` | `\i` | Execute a SQL script or redirect results to a file |
| `.quit` | `.exit`, `\q` | Exit the REPL |

## Workspace Validation & Remote Background Jobs

Validate and format a `Goosefile` in CI before deploying:

```sh
goose workspace check
goose workspace check ./Goosefile --posture remote --format json
goose workspace plan --format json
goose workspace fmt --write
```

Submit long-running statements to a coordinator without holding the terminal open using `--detach` and `goose job`:

```sh
export GOOSE_ENDPOINT=http://127.0.0.1:8080 GOOSE_TOKEN=goose-dev-token
id=$(goose sql --detach "CALL tpch(1)")
goose job wait "$id"
goose job result "$id" --format jsonl > result.jsonl
```

## Resource Flags, `--cache-dir` Scopes & Config Files

Pass `--threads`, `--memory-limit`, `--scratch-dir`, and `--cache-dir` on any local command. When `--cache-dir <DIR>` (or `--scratch-dir`) is enabled, GooseDB isolates cache files inside `<DIR>/<scope>` — defaulting to `<DIR>/sql` for `goose sql`, `<DIR>/coordinator` for `goose serve`, and `<DIR>/workers/<blake3>` for `goose worker` — so co-located processes never contend on cache locks.

Client defaults can also live in `~/.config/goose/config.toml` or `./goose.toml` (inspect effective values with `goose config show`).

- Full subcommand flag and TOML reference: [CLI Subcommands, Flags & TOML](/reference/cli)
- Memory limits, object caching, and disk spill: [Memory Budgets, Cache & Spill](/guide/caching-and-spill)
- `EXPLAIN ANALYZE`, `goose profile`, and flow traces: [Profiling & Observability](/guide/profiling)
- Coordinator and worker JSON stderr logs: [Operations Runbook](/guide/cluster/operations-runbook)
