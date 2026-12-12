<h1 align="center">
  <a href="https://goosedb.org/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="docs/public/brand/goosedb-lockup-dark.svg">
      <img src="docs/public/lockup-horizontal.svg" alt="GooseDB" width="380">
    </picture>
  </a>
</h1>

<p align="center">
  <strong>Run SQL on Parquet and Iceberg, from a Python process to a cluster.</strong>
</p>

<p align="center">
  <a href="https://github.com/GeeseLabs/GooseDB/actions/workflows/ci.yml"><img src="https://github.com/GeeseLabs/GooseDB/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI on main"></a>
  <a href="https://pypi.org/project/pygoose/"><img src="https://img.shields.io/pypi/v/pygoose?color=ff5c00" alt="pygoose on PyPI"></a>
  <a href="#build-from-source"><img src="https://img.shields.io/badge/Rust-1.98%2B-334155" alt="Rust 1.98 or newer"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/GeeseLabs/GooseDB" alt="Apache License 2.0"></a>
</p>

<p align="center">
  <a href="https://goosedb.org/guide/quickstart">Quickstart</a> ·
  <a href="https://goosedb.org/reference/">SQL reference</a> ·
  <a href="https://goosedb.org/benchmarks/flow?query=q9">Replay a query</a> ·
  <a href="https://goosedb.org/benchmarks/">Benchmarks</a> ·
  <a href="https://goosedb.org/blog/">Blog</a> ·
  <a href="https://goosedb.org/zh/">中文文档</a>
</p>

GooseDB is an analytical SQL engine written in Rust. Run it inside your application or distribute a query across workers using the same SQL and execution operators.

## Quick Start

With Python 3.10 or newer, query the built-in sample data without starting a server or downloading a dataset.

```sh
python -m pip install pygoose
```

```python
import pygoose

pygoose.sql("""
    SELECT side, count(*) AS trades
    FROM sample.market.trades
    GROUP BY side
    ORDER BY side
""").show()
```

| side | trades |
| --- | ---: |
| buy | 1,221 |
| sell | 1,279 |

For your own files, try `pygoose.sql("SELECT * FROM read_parquet('events/*.parquet') LIMIT 10").show()`. See [Python](#python) for persistent databases or [From Laptop to Cluster](#from-laptop-to-cluster) for remote execution.

## What you can do

- **Read files and tables.** Query Parquet, JSONL, CSV and Iceberg on local disk or object storage. Save a working set in a native `.goose` file.
- **Embed the engine.** The Python package has no third-party Python dependencies. It exposes results through the Apache Arrow C Stream interface.
- **Distribute a query.** Workers exchange partitions over TCP or through object storage. Credits bound bytes in flight.
- **Limit resources.** Set a memory limit, scan budget and deadline. Operators can spill to a scratch directory. A `Goosefile` scopes storage credentials to individual mounts.

GooseDB is pre-1.0. Its native format and wire protocol are at version 1 and may change before release.

## Command Line

After [building the CLI](#build-from-source), run `goose` to see the available commands. Run `goose sql` in a terminal to open the REPL. Type `?` for help or `.quit` to exit.

For scripts, pass SQL as an argument or on standard input. Queries lasting over two seconds show the scan percentage and eight seconds of query CPU usage on an interactive color terminal. `--timing` writes elapsed time to stderr, so a pipe can consume the rows on stdout. `goose config show` lists the active client settings and their sources.

Run `goose serve` and open the printed Console address to write SQL in your browser. Press Ctrl+Enter (⌘+Enter on macOS) to run a statement. Scroll through the results or use **Export CSV** to download all rows.

```sh
printf 'SELECT 42 AS n;\n' | goose sql --format jsonl --timing
goose config show
```

To query local files, start in an empty directory.

```sh
project_dir=$(mktemp -d) && cd "$project_dir"
mkdir events logs
printf '%s\n' '{"payload":{"service":"api"}}' > logs/app.jsonl
printf '%s\n' service api > services.csv
goose "COPY (SELECT 'api' AS service) TO './events/part.parquet' (FORMAT PARQUET)"
goose "SELECT COUNT(*) FROM read_parquet('./events/*.parquet')"
goose "SELECT payload ->> 'service' AS svc, COUNT(*) FROM read_json('./logs/*.jsonl') GROUP BY 1"
goose "SELECT e.service, COUNT(*) AS rows FROM read_parquet('./events/*.parquet') e
       JOIN read_csv('./services.csv') s ON e.service = s.service GROUP BY 1"
goose "DESCRIBE './events/*.parquet'"
goose "CREATE ICEBERG TABLE service_counts LOCATION './ice' AS SELECT service FROM 'events'"
goose "SELECT service FROM './ice'"
goose "CALL tpch(6)"
goose "SHOW CATALOGS"
```

Unquoted names (`FROM events`) resolve catalog tables only; single-quoted paths (`'events'`) or `read_*()` scan files explicitly. Built-in `sample` datasets are listed in `information_schema.tables` under the `sample` catalog.

## Python

With Python 3.10 or newer, build the engine and install the package from the repository root.

```sh
cargo build --release --locked -p goose-dataframe
uv pip install ./python   # from PyPI: uv pip install pygoose
```

```python
import pygoose

with pygoose.connect("app.goose") as db:
    db.sql("SELECT r_name FROM sample.tpch.region WHERE r_regionkey < $k ORDER BY r_name", params={"k": 3}).show()

with pygoose.connect(workspace="Goosefile") as db:
    db.sql("SHOW TABLES").show()
```

To consume an Arrow stream, pass the query result to the adapter you use.

```python
reader = pyarrow.RecordBatchReader.from_stream(result)
# or
frame = polars.from_arrow(result)
```

To run SQL on a cluster, supply your coordinator URL and token.

```python
with pygoose.connect(url, token=token) as db:
    db.sql("SHOW CATALOGS").show()
```

[Python Package](python/README.md) · [Python Guide](docs/guide/embed/python.md)

## From Laptop to Cluster

```sh
# Run each command in a separate terminal. For cross-host deployments, configure authentication and shared storage.
goose serve app.goose --http 127.0.0.1:8080
goose worker --join http://127.0.0.1:8080
goose sql --endpoint http://127.0.0.1:8080 "SHOW CATALOGS"

# Or a 1-coordinator + 2-worker Docker Compose cluster with the embedded Web Console
docker compose -f deploy/compose.yaml up --build
```

Use `goose sql --detach` to submit one statement and close the client while the coordinator runs it. The command prints the job ID. Run these commands in a client terminal with the coordinator running.

```sh
export GOOSE_ENDPOINT=http://127.0.0.1:8080
job_id=$(goose sql --detach 'SELECT 42 AS n')
goose job result "$job_id" --format jsonl
```

[Coordinator & Workers](docs/guide/cluster/coordinator-and-workers.md) · [Security & Deployment](docs/guide/cluster/security-and-deployment.md) · [Operations Runbook](docs/guide/cluster/operations-runbook.md) · [Kubernetes](deploy/k8s/README.md)

## Working Sets (`.goose`) & Workspaces (`Goosefile`)

```sh
goose app.goose -c "CREATE TABLE daily_events AS SELECT * FROM read_parquet('./events/*.parquet')"
goose app.goose "SELECT COUNT(*) FROM daily_events"
goose app.goose "OPTIMIZE DATABASE"
```

Save mounts, catalogs and scoped credentials in `./Goosefile` (loaded automatically, paths relative to the file):

```hcl
use work
mount work goose "./app.goose"
mount raw  directory "./events" { read_only = true }
```

Mount an Iceberg warehouse in the Goosefile with `mount lake iceberg "./warehouse"`. Register an existing table once, then query it by name:

```sql
REGISTER TABLE lake.sales.events USING ICEBERG LOCATION './warehouse/events';
SELECT * FROM lake.sales.events LIMIT 10;
```

To create a table in the same warehouse, run `CREATE TABLE lake.sales.clicks (id BIGINT)` and `INSERT INTO lake.sales.clicks VALUES (42)`. A new CLI process with the same Goosefile can read the row by name.

Registration records the current metadata revision. To inspect a table directly by path, use `iceberg_scan('path/to/table')`.

Validate a local Goosefile with `goose workspace check`, inspect mounts and credential sources with `goose workspace plan`, and check formatting with `goose workspace fmt --check`. In the SQL REPL, `.settings` shows session values and their sources. [Workspace guide](docs/reference/workspace-dsl.md)

Run `goose sql --init-workspace` for a starter `Goosefile`, or pass `-w path/to/Goosefile`. [Quickstart](docs/guide/quickstart.md) · [CLI & REPL](docs/guide/cli-and-repl.md) · [Workspace DSL](docs/reference/workspace-dsl.md) · [DDL & DML](docs/reference/sql/dml-and-ddl.md)

## Execution and Testing

Run `goose profile --out DIR` and open the self-contained `profile.html` to inspect the operator tree, timeline, waits and sampled CPU stacks offline. Regenerate it with `goose profile export DIR --out report.html`. Use `--no-sql` to omit the statement and plan arguments when sharing a report. An SVG export is a static preview.

The Rust workspace contains the SQL binder, optimizer, vectorized execution engine, native file format, scheduler and exchange protocol.

- Use `EXPLAIN` to see the plan and `EXPLAIN ANALYZE` to see what happened during execution.
- Text fixtures check filter pushdown, join rewrites and properties of the generated plans. [Optimizer tests](tests/sqllogictest/rbo.slt)
- The SQL test suite runs queries locally, in parallel, with forced spill and over TCP. Differential tests compare values against a reference evaluator. [SQL test harness](crates/goose-test-utils/tests/sql_logic.rs)

For performance work, track bytes read, exchange traffic, intermediate row counts and elapsed time. [Architecture](ARCHITECTURE.md) · [Contributing](CONTRIBUTING.md)

## Build From Source

```sh
# Rust 1.98+
cargo build --locked --release -p goose-cli
export PATH="$PWD/target/release:$PATH"
cargo x bench --quick
```

- **C & Rust embedding**: [C Header](crates/goose-dataframe/include/goose.h) (`cargo build --locked --release -p goose-dataframe`) · [C ABI & Rust Guide](docs/guide/embed/c-abi-and-rust.md)
- **HTTP SDKs**: [TypeScript SDK](sdks/typescript/README.md) · [Go SDK](sdks/go/README.md) · [HTTP SDK Guide](docs/guide/embed/sdks.md)
- **Project**: [Documentation Site](docs/) (`npm --prefix docs ci && npm --prefix docs run dev`) · [Architecture](ARCHITECTURE.md) · [Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md) · [Apache-2.0](LICENSE)
