# GooseDB

GooseDB is an analytical SQL engine built from scratch in Rust. It runs inside an application process or as a cluster of coordinators and workers. Local and distributed queries use the same operators and SQL semantics.

- Use `goose sql` to query files or connect to a coordinator, `goose serve` to start a coordinator and `goose worker` to join one. Open the self-contained `profile.html` written by `goose profile --out DIR` to inspect the operator tree, timeline, waits and sampled CPU stacks offline. Regenerate it with `goose profile export DIR --out report.html`. Use `--no-sql` to omit the statement and plan arguments when sharing a report. A `.svg` export is a static preview.
- The Python package runs queries in process, declares `dependencies = []`, and exposes results through the Apache Arrow C Stream interface.
- The engine reads Parquet, JSONL, CSV and Iceberg on local disk or object storage. Native tables can be stored in a `.goose` file.
- Workers exchange partitions directly over TCP by default. Credits bound the number of bytes in flight. Jobs can also exchange partitions through object storage.
- A query can have a memory limit, a scan-byte budget and a deadline. Operators can spill to a scratch directory under memory pressure. A `Goosefile` associates storage credentials with individual mounts.

GooseDB is pre-1.0. Its native format and wire protocol are at version 1 and may change before release.

## Quick Start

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

For embedded queries, pass a result to `pyarrow.RecordBatchReader.from_stream(result)` or `polars.from_arrow(result)`. To run SQL on a cluster, open a remote session with `pygoose.connect("https://goose.example.com", token=...)` and call `db.sql(...)`. [Python Package](python/README.md) · [Python Guide](docs/guide/embed/python.md)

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
