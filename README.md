# GooseDB

GooseDB is an analytical SQL engine written in Rust. Query Parquet and Iceberg directly from Python or the command line. When the data lives in another region, send the SQL to a coordinator there and bring back only the rows you need.

[Quickstart](docs/guide/quickstart.md) · [From local to cluster](docs/guide/local-to-cluster.md) · [中文指南](docs/zh/guide/local-to-cluster.md) · [Build from source](#build-from-source)

## Quick Start

With Python 3.10+ and a [supported platform wheel](docs/guide/installation.md), run a query in your own process. The wheel bundles the engine. The sample data needs no download.

If you already have a virtual environment active, skip the first two lines.

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install pygoose
```

```python
import pygoose

query = "SELECT r_name FROM sample.tpch.region ORDER BY r_name"
pygoose.sql(query).show()
```

You should see five regions, from `AFRICA` to `MIDDLE EAST`. To query your own files, try `SELECT count(*) FROM './events/*.parquet'`.

## From Laptop to Cluster

To run the same query in a separate process, [build the CLI](#build-from-source) and start a coordinator in its own terminal.

```sh
goose serve --http 127.0.0.1:8080
```

The coordinator can answer this query on its own. Open the printed Console address or connect from another process.

```python
import pygoose

query = "SELECT r_name FROM sample.tpch.region ORDER BY r_name"
with pygoose.connect("http://127.0.0.1:8080") as db:
    db.sql(query).show()
```

For a background query, save the job ID and fetch the result while the coordinator still holds it. Run these commands in a second terminal with `goose` on your path.

```sh
goose sql --endpoint http://127.0.0.1:8080 "SHOW CATALOGS"
job_id=$(goose sql --endpoint http://127.0.0.1:8080 --detach 'SELECT 42 AS n')
goose job --endpoint http://127.0.0.1:8080 result "$job_id" --format jsonl
```

Press Ctrl+C in the server terminal to stop it. For a shared service, configure [authentication and shared storage](docs/guide/cluster/security-and-deployment.md) near the data. Client files stay on the client.

### Keep one embedded connection

The current source tree also lets you choose where a read runs by catalog. In the client `Goosefile`, `mount prod remote "sg"` sends reads of `prod` to the named connection `sg`. The coordinator supplies its own `prod` catalog. Other local reads stay in your process.

[Try the two-terminal walkthrough](docs/guide/local-to-cluster.md) to check placement, quit Python after submission, fetch two rows in a new process and count the full result remotely. Use the CLI, Python bindings and native library from the same checkout for this example.

Use `goose config sizes` to see what fits on this host. Run `goose --size XS "SELECT 42"` or use `pygoose.connect(size="XS")` with a matching CLI to start a [temporary local Flock](docs/guide/cluster/provisioning.md#run-a-local-flock). XS gives one node 4 execution threads and a 16 GiB memory limit. Increase the size for more capacity on that node. Set `max_nodes` in Python or `--max-nodes` on the CLI to allow additional nodes.

Reuse a named group with `pygoose.connect(flock="analytics")`, or [bind a catalog](docs/guide/cluster/provisioning.md#open-a-coordinator-on-demand) to keep local reads in your process. Retained results expire with the coordinator.

### See workers start and stop

Run this test from the repository root with Python 3.10+ and Rust 1.98+. It starts an isolated loopback coordinator and a temporary webhook. The script starts two worker processes for a large scan, verifies a second query reuses them, then stops both after idle drain.

```sh
cargo build --locked --bin goose
python3 scripts/verify-provisioning.py
```

Look for `pool_lease`, then `warm_lease` and finally `Pool returned to zero`. The test sets `--max-local-scan 4MiB` to require workers. By default the coordinator reports desired capacity and an operator or external controller starts and stops workers.

To try your own queries, [run a local controller or connect a worker provider](docs/guide/cluster/provisioning.md). The controller tracks starting instances and only releases its own workers after the coordinator confirms their leases have ended.

[Start a fixed pool](docs/guide/cluster/coordinator-and-workers.md) · [Verify worker use with Docker Compose](docs/guide/cluster/operations-runbook.md) · [Test scaling on local Kubernetes](docs/guide/cluster/provisioning.md#test-on-local-kubernetes) · [Deploy on Kubernetes](deploy/k8s/README.md)

## Python

Use a `.goose` file to keep tables across sessions. Pass parameters separately from SQL.

```python
import pygoose

with pygoose.connect("app.goose") as db:
    db.sql("SELECT r_name FROM sample.tpch.region WHERE r_regionkey < $k ORDER BY r_name", params={"k": 3}).show()
```

`pygoose` has no third-party Python runtime dependencies. If you have PyArrow or Polars installed, pass an embedded result to `pyarrow.RecordBatchReader.from_stream(result)` or `polars.from_arrow(result)` via the Arrow C Stream interface.

[Python package and source builds](python/README.md) · [Python guide](docs/guide/embed/python.md)

## CLI and local files

After [building the CLI](#build-from-source), run `goose` to see the available commands. Run `goose sql` in a terminal to open the REPL. Type `?` for help or `.quit` to exit.

For scripts, pass SQL as an argument or on standard input. Queries lasting over two seconds show the scan percentage and eight seconds of query CPU usage on an interactive color terminal. `--timing` writes elapsed time to stderr, so a pipe can consume the rows on stdout. `goose config show` lists the active client settings and their sources.

Run `goose serve` and open the printed Console address to write SQL in your browser. Press Ctrl+Enter (⌘+Enter on macOS) to run a statement. Scroll through the results or use **Export CSV** to download all rows.

```sh
printf 'SELECT 42 AS n;\n' | goose sql --format jsonl --timing
goose config show
```

Run the whole block together. It creates sample files in a temporary directory and saves the path in `demo_dir` for the next section.

```sh
demo_dir=$(mktemp -d)
(
set -e
cd "$demo_dir"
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
goose app.goose -c "CREATE TABLE daily_events AS SELECT * FROM read_parquet('./events/*.parquet')"
goose app.goose "SELECT COUNT(*) FROM daily_events"
goose app.goose "OPTIMIZE DATABASE"
)
```

Unquoted names (`FROM events`) resolve catalog tables. Single-quoted paths (`'events'`) or `read_*()` scan files explicitly. Find built-in samples in `information_schema.tables` under the `sample` catalog.

## Working Sets (`.goose`) & Workspaces (`Goosefile`)

In the same terminal, use the database and files from the previous step. The CLI discovers `./Goosefile` automatically and resolves paths relative to it. A workspace can also scope storage credentials to individual mounts.

```sh
cd "$demo_dir" && cat > Goosefile <<'EOF'
use work
mount work goose "./app.goose"
mount raw  directory "./events" { read_only = true }
EOF
goose workspace check
goose "SELECT * FROM work.daily_events"
goose "SELECT * FROM raw.part"
```

Both queries return `api`. Open that same workspace in Python with `pygoose.connect(workspace="Goosefile")`.

To use an existing Iceberg table, add `mount lake iceberg "./warehouse"` to your Goosefile. If you have a table at `./warehouse/events`, register it once and query it by name.

```sql
REGISTER TABLE lake.sales.events USING ICEBERG LOCATION './warehouse/events';
SELECT * FROM lake.sales.events LIMIT 10;
```

To create a table in the same warehouse, run `CREATE TABLE lake.sales.clicks (id BIGINT)` and `INSERT INTO lake.sales.clicks VALUES (42)`. A new CLI process with the same Goosefile can read the row by name.

Registration records the current metadata revision. To inspect a table directly by path, use `iceberg_scan('path/to/table')`.

Validate a local Goosefile with `goose workspace check`, inspect mounts and credential sources with `goose workspace plan`, and check formatting with `goose workspace fmt --check`. In the SQL REPL, `.settings` shows session values and their sources. [Workspace guide](docs/reference/workspace-dsl.md)

Run `goose sql --init-workspace` for a starter `Goosefile`, or pass `-w path/to/Goosefile`. [Quickstart](docs/guide/quickstart.md) · [CLI & REPL](docs/guide/cli-and-repl.md) · [Workspace DSL](docs/reference/workspace-dsl.md) · [DDL & DML](docs/reference/sql/dml-and-ddl.md)

## Execution and Testing

GooseDB is pre-1.0. Its native format and wire protocol are at version 1 and may change before release. Embedded and distributed queries share SQL semantics and operators.

Workers exchange partitions directly over TCP by default. Credits bound the bytes in flight. Jobs can also exchange partitions through object storage. Set memory limits, scan budgets and deadlines per query. Operators can spill to a scratch directory under memory pressure.

The Rust workspace contains the SQL binder, optimizer, vectorized execution engine, native file format, scheduler and exchange protocol.

- Use `EXPLAIN` to see the plan and `EXPLAIN ANALYZE` to see what happened during execution.
- Text fixtures check filter pushdown, join rewrites and properties of the generated plans. [Optimizer tests](tests/sqllogictest/rbo.slt)
- The SQL test suite runs queries locally, in parallel, with forced spill and over TCP. Differential tests compare values against a reference evaluator. [SQL test harness](crates/goose-test-utils/tests/sql_logic.rs)

Open `profile.html` from `goose profile --out DIR` to inspect operators, the timeline, waits and sampled CPU stacks offline. Regenerate it with `goose profile export DIR --out report.html`. Add `--no-sql` to omit SQL and plan arguments when sharing, or export a static `.svg` preview. [Profiling guide](docs/guide/profiling.md)

For performance work, track bytes read, exchange traffic, intermediate row counts and elapsed time. [Architecture](ARCHITECTURE.md) · [Contributing](CONTRIBUTING.md)

## Build From Source

From the repository root, use Rust 1.98 or newer. The path change applies to the current terminal.

```sh
cargo build --locked --release -p goose-cli
export PATH="$PWD/target/release:$PATH"
```

Run `cargo x bench --quick` for a short benchmark.

- **C & Rust embedding**: [C Header](crates/goose-dataframe/include/goose.h) (`cargo build --locked --release -p goose-dataframe`) · [C ABI & Rust Guide](docs/guide/embed/c-abi-and-rust.md)
- **HTTP SDKs**: [TypeScript SDK](sdks/typescript/README.md) · [Go SDK](sdks/go/README.md) · [HTTP SDK Guide](docs/guide/embed/sdks.md)
- **Project**: [Documentation Site](docs/) (`npm --prefix docs ci && npm --prefix docs run dev`) · [Architecture](ARCHITECTURE.md) · [Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md) · [Apache-2.0](LICENSE)
