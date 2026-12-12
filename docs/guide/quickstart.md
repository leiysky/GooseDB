# Quickstart

Query local Parquet, JSONL, CSV, and Iceberg files, persist `.goose` working sets, or embed in Python.

## 1. Install or Build

Install the zero-dependency Python package (`dependencies = []`, Python 3.10+) and run a built-in query immediately:

```sh
pip install pygoose
python3 -c 'import pygoose; pygoose.sql("CALL tpch(6)").show()'
```

Prebuilt `goose` executables require zero runtime dependencies. To build the `goose` CLI or 11-symbol Arrow C/Python library (`goose.h`) from source, clone the repository (Rust 1.98+) and add `target/release` to your `PATH`:

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
cargo build --locked --release -p goose-cli
cargo build --locked --release -p goose-dataframe
export PATH="$PWD/target/release:$PATH"   # add to your shell profile to persist
goose --version
```

## 2. Query Local Files, Stdin & Samples

```sh
goose "SELECT COUNT(*) FROM read_parquet('./events/*.parquet')"
goose "SELECT payload ->> 'service' AS svc, COUNT(*) FROM read_json('./logs/*.jsonl') GROUP BY 1"
goose "DESCRIBE './events/*.parquet'"
goose "SELECT COUNT(*) FROM 'events'"
printf 'id,amount\n1,125\n2,340\n' | goose sql -c "SELECT * FROM read_csv('-')" --format jsonl

# Zero-file queries over the built-in read-only sample catalog (tpch, telemetry, market; sf = 0.01)
goose "CALL tpch(6)"
goose "SELECT * FROM sample.market.trades LIMIT 5"
goose "CALL sample_query('telemetry', 1)"
goose "SHOW CATALOGS"
goose "SELECT dataset, query_nr, title FROM sample_queries('market')"
```

Unquoted names (`FROM events`) resolve catalog tables only; use single-quoted paths (`'events'`, `'./events/*.parquet'`) or `read_*()` to scan files explicitly.

## 3. Persist a `.goose` Database

Passing a `.goose` file opens or creates it as the active database:

```sh
goose app.goose -c "CREATE TABLE daily_events AS SELECT id, NOW() AS ts FROM range(1000) AS t(id)"
goose app.goose "SELECT COUNT(*) AS n, MIN(id) AS first_id, MAX(id) AS last_id FROM daily_events"
goose demo.goose -c "CALL dbgen(sf = 0.01)"
goose demo.goose "SHOW TABLES"
goose demo.goose "OPTIMIZE DATABASE"
goose "COPY (SELECT * FROM './raw/*.csv' WHERE amount > 100) TO './out.goose' (TABLE 'orders', PROFILE 'compact_archive')"
```

## 4. `Goosefile` & Interactive REPL

Run `goose` for command help. To start an interactive session, run `goose sql` in a terminal. Local SQL discovers the `Goosefile` in the current directory and resolves relative mounts from that file's directory.

```sh
goose sql --init-workspace
goose sql
```

```sql
goose (local:memory/default)> SHOW TABLES FROM sample.tpch;
goose (local:memory/default)> CALL tpch(6);
goose (local:memory/default)> .workspace show
goose (local:memory/default)> .timer on
goose (local:memory/default)> .quit
```

## 5. Local Python

Install the zero-dependency Python package (`dependencies = []`, Python 3.10+):

```python
import pygoose

with pygoose.connect("app.goose") as db:
    db.sql("SELECT COUNT(*) AS n FROM daily_events").show()
```

Pass `workspace="config/Goosefile"` to share project mounts, or stream results zero-copy into `pyarrow.RecordBatchReader.from_stream(result)` and `polars.from_arrow(result)`. See [Python](/guide/embed/python).

## 6. Coordinator & Web Console

```sh
goose serve --http 127.0.0.1:8080
goose serve --http 0.0.0.0:8080 --dev-token   # non-loopback requires auth or --dev-token
```

Open `http://127.0.0.1:8080/` for the Web Console, or connect via `goose --endpoint http://127.0.0.1:8080 "CALL tpch(6)"`, `pygoose.connect("http://127.0.0.1:8080")`, or the TypeScript and Go SDKs.

[Workspace DSL (`Goosefile`)](/reference/workspace-dsl) · [CLI & REPL](/guide/cli-and-repl) · [Sample Datasets](/guide/sample-datasets) · [Python](/guide/embed/python) · [C ABI & Rust](/guide/embed/c-abi-and-rust) · [TypeScript & Go Clients](/guide/embed/sdks)
