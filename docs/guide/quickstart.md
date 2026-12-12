---
title: Quickstart
description: Run analytical SQL over built-in sample datasets, local Parquet files, Apache Iceberg tables, and a stateless Docker Compose cluster with pygoose and the goose CLI.
---

# Quickstart

Run analytical SQL over built-in datasets, local Parquet files, and Apache Iceberg v3 tables in seconds. Every snippet below runs cleanly from a brand-new empty directory.

## 1. Python (`pygoose` — Zero Rust Toolchain Needed)

Install the prebuilt zero-dependency wheel from PyPI (Python `3.10+` on Linux `x86_64`/`aarch64` and macOS `14+` Apple silicon):

```sh
pip install pygoose
```

### Query Built-in Samples, Local Parquet, and Apache Iceberg

Create an empty directory and run this self-contained script to query built-in datasets, write and scan a Parquet file, and materialize a local Apache Iceberg v3 table:

```python
import pygoose

# 1. Run TPC-H Q6 immediately against the built-in read-only sample catalog
pygoose.sql("CALL tpch(6)").show()

with pygoose.connect() as db:
    # Query built-in market trades joined with instruments (zero files on disk)
    db.sql(
        """
        SELECT i.symbol, t.side, COUNT(*) AS fills
        FROM sample.market.trades AS t
        JOIN sample.market.instruments AS i USING (instrument_id)
        GROUP BY 1, 2
        ORDER BY fills DESC, i.symbol
        LIMIT 5
        """
    ).show()

    # 2. Export sample orders to local Parquet and query the file directly
    db.sql("COPY (SELECT * FROM sample.tpch.orders) TO './orders.parquet'")
    db.sql(
        """
        SELECT o_orderstatus, COUNT(*) AS orders, SUM(o_totalprice) AS revenue
        FROM './orders.parquet'
        GROUP BY 1
        ORDER BY 1
        """
    ).show()

    # 3. Create a local Apache Iceberg v3 table and scan it
    db.sql(
        """
        CREATE TABLE orders_iceberg
        USING ICEBERG LOCATION './orders_iceberg'
        AS SELECT * FROM './orders.parquet'
        """
    )
    db.sql(
        """
        SELECT o_orderpriority, COUNT(*) AS orders
        FROM read_iceberg('./orders_iceberg')
        GROUP BY 1
        ORDER BY 1
        """
    ).show()
```

### Export Zero-Copy to `pyarrow` and Polars

`QueryResult` implements the Apache Arrow PyCapsule C Stream protocol (`__arrow_c_stream__`). Pass results directly to `pyarrow` or Polars when installed:

```python
import pygoose

arrow_table = pygoose.sql(
    "SELECT l_returnflag, COUNT(*) AS items FROM sample.tpch.lineitem GROUP BY 1 ORDER BY 1"
).to_arrow()
print(arrow_table)

polars_df = pygoose.sql(
    "SELECT instrument_id, symbol, venue FROM sample.market.instruments LIMIT 5"
).to_polars()
print(polars_df)
```

## 2. `goose` CLI Workflow

Build the `goose` binary from source with Rust `1.98.0+` (see [Installation & Platforms](/guide/installation)) and run the same Parquet and Iceberg workflow from a fresh directory:

```sh
mkdir goose-demo && cd goose-demo

# 1. Query built-in sample catalogs and piped CSV on stdin
goose "CALL tpch(6)"
printf 'id,amount\n1,125\n2,340\n' | goose sql -c "SELECT * FROM read_csv('-')" --format jsonl

# 2. Materialize and query a local Parquet file
goose "COPY (SELECT * FROM sample.tpch.orders) TO './orders.parquet'"
goose "DESCRIBE './orders.parquet'"
goose "SELECT o_orderstatus, COUNT(*) AS orders FROM './orders.parquet' GROUP BY 1 ORDER BY 1"

# 3. Materialize and query a local Apache Iceberg v3 table
goose "CREATE TABLE cli_orders USING ICEBERG LOCATION './cli_orders_iceberg' AS SELECT * FROM './orders.parquet'"
goose "SELECT o_orderpriority, COUNT(*) AS orders FROM read_iceberg('./cli_orders_iceberg') GROUP BY 1 ORDER BY 1"
```

Unquoted names (`FROM orders`) resolve mounted catalog tables; wrap file paths or globs in single quotes (`'./orders.parquet'`) or call `read_parquet` and `read_iceberg`.

Start the interactive REPL with `goose sql`:

```sql
goose (local:memory/default)> SHOW TABLES FROM sample.tpch;
goose (local:memory/default)> .timer on
goose (local:memory/default)> CALL tpch(6);
goose (local:memory/default)> .quit
```

## 3. Scale the Same SQL to a Stateless Cluster

From a GooseDB repository checkout, start a 1-coordinator + 2-worker Docker Compose cluster exposing HTTP API and the embedded Web Console on port `8080`:

```sh
docker compose -f deploy/compose.yaml up --build -d
```

Open `http://127.0.0.1:8080` (default local token: `goose-dev-token`), or run the exact same SQL remotely from `pygoose` and `goose`:

```python
import pygoose

with pygoose.connect("http://127.0.0.1:8080", token="goose-dev-token") as cluster:
    cluster.sql("CALL tpch(6)").show()
```

```sh
goose --endpoint http://127.0.0.1:8080 --token goose-dev-token "CALL tpch(6)"
```

## Next Steps

- [Installation & Platforms](/guide/installation) — Pre-release wheel matrix, source builds, C11 headers, and SDK setup.
- [Parquet, Iceberg & Cloud Storage](/guide/data-sources) — Query S3, R2, GCS, Azure, OSS, and Iceberg REST catalogs with scoped `Goosefile` credentials.
- [CLI & Interactive REPL](/guide/cli-and-repl) — Subcommands, dot-commands, output modes, and background jobs.
- [Python (`pygoose`)](/guide/embed/python) · [Coordinator & Workers](/guide/cluster/coordinator-and-workers)
