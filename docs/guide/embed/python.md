---
title: Python (pygoose)
description: Embed GooseDB in Python 3.10+ with zero dependencies, exchange Apache Arrow streams zero-copy with pyarrow, Polars, and pandas, and run remote coordinator jobs.
---

# Python (`pygoose`)

`pygoose` is a zero-dependency Python (`3.10+`) client that embeds GooseDB in-process over the Arrow C Stream ABI and connects to remote `goose serve` coordinators over Python's standard HTTP stack.

## Installation

Install the prebuilt wheel from PyPI (bundles `libgoose_dataframe` on Linux `x86_64`/`aarch64` with `glibc >= 2.28` and macOS `14+` Apple silicon):

```sh
pip install pygoose
```

For source builds, custom `GOOSE_LIB_PATH` overrides, or remote-only environments (`GOOSE_NO_BUNDLE_LIB=1`), see [Installation & Platforms](/guide/installation).

## In-Process Queries, `Goosefile` & Concurrent Sessions

Open an in-memory engine (or pass a `Goosefile` mounting local and cloud Parquet/Iceberg catalogs), bind typed `$name` or `?` parameters, and spawn isolated Copy-on-Write sessions sharing the same object cache and fair scheduler:

Passing a file path to `connect` or `apply_workspace` resolves local mounts and credential files relative to the Goosefile directory. Inline DSL uses the working directory. A file follows the [workspace declaration rules](/reference/workspace-dsl) even when applied to an open session.

```python
import pygoose

# One-shot in-memory SQL
pygoose.sql("CALL tpch(6)").show()

with pygoose.connect(
    workspace="./Goosefile",
    memory_limit_bytes=512 * 1024 * 1024,
    num_threads=4,
    scratch_dir="/var/tmp/goose-py",
    tenant_id="analytics",
    tenant_weight=200,
) as db:
    db.apply_workspace('set timezone = "UTC"')

    res = db.sql(
        """
        SELECT o_orderpriority, COUNT(*) AS orders, SUM(o_totalprice) AS revenue
        FROM sample.tpch.orders
        WHERE o_orderstatus = $status
        GROUP BY 1
        ORDER BY 1
        """,
        params={"status": "F"},
    )
    print(res.columns)
    print(res.to_pylist())

    # Spawn a read-only session sharing db's object cache and thread pool
    with db.session(read_only=True, tenant_id="dashboard", tenant_weight=100) as reader:
        trades = reader.sql("SELECT * FROM sample.market.trades LIMIT 5").fetchall()
```

- **Zero disk writes by default**: Omitting `scratch_dir` keeps all execution in memory. Setting `scratch_dir` isolates `<scratch_dir>/spill` and `<scratch_dir>/cache` for that `Database` handle.
- **Parameter & cursor support**: Parameter mappings and positional sequences accept numbers, strings, `bytes`, `Decimal`, `date`, `datetime`, `UUID`, and lists. Call `db.cursor()` for DB-API 2.0 methods (`execute`, `executemany`, `fetchone`, `fetchall`).
- **Thread-safe control**: Another thread can poll `db.progress()` or call `db.cancel()` while a query is running.

## Zero-Copy Arrow, Polars & pandas Interop

`QueryResult` implements `__arrow_c_stream__` and built-in `.to_arrow()`, `.to_polars()`, and `.to_pandas()` exporters. Conversely, `db.register(name, obj)` (alias `import_arrow_stream`) imports Arrow tables, RecordBatch readers, Polars DataFrames/LazyFrames, and pandas DataFrames without intermediate serialization:

```python
import polars as pl
import pyarrow as pa
import pygoose

events = pa.table({"id": [1, 2, 3], "amount": [12.5, 40.0, 7.25]})
rates = pl.DataFrame({"id": [1, 2, 3], "multiplier": [2, 1, 4]})

with pygoose.connect(read_only=True) as db:
    # Explicit registration persists across queries in the session
    db.register("events", events)

    # Local queries also resolve in-scope Python DataFrames (like `rates`) by name
    enriched = db.sql(
        """
        SELECT e.id, e.amount * r.multiplier AS total
        FROM events AS e
        JOIN rates AS r USING (id)
        ORDER BY e.id
        """
    ).to_polars()
    print(enriched)
```

Preview methods (`show()`, `format_table()`, and Jupyter HTML previews) retain displayed batches so you can still call `fetchall()`, `to_arrow()`, or `to_polars()` afterward. Once a result stream is consumed, run a new query to produce a fresh stream.

## Remote Coordinator, Execution Modes & `Job` Diagnostics

Pass an `http://` or `https://` URL to `pygoose.connect(...)` to execute the exact same SQL on a `goose serve` cluster and stream results back as Arrow IPC without requiring `libgoose_dataframe`:

```python
import os
import pygoose

with pygoose.connect(
    "https://goose.example.com",
    token=os.environ["GOOSE_TOKEN"],
    workspace={"use": "sample.tpch"},
    timeout=30,
) as cluster:
    job = cluster.submit(
        "SELECT o_orderstatus, COUNT(*) AS n FROM orders GROUP BY 1",
        stage_execution_mode="interactive",
    )
    job.wait(timeout=15)
    print(
        f"state={job.state} mode={job.stage_execution_mode} "
        f"queue_ms={job.queue_ms} wall_ms={job.wall_ms} "
        f"elapsed_ms={job.elapsed_ms} bytes_scanned={job.bytes_scanned}"
    )
    job.result().show()
```

- **Per-query execution mode**: Override the workspace default on `cluster.sql(...)` or `cluster.submit(...)` with `stage_execution_mode="auto"`, `"interactive"` (low-latency pipelined execution), or `"batch"` (materialized stage boundaries with stage-level fault replay).
- **Remote `Job` telemetry & notebooks**: Displaying a remote `Job` in a Jupyter notebook renders an HTML summary table of its live state and timings. After `job.wait()`, inspect `job.elapsed_ms`, `job.queue_ms`, `job.wall_ms`, `job.bytes_scanned`, and `job.profile` (the JSON operator profile tree).
- **Interrupt propagation**: Pressing `Ctrl-C` (`KeyboardInterrupt`) during `sql()` or `job.wait()` sends an asynchronous `DELETE /api/v1/jobs/{id}` cancellation to the coordinator.

## Complete API Reference

See [Python API (`pygoose`)](/reference/clients/python) for the complete specification of `connect`, `Database`, `Session`, `RemoteSession`, `Job`, `QueryResult`, `Cursor`, `SchemaField`, and `GooseError`.
