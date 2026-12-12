# pygoose Python Bindings

Run SQL in Python 3.10+ or send it to a GooseDB coordinator. `pygoose` has no third-party Python runtime dependencies.

## Installation

Install the platform wheel and query the built-in sample. Linux `manylinux_2_28` and macOS 14+ Apple silicon wheels bundle the native library.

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

You should see five regions. No server, data files or optional packages are needed.

### Build from a checkout

Use a virtual environment and run these commands from the repository root. For a downloaded wheel, pass its path to `python3 -m pip install`.

```sh
cargo build --release --locked -p goose-dataframe
python3 -m pip install -e ./python
```

For a remote-only installation from source, run `GOOSE_NO_BUNDLE_LIB=1 python3 -m pip install ./python`. Direct HTTP connections use the Python standard library. Embedded connections need the native library.

The library lookup order is `GOOSE_LIB_PATH` → bundled `pygoose/_lib/libgoose_dataframe.{dylib,so,dll}` → `target/release/` → `target/debug/`.

## Run queries on a local Flock

With a matching `goose` CLI on your path or specified by `GOOSE_BIN`, start a read-only coordinator on the first query. Closing the Flock stops its processes. Keep the original coordinator alive while reading results.

```python
import pygoose
from pygoose import compute

print(compute.sizes())  # Sizes that fit on this host
with pygoose.connect(size=pygoose.Size(cpu=1, memory="1GiB")) as db:
    print(db.sql("SELECT 42").fetchone())  # (42,)

# On a host with at least 4 logical CPUs and 16 GiB of memory
with pygoose.Flock("analytics", size="XS") as pool:
    print(pool.describe())
    with pygoose.connect(flock="analytics") as db:
        print(db.sql("SELECT sum(x) FROM range(0, 10) t(x)").fetchone())  # (45,)
```

Size sets execution threads and the memory limit per node. The default is one node. Increase the size to run on a larger node, or set `max_nodes` to allow more nodes of the same size. The cap includes the coordinator. All local nodes share the host. Closing the owner connection releases an anonymous Flock. A named Flock lasts until its context exits and can suspend while idle.

## Local Database, `Goosefile` & Sessions

```python
import pygoose
print(pygoose.version())
q6 = pygoose.sql("CALL tpch(6)").to_pylist()
with pygoose.connect("./demo.goose", workspace='set timezone = "UTC"', memory_limit_bytes=256 * 1024 * 1024,
                   num_threads=4, scratch_dir="/tmp/goose-cache", read_only=False,
                   tenant_id="analytics", tenant_weight=200) as db:
    res = db.sql(
        "SELECT CAST($tag AS UINT8) AS tag, $payload AS payload, PARSE_JSON('{\"ok\":true}') AS meta",
        params={"tag": 42, "payload": b"\xde\xad\xbe\xef"},
    )
    print(res.schema, res.to_pylist(), db.progress())
    with db.session(read_only=True, tenant_id="readers", tenant_weight=100) as s:
        trades = s.sql("SELECT * FROM sample.market.trades LIMIT $n", params={"n": 5}).to_pylist()
```

- `params` binds mapping (`$name`) or positional (`?`) parameters supporting `None`, `bool`, finite `int`/`float`, `bytes`, `Decimal`, `date`, `datetime`, `UUID`, and `list`; `sql(...)` / `execute(...)` runs semicolon-separated SQL scripts in order and returns the last statement's result (`RemoteSession` also exposes `.mount()` / `.unmount()`).
- `workspace` accepts a `Goosefile` path or DSL text (`use`, `set`, `secret`, `mount`); `scratch_dir` isolates spill and disk cache per `connect()` call; `.tenant_id` (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`, default `"default"`) and `.tenant_weight` (`1..=10_000`, default `100`) are immutable from SQL.
- `read_only=True` blocks writes (`CREATE TABLE`, `INSERT`, `COPY`, `DROP`, `CALL dbgen`, `CALL load_sample`) while permitting `import_arrow_stream` and `sample.*` reads.

## Results & Arrow / Polars Interop

`show(max_rows=20, *, file=None)`, `format_table(max_rows=20)`, and `_repr_html_()` retain their displayed preview batches so `.fetchone()`, `.fetchmany(n)`, `.fetchall()`, `.to_arrow()` (`.arrow()`), `.to_polars()` (`.pl()`), `.to_pandas()` (`.df()`), `.to_pylist()`, and `.to_pydict()` still read the complete stream; `db.cursor()` provides PEP 249 `execute()` / `executemany()` / `fetchone()` / `fetchmany()` / `fetchall()` compatibility. Local reads can also resolve a Python dataframe variable by name for a single query.

```python
import polars as pl
import pyarrow as pa
import pygoose

with pygoose.connect(read_only=True) as db:
    db.import_arrow_stream("events", pa.table({"id": pa.array([1, 2, 3], type=pa.uint64()), "raw": [b"\x01\x02", b"\xff", None]}))
    arrow_table = pa.table(db.sql("SELECT id, OCTET_LENGTH(raw) AS nbytes FROM events ORDER BY id"))
    db.register("metrics", pl.DataFrame({"k": [1, 2], "v": [10, 20]}))
    polars_df = pl.DataFrame(db.sql("SELECT k, v * 2 AS doubled FROM metrics ORDER BY k"))
```

Pass a Polars frame directly to `register()`. GooseDB accepts Arrow `Utf8View` columns and copies the imported data into session-owned vectors. For several queries over the same frame, register it once and reuse the table name. If only a few columns are needed, select those columns before registration to reduce the amount copied.

Inputs support Arrow streams (`__arrow_c_stream__`), Arrow arrays (`__arrow_c_array__`, including `pyarrow.RecordBatch`), `__dataframe__` interchange objects and `polars.LazyFrame`. Dictionary values, nested `Variant` values and UTC microsecond timestamps are supported. `QueryResult` exports an Arrow C stream.

## Remote Coordinator & Async Jobs

To start your own coordinator, [build the CLI](../README.md#build-from-source) separately and run `goose serve --http 127.0.0.1:8080` in another terminal. The following query runs on that coordinator and prints a count of five. Stop the server with Ctrl+C when finished.

```python
import pygoose

with pygoose.connect("http://127.0.0.1:8080") as db:
    job = db.submit("SELECT COUNT(*) AS regions FROM sample.tpch.region")
    print(job.wait(timeout=10).result().to_pydict())
```

Both embedded and remote sessions support background jobs, cursors and workspaces. Remote connections also accept `token`, `timeout`, `tls_ca_file` and `ssl_context`. For a shared coordinator, use HTTPS and supply credentials separately.

To keep local tables in Python and send reads of one catalog to a remote service, follow [From local to cluster](../docs/guide/local-to-cluster.md). The walkthrough uses the current checkout for named compute connections and shows how to save a job reference, resume it and fetch a page. See the [Python guide](../docs/guide/embed/python.md) for the full connection options.

## API Reference

Exports (`dir(pygoose) == sorted(pygoose.__all__)`): `GooseError`, `Database`, `Job`, `QueryResult`, `RemoteSession`, `SchemaField`, `Session`, `connect`, `sql`, `version`.

| Symbol | Contract |
| --- | --- |
| `pygoose.version()` / `pygoose.sql(sql, params=None)` | Linked library version / one-shot `:memory:` query |
| `pygoose.connect(uri=":memory:", ...)` / `Database` / `RemoteSession` | Open embedded database (`.goose`, dir, `sample://`) or HTTP(S) coordinator; `.session(...)` for CoW sessions |
| `sql(sql, params=None)` (`.execute`) / `submit(...)` / `cursor()` | Run SQL scripts (`QueryResult`), submit async `Job` (`.job_id`, `.state`, `.progress()`, `.wait()`, `.result()`, `.cancel()`), or open DB-API `Cursor` (`execute`, `executemany`, `fetchone`, `fetchmany`, `fetchall`) |
| `apply_workspace(ws)` / `mount(...)` / `unmount(...)` / `cancel()` / `progress()` / `close()` | Update workspace or remote mounts, cancel lock-free, read progress (`phase`, `current_stage`, `total_stages`, `splits_done`, `splits_total`, `rows_scanned`, `bytes_scanned`, `spilled_bytes`), or close |
| `import_arrow_stream(name, obj)` / `register(name, obj)` | Register Arrow stream/array, `LazyFrame`, or `__dataframe__` producer on `Database` or `Session` |
| `QueryResult` | `.schema` (`SchemaField(name, format, nullable, metadata)`), `.columns`, `repr()`, `.format_table()`, `.show()`, `._repr_html_()`, `.__arrow_c_stream__()`, `.to_arrow()`/`.arrow()`, `.to_polars()`/`.pl()`, `.to_pandas()`/`.df()`, `.fetchone()`, `.fetchmany()`, `.fetchall()`, `.to_pylist()`, `.to_pydict()` |
| `GooseError` | `RuntimeError` subclass raised on engine, stream, closed-handle, or library errors |

## Testing & License

```sh
python3 -m unittest discover -s python/tests
uv run --with pyarrow --with polars python -m unittest discover -s python/tests
```

Licensed under the [Apache License, Version 2.0](LICENSE).
