# pygoose Python Bindings

Zero-dependency Python 3.10+ client (`dependencies = []`) for local goose databases and remote HTTP coordinators.

## Installation

Platform wheels (`py3-none-manylinux_2_28_*`, `py3-none-macosx_14_0_arm64`) bundle `libgoose_dataframe`; for source builds, compile `libgoose_dataframe` (or pass `GOOSE_NO_BUNDLE_LIB=1` for remote-only installs):

```sh
uv pip install pygoose                                 # from PyPI (equivalent: pip install pygoose)
uv pip install ./pygoose-<version>-py3-none-<platform>.whl   # prebuilt wheel
cargo build --release --locked -p goose-dataframe && uv pip install -e ./python   # from source
```

Lookup order: `GOOSE_LIB_PATH` → bundled `pygoose/_lib/libgoose_dataframe.{dylib,so,dll}` → `target/release/` → `target/debug/`.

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
import pyarrow as pa, polars as pl, goose

with pygoose.connect(read_only=True) as db:
    db.import_arrow_stream("events", pa.table({"id": pa.array([1, 2, 3], type=pa.uint64()), "raw": [b"\x01\x02", b"\xff", None]}))
    arrow_table = pa.table(db.sql("SELECT id, OCTET_LENGTH(raw) AS nbytes FROM events ORDER BY id"))
    db.register("metrics", pl.DataFrame({"k": [1, 2], "v": [10, 20]}))
    polars_df = pl.DataFrame(db.sql("SELECT k, v * 2 AS doubled FROM metrics ORDER BY k"))
```

Pass a Polars frame directly to `register()`. goose accepts Arrow `Utf8View` columns and copies the imported data into session-owned vectors. For several queries over the same frame, register it once and reuse the table name. If only a few columns are needed, select those columns before registration to reduce the amount copied.

Inputs support Arrow streams (`__arrow_c_stream__`), Arrow arrays (`__arrow_c_array__`, including `pyarrow.RecordBatch`), `__dataframe__` interchange objects and `polars.LazyFrame`. Dictionary values, nested `Variant` values and UTC microsecond timestamps are supported. `QueryResult` exports an Arrow C stream.

## Remote Coordinator & Async Jobs

Pass an HTTP(S) URL to stream Arrow IPC via Python stdlib without loading `libgoose_dataframe`:

```python
import os, goose

with pygoose.connect("https://goose.example.com", token=os.environ["GOOSE_TOKEN"]) as db:
    job = db.submit("SELECT COUNT(*) AS regions FROM sample.tpch.region")
    print(job.wait(timeout=10).result().to_pydict())
```

Both local and remote sessions support `submit()` (`Job`: `job_id`, `state`, `progress()`, `wait()`, `result()`, `cancel()`), `cursor()`, `workspace` dicts/DSL/files (`RemoteSession.mount()` / `.unmount()`), `tenant_id`, `timeout`, `tls_ca_file`, and `ssl_context`. [Python guide](../docs/embed/python.md)

## API Reference

Exports (`dir(goose) == sorted(goose.__all__)`): `GooseError`, `Database`, `Job`, `QueryResult`, `RemoteSession`, `SchemaField`, `Session`, `connect`, `sql`, `version`.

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
