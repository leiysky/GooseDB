# Python Bindings

Zero-dependency Python (`>= 3.10`, `dependencies = []`) client for embedded GooseDB databases and remote HTTP coordinators.

## Installation

Platform wheels (`py3-none-manylinux_2_28_x86_64`, `py3-none-manylinux_2_28_aarch64`, `py3-none-macosx_14_0_arm64`) bundle `libgoose_dataframe`; for source builds compile `libgoose_dataframe` (or pass `GOOSE_NO_BUNDLE_LIB=1` for remote-only clients):

```sh
uv pip install pygoose          # from PyPI (equivalent: pip install pygoose)
uv pip install ./pygoose-*.whl  # platform wheel
cargo build --release --locked -p goose-dataframe && uv pip install -e ./python   # from source
```

Library search order: `GOOSE_LIB_PATH` → bundled `pygoose/_lib/libgoose_dataframe.{dylib,so,dll}` → `target/release/` → `target/debug/`.

## Local Database, `Goosefile` & Sessions

```python
import pygoose
print(pygoose.version())
q6 = pygoose.sql("CALL tpch(6)").to_pylist()
with pygoose.connect("./analytics.goose", workspace="./Goosefile", memory_limit_bytes=256 * 1024 * 1024,
                   num_threads=4, scratch_dir="/tmp/goose-cache", allow_local_paths=True,
                   read_only=False, tenant_id="analytics", tenant_weight=200) as db:
    db.apply_workspace('set timezone = "UTC"')
    res = db.sql(
        "SELECT CAST($tag AS UINT8) AS tag, $payload AS payload, PARSE_JSON('{\"ok\":true}') AS meta",
        params={"tag": 42, "payload": b"\xde\xad\xbe\xef"},
    )
    print(res.schema, res.to_pylist(), db.progress())
    with db.session(read_only=True, tenant_id="reader", tenant_weight=100) as reader:
        trades = reader.sql("SELECT * FROM sample.market.trades LIMIT 5").to_pylist()
```

- Pass a mapping for named parameters or a sequence for positional `?` placeholders. Bindings support bytes, finite numbers, `Decimal`, dates, datetimes, UUIDs and lists. A SQL script returns the result of its last statement. Earlier statements execute in order.
- A session can start a new query while its previous result is open. Fetch or export any remaining rows you need before submitting the next query.
- `scratch_dir` isolates spill (`<scratch_dir>/spill`) and object cache (`<scratch_dir>/cache`) per `connect()` call; omitting it performs zero disk writes.
- `read_only=True` blocks writes (`CREATE TABLE`, `INSERT`, `COPY`, `DROP`, `CALL dbgen`, `CALL load_sample`) and enforces remote workspace safety rules while allowing `import_arrow_stream` and `sample` reads.
- `cancel()` and `progress()` are thread-safe; SQL and workspace `set` cannot alter read-only `.tenant_id` (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`, default `"default"`) or `.tenant_weight` (`1..=10_000`, default `100`).

## Results & Arrow / Polars Interop

`show()`, `format_table()` and notebook HTML previews retain the displayed batches. After previewing, call `fetchone()`, `fetchmany(n)` or `fetchall()` to consume rows, or export to Arrow, pandas or Polars with `to_arrow()`, `to_pandas()` or `to_polars()`. Use `db.cursor()` for DB-API operations such as `execute()`, `executemany()` and `pandas.read_sql()`.

```python
import pyarrow as pa, polars as pl, pygoose

with pygoose.connect(read_only=True) as db:
    db.import_arrow_stream("events", pa.table({"id": pa.array([1, 2, 3], type=pa.uint64()), "raw": [b"\x01\x02", b"\xff", None]}))
    arrow_table = pa.table(db.sql("SELECT id, OCTET_LENGTH(raw) AS nbytes FROM events ORDER BY id"))
    db.register("metrics", pl.DataFrame({"k": [1, 2], "v": [10, 20]}))
    polars_df = pl.DataFrame(db.sql("SELECT k, v * 2 AS doubled FROM metrics ORDER BY k"))
```

Use `register()` for a named input that stays available across queries. Local reads can also resolve a Python dataframe variable by name for one query. Registration accepts Arrow stream and array producers, pandas dataframe interchange objects and Polars lazy frames. Arrow dictionary columns retain their values. Nested lists, structs and maps become `Variant`, and timestamps are normalized to UTC microseconds.

## Remote Coordinator & Async Jobs

Pass an HTTP(S) URL to `pygoose.connect(...)` to stream Arrow IPC via Python stdlib (no `libgoose_dataframe` needed):

```python
import os, pygoose

with pygoose.connect("https://goose.example.com", token=os.environ["GOOSE_TOKEN"],
                   workspace={"use": "sample.tpch"}, timeout=30) as db:
    job = db.submit("SELECT r_name FROM region WHERE r_regionkey = $key", {"key": 1})
    print(job.wait(timeout=10).progress(), job.result().fetchall())
```

Both local and remote sessions support `submit(...)` returning a `Job` (`job_id`, `state`, `progress()`, `wait(timeout=None)`, `result()`, `cancel()`). A `KeyboardInterrupt` during `wait()` requests remote cancellation; remote sessions accept `workspace` dicts/DSL/files, `tenant_id`, `timeout`, `tls_ca_file`, and `ssl_context`.

## API Reference

`pygoose.__all__`: `GooseError`, `Database`, `Job`, `QueryResult`, `RemoteSession`, `SchemaField`, `Session`, `connect`, `sql`, `version`.

| Symbol | Contract |
| --- | --- |
| `pygoose.version()` | Returns linked `libgoose_dataframe` version string (`"0.1.0"`) |
| `pygoose.sql(sql, params=None)` | Runs SQL on `:memory:` and returns `QueryResult` |
| `pygoose.connect(uri=":memory:", *, workspace=None, memory_limit_bytes=None, num_threads=None, scratch_dir=None, allow_local_paths=True, read_only=False, tenant_id=None, tenant_weight=None, token=None, timeout=30, tls_ca_file=None, ssl_context=None)` / `Database` | Opens embedded storage (`:memory:`, `.goose`, directory, `sample://`) or remote coordinator (`http(s)://` → `RemoteSession`) |
| `db.session(*, memory_limit_bytes=None, num_threads=None, read_only=False, tenant_id=None, tenant_weight=None)` | Opens an isolated Copy-on-Write `Session` sharing `db` caches and scheduler |
| `db.sql(sql, params=None)` / `db.execute(...)` / `db.submit(...)` | Sync (`QueryResult`) or async (`Job`) execution (also on `Session`/`RemoteSession`) |
| `Job` (`.job_id`, `.state`, `.progress()`, `.wait(timeout=None)`, `.result()`, `.cancel()`) | Observes progress, waits/cancels local or remote jobs, and fetches `QueryResult` |
| `apply_workspace(workspace)` / `cancel()` / `progress()` / `close()` | Apply [Workspace DSL](/reference/workspace-dsl), cancel lock-free, read progress (`phase`, `current_stage`, `total_stages`, `splits_done`, `splits_total`, `rows_scanned`, `bytes_scanned`, `spilled_bytes`), or close |
| `import_arrow_stream(name, obj)` / `register(name, obj)` | Register Arrow stream producer on `Database` or `Session` |
| `QueryResult` | `.schema` (`SchemaField(name, format, nullable, metadata)`), `.columns`, `.__arrow_c_stream__(requested_schema=None)`, `.format_table()`, `.show()`, `.fetchall()`, `.to_pylist()`, `.to_pydict()`, iteration (decodes `Null`, `Boolean`, `Int8..64`, `UInt8..64`, `Float32/64`, `Decimal`, `Utf8`, `Binary`, `Date32`, `TimestampMicros`, `goose.variant_json`) |
| `GooseError` | `RuntimeError` subclass raised on engine, stream, closed-handle, or library errors |

## Testing

```sh
python3 -m unittest discover -s python/tests
uv run --with pyarrow --with polars python -m unittest discover -s python/tests
```
