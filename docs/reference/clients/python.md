# Python API Reference (`pygoose`)

`pygoose` is GooseDB's zero-dependency Python client (`Python >= 3.10`) for embedded local databases and remote HTTP coordinators. Local sessions call `libgoose_dataframe` over the C11 Arrow C Stream ABI, while remote sessions stream Arrow IPC directly over Python's standard HTTP library without requiring the native shared library.

For installation, wheel platforms, and end-to-end recipes, see [Python Bindings](/guide/embed/python).

## Module Exports & Top-Level Helpers

`pygoose.__all__` exports `connect`, `sql`, `version`, `Database`, `Session`, `RemoteSession`, `Job`, `QueryResult`, `SchemaField`, and `GooseError` (`Cursor` is returned by `.cursor()`). All engine, validation, closed-handle, and HTTP failures raise `pygoose.GooseError` (a `RuntimeError` subclass).

Native library lookup checks `GOOSE_LIB_PATH`, the wheel's bundled `pygoose/_lib/libgoose_dataframe.{so,dylib,dll}`, `target/release/`, and `target/debug/`.

| Function / Signature | Return Type | Description |
| --- | --- | --- |
| `pygoose.connect(uri=":memory:", *, workspace=None, memory_limit_bytes=None, num_threads=None, scratch_dir=None, allow_local_paths=True, read_only=False, tenant_id=None, tenant_weight=None, token=None, timeout=30, tls_ca_file=None, ssl_context=None)` | `Database` \| `RemoteSession` | Opens an embedded `Database` (`:memory:`, `.goose` path, directory, or `sample://`) or returns a `RemoteSession` when `uri` starts with `http://` or `https://`. |
| `pygoose.sql(sql, params=None)` | `QueryResult` | Executes `sql` in an isolated in-memory `Database` and returns the final statement's streaming `QueryResult`. |
| `pygoose.version()` | `str` | Returns the linked `libgoose_dataframe` semantic version string (for example `"0.1.0"`). |

## `Database` & `Session` (Embedded Engine)

`Database` owns a shared buffer pool, morsel scheduler, and base catalog, plus a default `Session`. Call `db.session(...)` to create isolated Copy-on-Write child sessions with independent workspace overlays, temporary tables, memory caps, and WFQ tenant weights. Both `Database` and `Session` support Python context managers (`with ... as s:`).

### Constructors & Properties

| Signature / Property | Type | Description |
| --- | --- | --- |
| `Database(uri=":memory:", *, workspace=None, memory_limit_bytes=None, num_threads=None, scratch_dir=None, allow_local_paths=True, read_only=False, tenant_id=None, tenant_weight=None)` | `Database` | Opens embedded storage. Omitting `scratch_dir` performs zero local disk writes; setting it enables `<scratch_dir>/spill` and `<scratch_dir>/cache`. |
| `db.session(*, memory_limit_bytes=None, num_threads=None, read_only=False, tenant_id=None, tenant_weight=None)` | `Session` | Forks an isolated session sharing `db`'s storage caches and thread pool. |
| `.tenant_id` | `str` | Read-only WFQ tenant tag (`1..=128` ASCII `[A-Za-z0-9-_.:@/]`, default `"default"`). |
| `.tenant_weight` | `int` | Read-only WFQ scheduling weight (`1..=10000`, default `100`). |

### Execution, Workspace & Arrow Registration Methods

The methods below are available identically on both `Database` (delegating to its default session) and `Session`:

| Method / Signature | Return Type | Description |
| --- | --- | --- |
| `sql(sql, params=None)` / `execute(sql, params=None)` | `QueryResult` | Executes one or more semicolon-separated SQL statements and streams the final result. Local SQL also discovers `pyarrow`, `Polars`, and `pandas` DataFrame variables from the caller's Python frame by table name. |
| `submit(sql, params=None)` | `Job` | Runs `sql` asynchronously on a background worker thread and returns a local `Job` handle. |
| `cursor()` | `Cursor` | Creates a DB-API 2.0 row cursor bound to this database or session. |
| `apply_workspace(workspace)` | `None` | Applies [Workspace DSL](/reference/workspace-dsl) text, a `Path` to a `Goosefile`, or a workspace `dict` (including `mount`, `unmount`, `secret`, `use`, and `set`). `read_only=True` enforces `RemoteUntrusted` posture rules. |
| `import_arrow_stream(name, obj)` / `register(name, obj)` | `None` | Registers an Arrow C Stream (`__arrow_c_stream__`), Arrow C Array (`__arrow_c_array__`), `pyarrow` Table/RecordBatch/Array, `Polars` DataFrame/LazyFrame, or `pandas` DataFrame/Series (`__dataframe__`) as a named session table. |
| `progress()` | `dict[str, int \| str]` | Atomic snapshot containing `phase`, `current_stage`, `total_stages`, `splits_done`, `splits_total`, `rows_scanned`, `bytes_scanned`, `spilled_bytes`, and `remaining_table_bytes` (`None` when unlimited). |
| `cancel()` | `None` | Thread-safe, lock-free cancellation of the currently running statement on this session. |
| `close()` | `None` | Releases the native session or database handle once in-flight calls complete. |

**Parameter bindings (`params`)**: Pass a `dict` for named `$key` placeholders or a sequence (`list` / `tuple`) for positional `?` placeholders. Supported Python values include `None`, `bool`, integers, finite `float`, `Decimal`, `str`, `bytes`, `datetime.date`, `datetime.datetime` (normalized to UTC microseconds), `uuid.UUID`, and homogeneous lists.

## `Cursor` (DB-API Style)

`db.cursor()`, `session.cursor()`, and `remote.cursor()` return a row-oriented `Cursor` compatible with DB-API consumers and `pandas.read_sql()`. `Cursor` is iterable and supports `with db.cursor() as cur:`.

| Attribute / Method | Return Type | Description |
| --- | --- | --- |
| `cur.description` | `list[tuple] \| None` | 7-tuple `(name, format, None, None, None, None, nullable)` per output column, or `None` before execution. |
| `cur.arraysize` | `int` | Default batch count used by `fetchmany()` when `size` is omitted (default `1`). |
| `cur.rowcount` | `int` | Always `-1` (streaming results do not pre-materialize total row counts). |
| `cur.execute(operation, parameters=None)` | `Cursor` | Runs `operation`, populates `.description`, and opens the streaming row iterator. |
| `cur.executemany(operation, seq_of_parameters)` | `Cursor` | Executes `operation` sequentially for each parameter set in `seq_of_parameters`. |
| `cur.fetchone()` | `tuple \| None` | Returns the next row as a Python `tuple`, or `None` when exhausted. |
| `cur.fetchmany(size=None)` | `list[tuple]` | Returns up to `size` (or `cur.arraysize`) remaining rows. |
| `cur.fetchall()` | `list[tuple]` | Materializes all remaining rows as a list of tuples. |
| `cur.close()` | `None` | Immediately closes any underlying Arrow stream or HTTP response and detaches the cursor. |

## `QueryResult` & `SchemaField`

`QueryResult` wraps a live Arrow stream. Preview calls (`show()`, `format_table()`, and notebook `_repr_html_()`) buffer the previewed batches in memory so subsequent `fetch*()` or `to_arrow()` / `to_polars()` / `to_pandas()` calls still receive the complete result set.

### `SchemaField`

| Attribute | Type | Description |
| --- | --- | --- |
| `name` | `str` | Output column name. |
| `format` | `str` | Arrow C Data Interface format string (for example `"l"` for `Int64`, `"u"` for `Utf8`, `"d:18,2"` for `Decimal(18, 2)`). |
| `nullable` | `bool` | Whether the column permits SQL `NULL` (`ARROW_FLAG_NULLABLE`). |
| `metadata` | `dict[str, str]` | Arrow field metadata dictionary (such as `ARROW:extension:name = "goose.variant_json"`). |
| `timestamp_zone` | `str \| None` | Extracted timezone string for Arrow `ts*:` timestamp formats, or `None`. |

### `QueryResult`

| Property / Method | Return Type | Description |
| --- | --- | --- |
| `.schema` | `tuple[SchemaField, ...]` | Ordered tuple of column schema descriptors. |
| `.columns` | `list[str]` | Ordered list of column names. |
| `fetchone()` | `tuple \| None` | Consumes and decodes the next row (`Variant` columns decode to native Python dicts/lists/scalars). |
| `fetchmany(size=1)` | `list[tuple]` | Consumes up to `size` rows. |
| `fetchall()` / `list(res)` | `list[tuple]` | Consumes all remaining rows as tuples. |
| `to_pylist()` | `list[dict[str, Any]]` | Consumes all remaining rows as a list of `{column: value}` dictionaries. |
| `to_pydict()` | `dict[str, list[Any]]` | Consumes all remaining rows into column-oriented Python lists. |
| `__arrow_c_stream__(requested_schema=None)` | `PyCapsule` | Arrow PyCapsule Interface stream producer (`"arrow_array_stream"`) for zero-copy handoff. |
| `to_arrow()` (alias `.arrow`) | `pyarrow.Table` | Exports the stream into a `pyarrow.Table` (requires `pyarrow`). |
| `to_polars()` (alias `.pl`) | `polars.DataFrame` | Exports the stream into a `polars.DataFrame` (requires `polars`). |
| `to_pandas()` (alias `.df`) | `pandas.DataFrame` | Exports the stream into a `pandas.DataFrame` via `pyarrow`. |
| `show(max_rows=20, *, file=None)` | `None` | Prints a formatted preview table up to `max_rows` without losing buffered rows. |
| `format_table(max_rows=20)` | `str` | Renders the preview table as a string (Jupyter notebooks render `_repr_html_()` automatically). |

## `RemoteSession` & `Job`

`RemoteSession` communicates with `goose serve` over `/api/v1/jobs`, sending `Authorization: Bearer <token>`, `X-Goose-Tenant: <tenant_id>`, and `X-Goose-Coordinator-Id` headers to preserve coordinator affinity across job polling and Arrow IPC result streaming.

### `RemoteSession`

| Method / Signature | Return Type | Description |
| --- | --- | --- |
| `RemoteSession(uri, *, token=None, workspace=None, tenant_id=None, timeout=30, tls_ca_file=None, ssl_context=None)` | `RemoteSession` | Connects to an HTTP(S) coordinator (`timeout` sets per-socket timeout in seconds; `tls_ca_file` or `ssl_context` customizes TLS verification). |
| `sql(sql, params=None, *, stage_execution_mode=None)` / `execute(...)` | `QueryResult` | Submits `sql` with `result_mode="stream_arrow"` (falling back automatically for multi-statement or DDL/DML scripts) and returns a streaming `QueryResult`. |
| `submit(sql, params=None, *, stage_execution_mode=None)` | `Job` | Submits an asynchronous remote job (`stage_execution_mode`: `"auto"`, `"interactive"`, or `"batch"`) and returns its `Job` handle immediately. |
| `apply_workspace(workspace)` | `None` | Merges Workspace DSL text, a file path, or a JSON-compatible `dict` into the session's per-request `workspace` overlay (validated under `RemoteUntrusted` rules). |
| `mount(name, kind, uri, **options)` | `None` | Adds or replaces a mount entry (`iceberg_rest`, `iceberg`, `directory`, `goose`, `sample`) in the session's workspace overlay. |
| `unmount(name)` | `None` | Removes `name` from the session's workspace mounts. |
| `session(*, workspace=None, tenant_id=None)` | `RemoteSession` | Clones a child `RemoteSession` inheriting connection settings and optionally overriding `workspace` or `tenant_id`. |
| `cursor()` | `Cursor` | Returns a DB-API `Cursor` backed by this `RemoteSession`. |
| `progress()` | `dict` | Fetches the latest progress dictionary for the most recently submitted job (or `{"phase": "idle"}`). |
| `cancel()` / `close()` | `None` | Cancels the last submitted job or closes the session. |

### `Job` Handle

`submit(...)` returns a `Job` on both local sessions and `RemoteSession`. Pressing `Ctrl-C` (`KeyboardInterrupt`) during `wait()` or `result()` automatically sends a cancellation request before re-raising.

| Property / Method | Return Type | Availability | Description |
| --- | --- | --- | --- |
| `.job_id` | `int` | Local & Remote | Coordinator or local session job identifier. |
| `.state` | `str` | Local & Remote | Last observed lifecycle state (`"QUEUED"`, `"RUNNING"`, `"SUCCEEDED"`, `"FAILED"`, or `"CANCELLED"`). |
| `.elapsed_ms` | `int \| None` | Remote | Total milliseconds from job submission until completion (or current wall clock while running). |
| `.queue_ms` | `int \| None` | Remote | Milliseconds spent queued before execution started. |
| `.wall_ms` | `int \| None` | Remote | Coordinator-reported execution wall time in milliseconds. |
| `.bytes_scanned` | `int` | Remote | Maximum observed scan byte counter across job progress and terminal summary. |
| `.profile` | `dict \| None` | Remote | Operator execution profile dictionary once completed (when captured). |
| `.stage_execution_mode` | `str \| None` | Remote | Resolved execution mode (`"auto"`, `"interactive"`, or `"batch"`). |
| `progress()` | `dict` | Local & Remote | Refreshes and returns the live progress snapshot without waiting. |
| `wait(timeout=None)` | `Job` | Local & Remote | Long-polls until a terminal state and returns `self` (raises `TimeoutError` if `timeout` seconds elapse). |
| `result()` | `QueryResult` | Local & Remote | Waits if needed and opens the Arrow `QueryResult` stream (raises `GooseError` on `FAILED` or `CANCELLED`). |
| `cancel()` | `None` | Local & Remote | Idempotently requests job cancellation (`DELETE /api/v1/jobs/{id}` on remote jobs). |
