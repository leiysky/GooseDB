# C ABI & Rust Embedding

Embed GooseDB in C/C++/Go/Zig over the 11-symbol Arrow C Stream ABI (`goose.h`), or in Rust via `goose-dataframe`.

## C ABI (`libgoose_dataframe` & `goose.h`)

`goose-dataframe` exports 11 panic-safe `extern "C"` functions declared in `crates/goose-dataframe/include/goose.h`:

```sh
cargo build --release --locked -p goose-dataframe
docker build --target cabi --output dist .   # export Linux libraries + header without Rust
```

### Configuration & Progress Structs

Set `struct_size` to `sizeof(...)`; zero numeric fields select defaults. Multiple `GooseDatabase*` handles isolate their own `GlobalContext` cache/HTTP extensions while sharing the async I/O runtime.

```c
typedef struct GooseDatabase GooseDatabase;
typedef struct GooseSession GooseSession;
typedef struct GooseDbOptions {
  size_t struct_size;          /* sizeof(GooseDbOptions) */
  uint64_t memory_limit_bytes; /* 0 = unbounded */
  size_t num_threads;          /* 0 = host parallelism */
  const char* scratch_dir;     /* NULL = no disk writes; non-NULL enables spill + cache2 */
  const char* workspace_dsl;   /* optional Goosefile DSL (TrustedHost) */
  int allow_local_paths;       /* non-zero allows local paths; 0 confines local paths */
} GooseDbOptions;
typedef struct GooseSessionOptions {
  size_t struct_size;          /* sizeof(GooseSessionOptions) */
  uint64_t memory_limit_bytes; /* 0 = inherit database limit */
  size_t num_threads;          /* 0 = inherit database thread count */
  int read_only;               /* non-zero disables SQL writes and forces RemoteUntrusted */
  const char* tenant_id;       /* NULL = inherit / "default" (1..=128 ASCII [A-Za-z0-9-_.:@/]) */
  uint32_t tenant_weight;      /* 0 = inherit / 100; valid 1..=10000 */
} GooseSessionOptions;
/* Phases: 0 idle, 1 planning, 2 running, 3 succeeded, 4 failed, 5 cancelled. */
typedef struct GooseProgress {
  uint32_t struct_size;        /* sizeof(GooseProgress) */
  uint32_t phase;
  uint64_t current_stage, total_stages, splits_done, splits_total;
  uint64_t rows_scanned, bytes_scanned, spilled_bytes;
} GooseProgress;
```

### Eleven Exported C Symbols

| Function | Contract |
| --- | --- |
| `const char* goose_version(void)` | Returns process-lifetime version string (`"0.1.0"`). |
| `GooseDatabase* goose_db_open(const char* uri_or_path, const GooseDbOptions* options, const char** out_error)` | Opens `:memory:`, `.goose`, directory, Iceberg REST URL, or `sample://` (`NULL` options = defaults); writes `NULL` or thread-local UTF-8 error to `*out_error`. |
| `void goose_db_close(GooseDatabase* db)` | Releases database handle (`NULL` is no-op); child sessions/streams hold refcounts and close `cache2` warm on release. |
| `GooseSession* goose_session_open(GooseDatabase* db, const GooseSessionOptions* options, const char** out_error)` | Opens a Copy-on-Write session (`db == NULL` opens a private `:memory:` database). |
| `void goose_session_close(GooseSession* session)` | Releases session handle (`NULL` is no-op) after concurrent calls return. |
| `int goose_session_apply_workspace(GooseSession* session, const char* dsl_text)` | Applies Workspace DSL (`TrustedHost`, or `RemoteUntrusted` when `read_only != 0`). Returns `0` or `-1`. |
| `int goose_session_import_arrow_stream(GooseSession* session, const char* table_name, struct ArrowArrayStream* stream)` | Takes `stream` ownership (always calls `stream->release`), enforces `memory_limit_bytes`, and registers `table_name`. Returns `0` or `-1`. |
| `int goose_session_query_arrow_stream(GooseSession* session, const char* sql, const struct ArrowSchema* params_schema, const struct ArrowArray* params_row, struct ArrowArrayStream* out_stream)` | Runs 1 pure SQL statement with optional borrowed 1-row `"+s"` Arrow Struct `$name` parameters and writes caller-owned `*out_stream`. Returns `0` or `-1`. |
| `int goose_session_cancel(GooseSession* session)` | Thread-safe lock-free query cancellation. Returns `0` or `-1`. |
| `int goose_session_progress(const GooseSession* session, GooseProgress* out_progress)` | Thread-safe lock-free snapshot of stages, splits, scan, and spill counters. Returns `0` or `-1`. |
| `const char* goose_session_last_error(const GooseSession* session)` | Returns thread-local UTF-8 error (`NULL` if none) valid until the next call on that thread. |

### C11 Example

```c
#include <stdio.h>
#include "goose.h"

int main(void) {
  const char* err = NULL;
  GooseDbOptions db_opts = { .struct_size = sizeof(GooseDbOptions), .memory_limit_bytes = 256ULL * 1024 * 1024, .num_threads = 4, .allow_local_paths = 1 };
  GooseDatabase* db = goose_db_open(":memory:", &db_opts, &err);
  if (!db) return fprintf(stderr, "open: %s\n", err ? err : "unknown"), 1;
  GooseSessionOptions s_opts = { .struct_size = sizeof(GooseSessionOptions), .read_only = 1, .tenant_id = "analytics", .tenant_weight = 200 };
  GooseSession* sess = goose_session_open(db, &s_opts, &err);
  if (!sess) { goose_db_close(db); return fprintf(stderr, "session: %s\n", err ? err : "unknown"), 1; }
  int64_t limit_val = 5;
  const void* cbufs[2] = { NULL, &limit_val };
  struct ArrowArray child_arr = { .length = 1, .n_buffers = 2, .buffers = cbufs };
  struct ArrowArray* carr[1] = { &child_arr };
  const void* rbufs[1] = { NULL };
  struct ArrowArray params_row = { .length = 1, .n_buffers = 1, .n_children = 1, .buffers = rbufs, .children = carr };
  struct ArrowSchema child_schema = { .format = "l", .name = "limit", .flags = ARROW_FLAG_NULLABLE };
  struct ArrowSchema* cschema[1] = { &child_schema };
  struct ArrowSchema params_schema = { .format = "+s", .n_children = 1, .children = cschema };
  struct ArrowArrayStream stream = {0};
  if (goose_session_query_arrow_stream(sess, "SELECT l_orderkey, l_extendedprice FROM sample.tpch.lineitem LIMIT $limit", &params_schema, &params_row, &stream) != 0) {
    fprintf(stderr, "query: %s\n", goose_session_last_error(sess));
    goose_session_close(sess); goose_db_close(db); return 1;
  }
  struct ArrowSchema schema = {0};
  if (stream.get_schema(&stream, &schema) == 0 && schema.release) schema.release(&schema);
  struct ArrowArray batch = {0};
  while (stream.get_next(&stream, &batch) == 0 && batch.release) { printf("batch rows: %lld\n", (long long)batch.length); batch.release(&batch); }
  if (stream.release) stream.release(&stream);
  GooseProgress p = { .struct_size = sizeof(GooseProgress) };
  if (goose_session_progress(sess, &p) == 0) printf("phase=%u rows_scanned=%llu\n", p.phase, (unsigned long long)p.rows_scanned);
  goose_session_close(sess); goose_db_close(db);
  return 0;
}
```

## Rust Embedding (`goose-dataframe`)

`goose-dataframe` embeds via `Arc<Database>`, Copy-on-Write `Session` handles, and pull-based `QueryStream` results:

```rust
use goose_dataframe::{Database, DatabaseOptions, ScalarValue, SessionOptions};

let db = Database::open("./demo.goose", DatabaseOptions::default())?;
let mut quick = db.query("CALL tpch(6)", &[])?;
while let Some(batch) = quick.next_batch()? { println!("rows: {}", batch.active_rows()); }
let writer = db.session(SessionOptions::default())?;
writer.execute_sql_script("CALL dbgen(sf = 0.01)")?.collect_with_profile()?;
let reader = db.session(SessionOptions {
    read_only: true, memory_limit_bytes: Some(256 * 1024 * 1024),
    tenant_id: Some("analytics".into()), tenant_weight: Some(200), ..Default::default()
})?;
let (batches, _) = reader.query(
    "SELECT o_orderpriority, SUM(o_totalprice) FROM orders WHERE o_orderstatus = $status GROUP BY 1",
    &[("status", ScalarValue::Utf8("F".into()))],
)?.collect_with_profile()?;
println!("batches={}, rows_scanned={}", batches.len(), reader.progress().rows_scanned);
```

- **`Database`**: `Database::open(uri_or_path, opts) -> exn::Result<Arc<Database>, DataFrameError>` creates an isolated `GlobalContext::fork_extensions()` + `cache2` scope (closed warm on `Drop`); `query(&Arc<Self>, sql, params)` runs one-shot SQL; `session(&Arc<Self>, SessionOptions)` shares `GlobalContext`, `cache2`, and `WfqClock` while isolating `TEMP` tables and overlays.
- **`Session`**: `apply_workspace`, `apply_workspace_dsl`, `unsafe import_arrow_stream` (always calls `release`, enforces `memory_limit_bytes`, works when `read_only`), `query` (1 pure SQL statement + `$name` params), `execute_sql_script`, lock-free `cancel()` / `progress() -> ExecutionProgressSnapshot`, `workspace()`, and `set_stdin_available`.
- **`QueryStream`**: `schema()`, `next_batch()` (`Iterator<Item = exn::Result<RowVector, DataFrameError>>`), `collect_with_profile()`, `into_arrow_c_stream()`, `into_sql_output()`, `profile()`, and `explain_text()` (early drop cancels execution).
