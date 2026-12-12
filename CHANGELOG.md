# Changelog

This project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## Unreleased

- `pygoose.connect(size="XS")` and `goose --size XS` run read-only SQL on a temporary local Flock. Use `goose config sizes` to check per-node limits. Each Flock starts with one coordinator. Set a larger node cap to allow workers on demand. Python sessions can share a named group with `pygoose.connect(flock="analytics")`.
- A Goosefile can bind a remote catalog with `mount prod remote "sg"`. The CLI and Python can route reads to that connection and keep local reads embedded. Use `EXPLAIN PLACEMENT` to check the destination before execution.
- Python can start compute on demand, rotate credentials with a token callback, and reopen retained results on the original coordinator. Accessing a job or its results on a different coordinator returns HTTP 409. Small retained inputs can join on workers when they fit the transfer budget. Spilled inputs stay on the coordinator.
- `goose serve --max-local-scan` requires workers above the configured scan estimate. The CLI and Python report worker demand and provisioning time. External controllers can inspect demand and drain readiness at `GET /api/v1/autoscaler/plan`. Polling the plan and metrics allows idle shutdown.
- Compose publishes the console and API on `127.0.0.1:8080` by default. Override the address and port with `GOOSE_HTTP_PORT`. The containers share a local image, use a private cluster token file and can write scratch data as an unprivileged user. Kubernetes workers wait for the coordinator Service before registering.

- Queries that apply math or text functions to every row finish sooner. On 250,000 rows, the [function query suite](scripts/bench/function_suite.py) measured a drop in median elapsed time from 13.5 to 3.2 ms for rounding, logarithms and square roots. Reversing strings and taking prefixes took 16.5 ms, down from 48.3 ms. Measurements use one driver and five paired runs on macOS arm64 against `30b7e291`.

- String aggregation and window offsets with defaults avoid intermediate copies. On the same 250,000 rows, median query time fell from 14.9 to 6.9 ms for `STRING_AGG` and from 18.0 to 10.8 ms for `LAG` with a text default.

- `LIKE` and `REGEXP_MATCHES` use less CPU on repeated patterns. In the [single-thread benchmark](crates/goose-function/examples/patterns.rs) with 4,096 rows per batch, median CPU time fell from 315 to 5.2 ns per row for `LIKE 'event_____ tenant=%'` and from 8,957 to 37 ns per row for a column cycling through four regex patterns. Measurements cover five paired runs on macOS arm64 against `66252d1f`.

- `USING`, `NATURAL JOIN`, `BETWEEN` and `NULLIF` distinguish 64-bit integers that round to the same floating-point value. `NULLIF` also compares integers against high-scale decimals without overflowing. Grouped queries preserve the scale of decimal literals cast to text.

- Distributed profiles show the critical path from first dispatch to last reply and estimate how much time a faster stage, balanced fragments or shorter waits could save. The offline HTML report and `profile.json` include the same results.

- Reject `OPTIMIZE` by name on Iceberg directory catalogs. Remote Iceberg orphan cleanup protects uploads for at least one hour and checks the current metadata before each deletion.

- Report the adaptive decisions of each distributed query in `ExecutionProfile::aqe` (broadcast promotions and declines, skew splits, bucket coalescing, single-fragment leaf stages). An opt-in rule (`ExecutionConfig::aqe_swap_build_ratio`, or `GOOSE_AQE_SWAP_BUILD=1`) swaps the build and probe inputs of an inner, left or left semi hash join whose two committed hash inputs show the build at least three times larger than the probe; `GOOSE_AQE_DISABLE=1` turns adaptive execution off.

- Open a remote `.goose` file with one request when the store serves suffix range reads (currently `http://` and `https://` URLs): a single GET returns the object length and the last 64 KiB, so a file whose footer and catalog fit in that tail needs no `HEAD`. Other stores keep the `HEAD` and range GET. Root reads now share host I/O admission with other object reads.

- `.goose` catalogs no longer carry skip-index bytes, so their size depends only on the schema and the stripe count. Page-level dictionary bitmaps now live in the data area after each stripe's Bloom filters, with a checksummed span in the catalog. Opening a file, `COUNT(*)`, unfiltered scans and predicates that can select NULL read no bitmap; a NULL-rejecting filter on a dictionary column reads its bitmap together with the column's dictionary and page index. Files written earlier read with the same results, without page-level dictionary skipping.

- Preserve query results and errors in more optimizer rewrites. A filtered `COUNT_IF` evaluates its argument only where the filter is true. A guarded join condition such as `d <> 0 AND 10 DIV d = k` skips division when the guard is false. An unused projection, aggregate or window input that can fail is still evaluated, so `SELECT COUNT(*) FROM (SELECT 10 / v FROM t)` now reports division by zero for `v = 0`. A filter that can tell `-0.0` from `0.0`, such as a cast to text, stays above a floating-point `GROUP BY` or `PARTITION BY` key instead of changing the group's aggregates. A scalar subquery in a later `COALESCE` argument or in an aggregate argument with `FILTER` runs only for rows that reach it. A correlated subquery whose row-level expressions can fail reads only the inner rows that some outer row selects.

- CSV and TSV reads keep a quoted empty field or quoted `NULL` in a string column as text; only unquoted fields match NULL markers. CSV writes quote empty and `null` strings so they read back unchanged. CSV and JSONL writes spell integral and extreme floats with a fraction or exponent (`1.0`, `-0.0`, `1e300`), so they read back as `DOUBLE` with the same value and sign. JSONL reads convert floats with correct rounding, and CSV reads reject a decimal value that overflows to infinity instead of returning `inf`.

- Iceberg REST catalogs list all pages of tables and namespaces. Remote Hive scans decode escaped partition names and values the same way as local scans, including spaces, slashes and literal percent signs.

- Parquet scans keep rows matching a filter on an unprojected fixed-width binary or UUID column, decode nested files from writers that embed an Arrow schema by their Parquet types, and return JSON beside nested columns as parsed JSON. Iceberg reads apply position and equality deletes to data whose partition column was promoted (`int` to `long`, `float` to `double`), treat equality deletes under an all-`void` partition spec as global, and overwrite external tables whose types are spelled `timestamptz` or `decimal(P, S)`. Iceberg commits and compaction sync newly created data directories before publishing metadata.

- Upgrade the native `.goose` v1 columnar format with configurable row-aligned pages (default 4,096 rows), extensible `PGI1` per-page zone-map indexes with byte-capped `SubBlocks` (`<= 1 MiB`) for large binary/string values, adaptive encodings (`ForBitPack`, `DeltaBitPack`, `DictBitPack`, `Rle`, `Constant`, pure-Rust `Fsst` with encoded-domain `Eq` and prefix `LIKE` pushdown), zero-copy column-major SoA FlatBuffers catalog metadata (`catalog.fbs`) with 7 minimal 64-bit physical types, Unix nanosecond timestamps, optional `sort_keys`/`page_rows`, table-level merged 1024-register HLL summaries, 64 KiB gap-coalesced range reads, and 80-byte superblocks with `incompat_features` / `ro_compat_features` guards that reject unsupported versions, features, or corrupted catalogs without rolling back to stale generations.

- Group repeated string labels from a unique inner-join build side by dictionary code. On 16 cores, single-process TPC-DS SF100 query 47 saved a median of 166 ms (7.0%) across three paired cold runs.

- Log distributed scheduling, worker membership, fragment outcomes and recovery as JSON on service stderr.

- Reuse the input memory reservation when the finest ROLLUP level only reorders columns. On single-process TPC-DS SF100 query 67 with 16 cores, this reduced elapsed time by 7.5% across three paired cold reads.

- Grouped queries now reserve memory for both the old and replacement hash indexes while resizing. If a final merge cannot fit, it can spill and retry without counting a group twice.

- Size each buffered ROLLUP level from its input rows and available query memory. This reduced single-process TPC-DS SF100 query 18 elapsed time by 31.6% in three paired cold runs.

- Number common table expressions by first appearance in each displayed plan so repeated EXPLAIN output is stable.

- Avoid spooling a repeated inner join when selective consumers can reduce their independent results to a much smaller set of rows.

- Deduplicate highly repetitive inputs before an INTERSECT DISTINCT when their projected columns have a small source domain.

- Use exact integer membership when its bitmap fits the query budget and costs less than the hash lookup it replaces. A selective inner join can also filter the preceding join’s build scan. In a single-process SF100 run, forwarding customer keys to the orders scan reduced TPC-H Q8 from 3.947 to 3.505 seconds.

- Fit selective integer join filters within the existing memory budget. On single-process TPC-H SF100 Q3 this reduced rows passed from the lineitem scan to the join by 96% and query time by 11%.
- Retain small Parquet decimal dictionaries through row-group scanning and expand their values in execution batches.

- Order adjacent eligible semi and anti joins by estimated surviving rows. Single-node SF100 TPC-H Q21 median wall time fell from 6.577 to 5.948 seconds.

- In a finite memory pool without scratch storage, use the smaller candidate input for eligible semi and anti joins when it fits. On single-node SF100 TPC-H Q21 with a 96 GiB pool, median wall time fell from 13.186 to 6.572 seconds.

- Add offline Goosefile check, plan and formatting commands, plus SQL session setting inspection and temporary overrides. Plans show declared settings. Files reject repeated `use` or duplicate `set` keys. Move application settings to `custom.<name>` because unknown keys now fail validation.

- Python resolves relative Iceberg warehouse paths from the Goosefile directory when opening a database or applying a workspace to a session.
- Count backing-store GETs and bytes across remote readers sharing a process cache.
- Reuse preaggregated join keys to filter a local dimension scan. On TPC-H SF100 Q10, the customer scan returns 3.88 million of 15 million rows and the final grouping can reuse verified unique keys.
- Keep known multi-scan progress totals through joins, shuffle stages and scan replays.

- Long-running CLI queries show scan progress, rows/s and MB/s on terminal stderr. Color terminals show an eight-second history of query CPU utilization alongside the numeric scan percentage.

- Estimate Parquet equality and IN filters from row-group statistics. EXPLAIN distinguishes the estimated distinct count from its upper bound when groups overlap.

- Remove implicit catalog and cloud credential fallbacks from secret definitions, including the env, file and credential_chain providers. Trusted remote Goosefile loading accepts a scoped secret in a local file selected with GOOSE_WORKSPACE_AUTH_FILE.
- Distributed stages default to each worker’s memory budget. A job or session can impose a lower limit. The job profile reports the dispatched and effective limits by stage. Upgrade coordinators and workers together for the new stage reply format.
- Resolve bare date units in `DATE_ADD` the same way as in `DATEADD`, even when a column has the same name.
- Evaluate `AND` and `OR` with untyped NULL operands using SQL three-valued logic.
- Add LEFT and RIGHT for taking a Unicode prefix or suffix by character count.
- Submit remote SQL in the background with `goose sql --detach` and use `goose job` to list jobs, inspect status, wait, cancel or read results.
- Load layered TOML settings for SQL and serve. Select named coordinator connections with `--connection` and inspect client settings with `goose config show`. Bare `goose` shows usage; `goose sql` opens a terminal session or reads piped SQL. Use `goose sql` for piped input. Query timing (including `.timer`) goes to stderr in every output format. The REPL accepts `?` for help, and an invalid statement start points to the offending SQL. Shared deployment files keep the SQL database and workspace under `[client]` and server defaults under `[server]`.
- Create and populate Iceberg tables by name on local and object-store catalog mounts using `CREATE TABLE`, `CREATE TABLE AS` and `INSERT`.
- Use `REGISTER TABLE … USING ICEBERG LOCATION` to give an existing Iceberg table a SQL name in a local or object-store warehouse. Queries by that name read the table revision selected during planning.

- Report ambiguous scalar function overloads as T0202 with their candidate signatures. Text, byte and JSON accessors preserve NULL results for untyped NULL arguments.

- Treat all NaN values as equal and greater than positive infinity in SQL comparisons, membership tests and joins. Floating-point range filters can retain more row groups and files when their NaN counts are unknown.

- Wait up to 200 ms for a busy metadata cache reader. Object-cache metrics report how many metadata and scan reads fall back to the backing store under read pressure.
- Read an Iceberg manifest with the length the manifest list records, so a scan no longer probes each manifest before reading it; the manifest list itself has no size source in the table metadata and keeps its probe.
- Apply backpressure when another live shuffle stream holds worker memory needed by an incoming frame. After 15 seconds without additional capacity, an unfunded input reports the memory error and the exchanges holding bytes.

- Read S3-compatible OSS using an ECS instance RAM role with automatic credential refresh and virtual-hosted bucket addressing.
- Select AWS environment credentials with `auth = aws_chain()` and `sources = ["env"]` in a trusted Goosefile secret.
- Read an Iceberg data file's Parquet footer with the length the manifest already records (`file_size_in_bytes`) instead of probing the object first, which removes one `HEAD` per data file from a scan; a manifest that records `0` still probes.
- Resolve an Iceberg table's current metadata in two object-store requests instead of five: the directory listing already names the newest metadata file, so `version-hint.text` is only read when the listing is ambiguous (no versioned name, or several entries share the highest version, where the hint is the tie-break), and discovery hands the metadata it parsed to the reader instead of letting it re-read the same object.
- Charge parallel operator work to its submitting operator in local query profiles, with named hash build phases.
- Show the widest parallel driver completion spread and its last driver in distributed profiles. Fragment phase totals report the wait after driver zero finishes.
- Capture a local query with `goose profile` to inspect operator CPU time, driver waits and sampled stacks on a common execution window.
- Export an offline operator profile with `goose sql --profile --export FILE`. View live or saved local captures offline with exact operator wait summaries and a size-bounded timeline. Share HTML reports with `--no-sql` or export a static SVG.

- Import `pygoose` without pulling in the coordinator HTTP client (`http.client`, `ssl`, `email`), and load the native library at import so a wrong glibc or a missing dependency fails with the library path instead of at the first query. Measured on one machine, `import` plus first-query CPU falls from 79.1 ms to 61.7 ms and the first query after import from 26.0 ms to 2.9 ms.
- Report planned compressed column-chunk bytes consistently for Iceberg and direct Parquet scans, including filter-only columns. Query history, progress reports, and the C ABI expose this count as `bytes_scanned`. Iceberg object-store prefetch uses the same physical columns.
- Bind CASE, COALESCE, IN lists, VALUES columns, and set-operation columns from all their original inputs. Decimal precision above 38 reports T0203 at the contributing operand.
- Bare `FLOAT` is double precision. `FLOAT(p)` selects single precision for 1–24 bits and double precision for 25–53 bits. Decimal type names require an explicit precision, and a missing precision is reported at the type name (T0107). `TIMESTAMP` and `TIMESTAMPTZ` accept bare declarations or explicit microsecond precision `(6)`. Literals and casts normalize UTC offsets and reject more than six fractional digits.
- Show executed operators, row estimates and observed metrics together in the default `EXPLAIN ANALYZE` tree. Use `EXPLAIN ANALYZE VERBOSE` for the physical plan and join search trace.

- Inline repeated scan CTEs so each consumer can push down its own filters and columns. Use `AS MATERIALIZED` to share an evaluation explicitly.

- Underline the SQL expressions responsible for CLI syntax and binding errors in local and coordinator sessions. Script errors point to the original file and line, and type conflicts label both expressions.

- Use jemalloc for Rust allocations on glibc Linux x86-64 and arm64. In three eight-thread SF10 Iceberg runs on x86-64, median idle RSS 30 seconds after Q18 fell from 591 MiB to 119 MiB. Other glibc architectures use glibc’s own arena and trimming defaults.
- Reuse idle threads between local result streams. Concurrent streams keep independent producers, so one slow reader can hold its batch without delaying another reader.

- Scan moderately sized Iceberg row groups in one task when enough groups survive pruning to keep all scan drivers busy.
- Use live Iceberg manifest row counts to admit safe group-key filter pushdown. Expose complete integer-domain bounds in both Iceberg and Parquet, including ranges as wide as the row count.

- Use Iceberg snapshot Theta statistics and small unpartitioned manifest bounds when planning queries. Verbose plans show when optional statistics could not be used.

- Rename the Python distribution and import to `pygoose` (`goose` is taken on PyPI); the CLI, the C ABI and the crate names stay `goose`. `python/pyproject.toml` now tracks the Cargo workspace version, and the release workflow refuses a tag that disagrees with either manifest.
- Build Linux release artifacts in `manylinux_2_28` instead of the runner image, so shipped binaries and wheels require glibc 2.28 rather than 2.39 and install on Debian 12 and Ubuntu 22.04.
- Publish to PyPI from the release workflow with `uv publish --trusted-publishing always`, and gate releases on installing the wheel and running a query inside Debian 12 and Ubuntu 22.04 containers.
- Expand analytical SQL with one-based array subscripts and slices (`v[1]`, `v[-1]`, `v[1:3]`) alongside zero-based JSON operators (`->`, `->>`), `MAP(keys, values)`, `FROM tbl` shorthand, trailing commas in `GROUP BY`/`ORDER BY`, `* RENAME` and `* ILIKE`, named `WINDOW` clauses, `LEFT`/`INNER`/`CROSS [LATERAL] UNNEST ... WITH ORDINALITY`, regex operators (`~`, `~*`, `!~`, `!~*`) and `REGEXP_EXTRACT` flags, `STRING_SPLIT`, `TYPEOF`, scalar `GENERATE_SERIES`/`RANGE`, `DATE_BIN`/`TIME_BUCKET` and signed compound intervals, `STDDEV`/`STDDEV_POP`/`VARIANCE`/`VAR_POP`/`CORR`/`COVAR_POP`/`COVAR_SAMP`/`MODE`/`PERCENTILE_DISC`, Iceberg `VERSION AS OF`, and equality-partitioned correlated `LIMIT` decorrelation.
- Extend Arrow C Data / IPC, Python, and TypeScript interop with dictionary array decoding, bulk `Utf8View`/`BinaryView` import, nested `Struct`/`List`/`LargeList`/`FixedSizeList`/`Map` → `Variant` mapping, `Date64`/`Time32`/`Time64`/`Duration`/`Float16`/`FixedSizeBinary` support, checked microsecond timestamp scaling, PEP 249 `cursor()` (`execute`, `executemany`), non-destructive bounded previews (`show`, `format_table`, `_repr_html_`), `.to_arrow()`/`.arrow()`, `.to_polars()`/`.pl()`, `.to_pandas()`/`.df()`, `.fetchone()`/`.fetchmany()`, `LazyFrame`/`RecordBatch`/dataframe-interchange registration, single-query local dataframe discovery, positional `?` and typed (`Decimal`, `date`, `datetime`, `UUID`, `list`) parameters, `RemoteSession.mount()`/`.unmount()`, and TypeScript nested `bigint` preservation with non-finite parameter validation.
- Accelerate storage scans and ETL writes with multi-file/Hive Parquet schema union and lossless numeric widening, split-block Bloom filter (`Sbbf`) row-group pruning, parallel single-file `COPY TO Parquet` row-group encoding, parallel `.gz`/`.zst` CSV/JSONL block parsing, streaming JSON arrays and multiline objects, CSV `escape`/`sample_size`/`all_varchar`/`null_padding` options, Iceberg nested root field-id and binary `Variant` decoding, GET-only HTTP `Range` probing, coordinator-scoped relative paths, integer-widening runtime filter pushdown, `.goose` catalog caching and predicate-first stripe reads, sharded hash joins with dictionary probing, parallel external sort merges, and `--scratch-dir` spill hints on memory exhaustion.
- Query HTTP coordinators with the zero-dependency Python, TypeScript and Go clients. Submit jobs, poll progress, cancel execution, and read exact 64-bit and decimal values.
- Delegate a verified caller JWT to Iceberg REST or exchange it for a catalog token or an S3 role session. Worker grants are scoped to their table or mount.

- Declare mounts, scoped credentials, settings, and the current database in a Goosefile. The CLI and Console can apply a workspace to each job. Configure the operator baseline with `goose serve --workspace` and reload it with `SIGHUP`.
- Submit SQL statements or semicolon-separated scripts to `POST /api/v1/jobs` (preflighting write access and returning the final statement's result). Fetch results separately as Arrow IPC, JSON, NDJSON, CSV, or TSV; cancel active jobs and export full CSV/JSONL results from the Console.
- Embed goose through `Database` and concurrent Copy-on-Write `Session` handles with instance-scoped `cache2` caching (`GlobalContext::fork_extensions()`), pure SQL + `$name` parameter binding (`Database::query` and `Session::query` -> pull-based `QueryStream`), lock-free `cancel()` / `progress()`, and no fluent `DataFrame` expression builder.
- Replace the C ABI with the 11-symbol C11 `goose.h` v2 interface (`goose_db_*`, `goose_session_*`, borrowed one-row `"+s"` Arrow Struct parameter binding, lock-free cancel and progress) and update the zero-dependency Python package (`goose.sql`, `goose.connect`/`Database`, `Session`, typed `params`, `apply_workspace`, `import_arrow_stream`, `cancel`, `progress`).
- Run local `goose sql` and the local REPL directly on `Database` + `Session` without constructing `ControlPlane`, sharing output rendering with remote Arrow IPC streams.
- Keep coordinator job and PGO state strictly in memory (`--state-dir`, `FileJobStore`, and `pgo_profiles.json` removed; disposable `<scratch-dir>/results` purged on startup; `X-Goose-Coordinator-Id` emitted on `/api/v1/jobs*`), and share pure in-memory adaptive PGO (`PgoProfileStore` + `SHOW PGO STATS`) across standalone `Database`/`Session`, `goose sql`, and `goose serve`.
- Drain active worker stage handlers deterministically on `CancelJob` / `ClearJob` before acknowledging, and report live lock-free stage, split, scan, and spill progress across local and distributed execution.
- Unify local and remote REPL prompts (`goose (local:.../...)> `, `goose (remote:.../...)> `) and `   ..> ` multiline SQL / `{ ... }` workspace continuation, add a 3-line cold-start guide on empty interactive sessions, `goose sql --init-workspace` / `.workspace init`, live `.connect` switching, and a flicker-free `>150 ms` `stderr` TTY progress bar.
- Isolate internal worker HTTP, reverse-TCP, direct-TCP, and split-stealing RPC authentication via `--cluster-token-file` (`GOOSE_CLUSTER_TOKEN_FILE`, `[auth].cluster_token_file`, projected standalone into Kubernetes worker pods), enforce fail-closed non-loopback `--http` and `--reverse-worker-bind` startup (adding ephemeral 256-bit `--dev-token` printed once to `stderr` and explicit `--insecure-no-auth`), and add stateless client authentication (`[[auth.tokens]]` static/SHA-256 entries, `HS256` HMAC JWT, and `RS256`/`ES256` OIDC + cached JWKS) alongside a `401` Web Console unlock modal and `POST /api/v1/admin/workers/{id}/drain`.
- Bind `JobRecord` (`owner_subject`, `tenant_id`), `idempotency_key`, and `ResultCache` entries to the verified `Principal`, enforce orthogonal compute-layer scopes (`query:read`, `query:write`, `cluster:admin`, including `sys.*` / `SHOW PGO STATS` and `X-Goose-Tenant` anti-spoofing), and clamp per-job `PrincipalQuota` limits (`max_memory_bytes`, `max_timeout_ms`, `max_scan_bytes`, and RAII `max_concurrency` `429`).

## [0.1.0] - 2026-11-27

### Execution Engine & Types

- Vectorized columnar execution with 64-byte aligned buffers, `Flat`, `Dictionary`, and `Constant` vectors, 16-byte `StringView` and `BinaryView`, binary `Variant`, lazy `SelectivityVector`, and `GooseFrame` wire encoding.
- Native `Binary` (`BYTEA`/`VARBINARY`/`BLOB`, `X'...'` hex literals, `OCTET_LENGTH`, `HEX`, `UNHEX`, strict UTF-8 validation on `CAST(... AS VARCHAR)`) and narrow/unsigned fixed-width integers (`Int8`/`TINYINT`, `Int16`/`SMALLINT`, `UInt8`/`UTINYINT`, `UInt16`/`USMALLINT`, `UInt32`/`UINTEGER`, `UInt64`/`UBIGINT`) with checked arithmetic, `Decimal(20, 0)` promotion for mixed signed/`UInt64` expressions, overflow-safe `SUM` over `UInt64`, order-independent `SUM(DISTINCT decimal)` with overflow checked on the final total, and bitwise operators (`&`, `|`, `^`, `<<`, `>>`, `~`).
- Three-stage fixed-point RBO/CBO optimizer with runtime filters and cross-run profile-guided cardinality estimates.
- Per-query `MemoryPool` budgets and optional LZ4 disk spill under `--scratch-dir` for external sort, radix hash aggregation, Grace hash join, `MEDIAN`, and `PERCENTILE_CONT`.

### SQL, Catalogs & Storage

- Direct reads over local paths, globs, partitioned directories, and object storage (`s3://`, `gs://`, `az://`, `http(s)://`) for `.goose`, Parquet, Apache Iceberg v2/v3, CSV, TSV, and JSONL/NDJSON, with Iceberg time travel and streaming `.gz`/`.zst` text input.
- Native `.goose` append-only single-file columnar multi-table database container (`BRSKDB01`) with dual 64-byte A/B atomic superblocks, trailing 64-byte `RootFooter`, per-column CRC32-verified blocks, multi-codec compression (`uncompressed`/`none`, `lz4`, `snappy`, `zstd`, `zstd(N)`, zero-copy local uncompressed reads, and `<= 64 KiB` compressibility probing), two-tier per-column multi-encoding (`Constant`/`Dictionary` zero-decode normalization plus `ForBitPack`, `DeltaBitPack`, `Rle`, and `ByteStreamSplit` with pre-decode `ScanByteBudget` checks on `logical_bytes`), byte-size-adaptive stripe splitting (`32 MiB` target, `8 MiB` column chunk, `2,048..=262,144` rows, `64 MiB` hard cap, `1,048,576` ceiling), column projection pushdown, zone-map stripe pruning, 1-RTT remote tail Range-GET catalog reads, distributed worker stage scans, persisted table write options, `read_goose(path [, table])`, `COPY (...) TO 'out.goose'`, and `SessionContext::open_goose`.
- Scoped secret management (`CREATE [OR REPLACE] [TEMP] SECRET`, `DROP [TEMP] SECRET`, `SHOW SECRETS`) supporting `TYPE` (`s3`, `aws`, `gcs`, `azure`, `r2`, `bearer`, `oauth2`, `iceberg`) and `PROVIDER` (`config`, `env`, `file`, `credential_chain`), pure-`std` AWS `credential_chain` INI/environment resolution, longest-prefix `SCOPE` matching with bucket-root unscoped grants, strict redaction in diagnostics/history, and confused-deputy isolation disabling OpenDAL ambient config and cloud metadata loading.
- Lazy catalog and dataset mounts (`ATTACH`, `DETACH`, `SHOW DATABASES`, `USE <alias>[.<namespace>]`, `SHOW TABLES [FROM|IN <alias>[.<namespace>]]`, `SET`) for `.goose`, directory, Iceberg REST (with `X-Iceberg-Access-Delegation: vended-credentials`), and `sample://`, plus 2- and 3-part SQL identifier qualification (`cat.ns.tbl.col`, `cat.ns.tbl.*`, `cat.ns.tbl.variant_col.field`).
- Unified SQL maintenance via `OPTIMIZE [TABLE | DATABASE] [<target>] [(<options>)]` covering local `.goose` compaction and local or distributed Iceberg data/manifest compaction, snapshot expiration, and orphan-file removal.
- Distributed streaming `COPY` writes to `.goose`, Parquet, Iceberg, CSV, and JSONL, bounded local `stdin` scans, virtual `filename` pruning, memory-budgeted `CREATE [OR REPLACE] TEMP|TEMPORARY TABLE` / `DROP [TEMP|TEMPORARY] TABLE`, general scalar expressions in `VALUES (...)`, parallel local/distributed `range()` and `generate_series()` table functions (`Int64` and `Timestamp` with `INTERVAL` steps), and multi-statement SQL scripts.
- Exploratory and analytical SQL: `SUMMARIZE`, static and dynamic `PIVOT`, `UNPIVOT`, `ASOF JOIN`, `NATURAL JOIN`, `LATERAL`, budgeted `UNNEST`, `QUALIFY`, `GROUP BY ALL`, `ORDER BY ALL`, `* EXCLUDE`/`EXCEPT`/`REPLACE`, filtered aggregates, HyperLogLog `APPROX_COUNT_DISTINCT`, and regex, temporal, and interval functions.
- Built-in deterministic, stateless O(1)-seek morsel-parallel sample datasets (`tpch`, `telemetry`, `market`) mounted by default as the read-only `sample` catalog (`sample.<dataset>.<table>`, with unshadowed `CALL tpch(n)` / `CALL sample_query(dataset, n)` fallback), plus custom-scale `sample://` catalog mounts (`ATTACH 'sample://tpch?sf=0.1' AS tpch`), sample table and metadata functions (`tpch()`, `sample()`, `tpch_queries()`, `sample_datasets()`, `sample_queries()`), pre-flight-checked `CALL dbgen(...)` / `CALL load_sample(...)` imports (into temporary memory tables, `.goose`, Iceberg, Parquet, or custom sinks across local and distributed coordinators), and 30 built-in analytical queries (all 22 TPC-H queries plus `telemetry` and `market`).

### Distributed Execution & Caching

- Stateless active-active coordinators and catalog-free workers with outbound reverse TCP streams by default, self-contained scan descriptors, and warm-aware single-stage execution with mid-flight split stealing.
- Virtual-bucket adaptive shuffle (`direct-tcp`, `object-store`, relay), built-in worker provisioners (`manual`, `webhook`), bounded pre-auth reverse worker handshakes (`64 KiB`) and connection caps (`256`), and scale-to-zero idle exit.
- Async query jobs with paged results, optional durable state storage, coordinator result caching, and orthogonal `cache2` L1 RAM / L2 NVMe sparse object block caching (`--cache-dir` or derived `<scratch-dir>/cache`) across `goose sql`, `goose serve`, `goose worker`, and `GooseSandbox`.

### Security, Protocols, CLI & Web Console

- Copy-on-write `RuntimeContext` layering (`InstanceBaseline` + isolated per-request HTTP/Jobs `SessionOverlay`), `ErrorCode::AccessDenied` (HTTP `403`) enforcement for confined runtime sessions, shared `--token` / `--token-file` authentication across HTTP and worker RPC, HTTP `Host`/`Origin`/`Content-Type: application/json` (`415`) CSRF and DNS-rebinding guards, server local path confinement (`--allow-local-paths` opens local paths only while preserving remote session SSRF and credential confinement), opt-in CORS, private/CGNAT/ULA/loopback/metadata SSRF protections, and minimal unauthenticated `/healthz` responses.
- Bootstrap SQL (`-i` / `--init <PATH_OR_URI>`, `GOOSE_INIT`, and `[server].init`) across `sql` and `serve`, interactive TTY `~/.gooserc` autoload (`--no-gooserc` opt-out), and atomic Unix `SIGHUP` baseline reload on `goose serve`.
- Prometheus `/metrics` exposition and in-memory `sys.*` cluster telemetry tables.
- Three-command `goose` CLI (`sql`, `serve`, `worker`) with positional `<WAREHOUSE>` / `sample://` / `<SQL>` shorthands, remote `--endpoint` streaming `/api/v1/jobs` execution with `Ctrl-C` cancellation and per-request `--init` + session context replay, clean machine-readable output (`table`, `json`, `jsonl`, `csv`), and an interruptible interactive TTY REPL with stderr startup summary, sample procedure/function completion, and session SQL `.help`.
- Embedded air-gapped six-page web console featuring live Sandbox Guardrails & Quick Connect (`/api/v1/cluster` `sandbox` posture), explicit client-side SQL Session Overlay inspection and reset, `cache2` L1 RAM / L2 NVMe tier diagnostics, Quick Jump (`Cmd/Ctrl+K`), a `"Sample TPC-H"` SQL snippet, and SQL-driven `ATTACH` and `.goose`/Iceberg `OPTIMIZE`.

### Embedded Rust, C ABI, Python & Packaging

- `SessionContext` and fluent Rust `DataFrame` API with native Apache Arrow C Stream import and export across all scalar, integer, `Binary`, `Decimal`, temporal, and `Variant` types.
- Deliverable `cdylib`/`staticlib` C sandbox (`crates/goose-dataframe/include/goose.h`) exporting seven C symbols (`goose_sandbox_*`, `goose_version()`) with configurable memory limit, thread count, scratch directory (enabling external spill and sandbox-owned `cache2` caching), and read-only SQL mode.
- Zero-dependency Python 3.10+ package (`python/`) wrapping `libgoose_dataframe` over the Arrow C Stream `PyCapsule` interface (`goose.connect`, `goose.Sandbox`, `QueryResult`, zero-copy PyArrow and Polars interop).
- Multi-architecture (`linux/amd64`, `linux/arm64`) `Dockerfile` (`GOOSE_INIT=/etc/goose/init.sql`) and GHCR release workflow, Kubernetes manifests (`goose-bootstrap` ConfigMap and optional auth secret), and release packaging for CLI binaries, C ABI archives, and Python source/wheel distributions with `SHA256SUMS`.
