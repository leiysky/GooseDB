# DDL, DML & Maintenance

goose creates and drops tables, inserts or copies data, compacts storage with `OPTIMIZE`, and exposes `information_schema` across formats.

## Creating Tables & Session `TEMP`

```sql
CREATE [OR REPLACE] [TEMP|TEMPORARY] [ICEBERG] TABLE [IF NOT EXISTS] <name> (
  id BIGINT NOT NULL ENCODING 'delta',
  event_date DATE NOT NULL,
  payload VARIANT COMPRESSION 'zstd(6)'
)
[USING <format> | STORED AS <format>] [PARTITIONED BY (event_date)] [LOCATION '<path_or_uri>'] [WITH (<options>)];

CREATE [OR REPLACE] [TEMP|TEMPORARY] [ICEBERG] TABLE [IF NOT EXISTS] <name>
[(col_name <type> [NOT NULL | NULL] [ENCODING '<enc>'] [COMPRESSION '<codec>'], ...)]
[USING <format> | STORED AS <format>] [PARTITIONED BY (<cols>)] [LOCATION '<path_or_uri>'] [WITH (<options>)] AS <query>;
```

- **Defaults**: Schema-only creation defaults to `goose` (for `.goose` targets/mounts) or `Iceberg` (default `format_version = 3`, also `2`), supporting `Iceberg`, `goose`, `TEMP` memory, and custom format plugins. CTAS defaults to `goose` or `Parquet`, and typed CTAS checks column counts, casts types, and enforces `NOT NULL`.
- **Column modifiers**: `.goose`, Parquet, and Iceberg columns accept `ENCODING '<enc>'` and `COMPRESSION '<codec>'` (disallowed on `TEMP`, `CSV`, `JSONL`).
- **Session `TEMP` tables**: In-memory (`memory://<name>`) bounded by `--memory-limit`; disallow `LOCATION`, `USING`, `WITH`, and `PARTITIONED BY`. `CREATE TEMP TABLE`, `DROP TEMP TABLE`, and `CALL dbgen`/`load_sample(..., temp = true)` fail on `goose serve` (use `WITH` CTEs or mounted durable tables).

## `INSERT`, `COPY TO` & `COPY FROM`

```sql
INSERT INTO events (id, event_date, payload) VALUES (1, DATE '2026-01-15', PARSE_JSON('{"ok":true}'));
INSERT OVERWRITE events SELECT id, event_date, payload FROM staging_events;
COPY (SELECT * FROM './raw/*.csv' WHERE amount > 100) TO './out.goose' (FORMAT GOOSE, TABLE 'orders', PROFILE 'compact_archive');
COPY orders TO 's3://bucket/exports/orders/' (FORMAT PARQUET, PARTITION_BY (order_year), MODE OVERWRITE);
COPY orders FROM './custom/batch.bcol' (FORMAT bcol);
```

- `INSERT INTO` appends and `INSERT OVERWRITE` replaces; an optional column list must cover every target column and casts/reorders expressions to the target schema.
- `COPY ... TO` defaults to `MODE OVERWRITE` and infers format from `.goose`, `.jsonl`/`.ndjson`, `.csv`, else `Parquet`; `COPY ... FROM` requires a registered custom format plugin (`INSERT INTO ... SELECT * FROM read_<fmt>(...)` for built-in formats).
- `EXPLAIN [ANALYZE] [VERBOSE]` accepts `INSERT`, `COPY`, and `CREATE TABLE ... AS`. Submission rejects `EXPLAIN` for a column-only `CREATE TABLE` or a sample load. Executing a sink returns `(rows_written INT64, files_written INT64, bytes_written INT64, target UTF8)`.

## Storage & Sink Options

A column declaration accepts one nullability constraint. Writing both `NULL` and `NOT NULL` reports an error at the second constraint. In a per-column option such as `encoding."EventID"`, double quotes select the exact output column name.

Pass options via `WITH (...)`, `OPTIONS (...)`, `TBLPROPERTIES (...)`, or `COPY ... (...)`:

| Option | Aliases | Values / Scope |
| --- | --- | --- |
| `format` | — | `parquet`, `iceberg`, `jsonl` (`ndjson`, `json`), `csv`, `goose`, or custom format plugin |
| `table` | — | `COPY ... TO` with `FORMAT GOOSE`: physical table name in container |
| `profile` | `encoder_profile` | `fast_query` (`fast`), `balanced` (`default`), `compact_archive` (`compact`, `archive`) |
| `mode` | `write_mode` | `overwrite` (`replace`), `append`, `error_if_exists` (`error`) |
| `overwrite` | — | Bare flag or boolean |
| `location` | `path` | Destination path or URI |
| `partition_by` | `partition` | Column list (unsupported for `FORMAT GOOSE`) |
| `target_row_group_bytes` | `target_stripe_bytes` | Target row-group / `.goose` stripe size (`> 0`) |
| `target_column_chunk_bytes` | — | Target column chunk size (`> 0`) |
| `max_file_bytes` | `max_file_size_bytes` | Maximum output file size (`> 0`) |
| `row_group_rows` | `stripe_rows` | Row cap per row group / stripe (`.goose`: `1..=1_048_576`) |
| `'encoding.<col>'` | `encoding.<col>` | Per-column encoding for `.goose`, Parquet, Iceberg (disallowed on `CSV`, `JSONL`, `TEMP`; bare `encoding` rejected; see [Native `.goose`](/reference/formats/goose-format) & [Open Formats](/reference/formats/open-formats)) |
| `'compression.<col>'` | `compression.<col>` | Per-column compression override for `.goose`, Parquet, Iceberg |
| `compression` | — | Parquet/Iceberg: `auto`, `UNCOMPRESSED`/`NONE`, `SNAPPY`, `ZSTD[(1..=22)]`, `GZIP`, `LZ4`/`LZ4_RAW`; `.goose`: `auto`, `uncompressed`/`none`, `lz4`, `snappy`, `zstd[(1..=22)]` |
| `format_version` | `iceberg_format_version`, `iceberg_version` | Iceberg version: `2` or `3` (default `3`) |

Quote mixed-case columns as `'encoding."MixedCol"'`. Duplicate column + dotted overrides fail; per-column options persist in `.goose` metadata and Iceberg `goose.write.*` properties across `INSERT` and `OPTIMIZE`. Custom plugins accept up to 128 key-value options (`<= 1 KiB` key, `<= 64 KiB` value, `<= 1 MiB` total).

## `DROP TABLE` & `OPTIMIZE`

```sql
DROP [TEMP|TEMPORARY] TABLE [IF EXISTS] <name> [PURGE];
OPTIMIZE DATABASE [main] [(DRY_RUN)];
OPTIMIZE TABLE './warehouse/events' (ALL, TARGET_FILE_SIZE_MB 128, SORT_BY (event_date, id), RETAIN_LAST 5);
```

- `DROP TABLE` removes catalog metadata (`PURGE` or Workspace DSL `unmount` is required for directory-mounted tables; `PURGE` deletes owned files while refusing mount/warehouse roots, shared `.goose` files, and unowned locations).
- `OPTIMIZE` runs locally or fans out Iceberg data compaction across workers on `goose serve`, returning `(target UTF8, kind UTF8, files_before INT64, files_after INT64, bytes_before INT64, bytes_after INT64, dry_run BOOLEAN)`:

| Option | Default | Description |
| --- | --- | --- |
| `data` | `true` (if no phase set) | Rewrite fragmented data files / `.goose` tables |
| `manifests` / `expire_snapshots` / `remove_orphans` | `false` (`true` with `all`) | Rewrite Iceberg manifests, expire snapshots, or remove orphan files |
| `all` | `false` | Enable all four Iceberg phases |
| `dry_run` / `force` (`force_rewrite_all`) | `false` | Report impact only / rewrite all files |
| `target_file_size_mb` / `min_file_size_mb` | — | Size thresholds (MiB) |
| `profile` | `balanced` | `fast_query`, `balanced`, or `compact_archive` |
| `sort_by` | none | Sort columns (`(c1, c2)` or `'c1,c2'`) |
| `retain_last` / `older_than_secs` | `5` / none | Snapshot and orphan retention. Remote orphan cleanup defaults to 24 hours and enforces a minimum of one hour. |

Named Iceberg directory and REST catalog tables require catalog-aware maintenance. GooseDB rejects `OPTIMIZE` on those names.

## Catalog Introspection

```sql
SHOW CATALOGS;           -- SHOW DATABASES
SHOW SCHEMAS IN sample;  -- SHOW NAMESPACES FROM sample
SHOW TABLES [FROM lake.analytics];
DESCRIBE events;         -- or DESCRIBE 's3://bucket/events/*.parquet' / SHOW COLUMNS FROM events
SELECT table_catalog, table_schema, table_name, table_type FROM information_schema.tables WHERE table_catalog = 'sample';
```

Read-only `information_schema.schemata`, `tables`, and `columns` cover all mounts (`default` schema on flat mounts; `memory.default` for `TEMP` tables; writes are rejected).
