# Open Table & File Formats

GooseDB reads and writes Parquet, Iceberg v1–v3, CSV, TSV, JSONL, and custom formats over local paths and object storage.

Supported remote schemes: `s3://`, `s3a://`, `s3n://`, `gs://`, `gcs://`, `az://`, `azblob://`, `abfs://`, `abfss://`, `http://`, `https://` (HTTP probes fall back to `GET Range: bytes=0-0` when `HEAD` returns `403`/`405`/`501`).

## Apache Parquet

Query files, globs (`*`, `?`, `**`), and Hive `col=val` partitions directly or via `read_parquet`:

```sql
SELECT * FROM './events/dt=2026-01-*/part-*.parquet' LIMIT 10;
SELECT filename, COUNT(*) FROM read_parquet('s3://bucket/logs/*.parquet', filename = true) GROUP BY filename;
```

- **Types**: Signed/unsigned integers, `DECIMAL(p, s)`, `UTF8`, `BINARY`, `BOOLEAN`, `FLOAT`, `DOUBLE`, `FLOAT16` (`→ Float32`), `DATE`, `TIMESTAMP(MILLIS|MICROS|NANOS)`, `INT96` (`→ TimestampMicros`), `TIME` (`→ Int64` micros), `UUID` (`→ Utf8`), and `JSON` / logical `VARIANT` / nested `STRUCT`/`LIST`/`MAP` (`→ Variant`).
- **Pruning & reads**: Validates row-group zone maps and split-block Bloom filters (`Sbbf`), prunes `ColumnIndex`/`OffsetIndex` pages via cached metadata + runtime filters (including lossless integer-widened joins and `LIKE`/`STARTS_WITH` prefixes), evaluates filters on dictionaries before decoding, pushes `Variant` leaf accesses into struct projections, and unions schemas by column name with lossless numeric widening across heterogeneous files.
- **Writes**: Builds deterministic `WriterProperties` directly from schema widths and `fast_query` (`SNAPPY` + row-group stats), `balanced` (`ZSTD(3)` + page stats), or `compact_archive` (`ZSTD(3)` + page stats + `BYTE_STREAM_SPLIT` float fallback) profiles (`64 MiB` target row groups, `8 MiB` column chunks, dictionary enabled by default for non-`Boolean`/`Null` columns) and encodes row groups in parallel; validates per-column `ENCODING` (`auto`, `plain` non-`Null`, `dictionary`/`rle_dictionary` non-`Null` except `Boolean`, `delta`/`delta_binary_packed` integers/`Date32`/`TimestampMicros`/`Decimal(1..=18, s)`, `delta_length_byte_array` `Utf8`/`Binary`/`Variant`, `delta_byte_array` `Utf8`/`Binary`/`Variant`/`Decimal(19..=38, s)`, `byte_stream_split` integers/`Date32`/`TimestampMicros`/floats/`Decimal(1..=38, s)`, `rle` `Boolean`) and `COMPRESSION` (`auto`, `UNCOMPRESSED`/`NONE`, `SNAPPY`, `ZSTD[(1..=22)]`, `GZIP`, `LZ4`/`LZ4_RAW`).

## Apache Iceberg (v1–v3)

Reads v1–v3 tables and writes v2/v3 (default **v3**) from paths or Iceberg REST catalogs:

```sql
SELECT * FROM read_iceberg('s3://warehouse/sales/orders');
SELECT * FROM iceberg_scan('./warehouse/orders', snapshot_id = 48291042);
SELECT * FROM analytics.orders VERSION AS OF 48291042;

CREATE ICEBERG TABLE analytics.orders (
  order_id BIGINT NOT NULL ENCODING 'delta',
  order_date DATE NOT NULL,
  amount DECIMAL(15, 2) ENCODING 'byte_stream_split' COMPRESSION 'zstd(6)'
) PARTITIONED BY (order_date) LOCATION 's3://warehouse/analytics/orders'
WITH (FORMAT_VERSION = 3, COMPRESSION = 'snappy');
```

- **Persisted options**: Stores `goose.write.*` table properties (`profile`, `compression`, `column.<col>.encoding`, `column.<col>.compression`, sizing keys) across `INSERT` and `OPTIMIZE TABLE`.
- **Pruning & deletes**: Prunes manifests/files (`identity`, `year`, `month`, `day`, `hour`, `bucket[N]`, `truncate[W]`) and lazily loads v2 positional/equality deletes and v3 Puffin Deletion Vectors (`PFA1` / `deletion-vector-v1`).
- **Evolution & commits**: Maps `PARQUET:field_id` → `schema.name-mapping.default` → name (including nested `STRUCT`/`LIST`/`MAP` root/child field IDs and binary `Variant` groups; `Int32→Int64`, `Float32→Float64`, `Decimal`, `Utf8→Variant`), supports v3 `initial-default`/`write-default`, preserves `_row_id` / `_last_updated_sequence_number`, retries remote CAS commits up to 3 attempts, and preserves written data files on `ErrorIfExists` conflicts.

## CSV, TSV & JSONL / NDJSON

Local drivers can parse record-aligned blocks of plain or compressed text in parallel. `read_json` accepts newline-delimited objects, multiline objects and arrays of objects. The same formats can be read from standard input (`-`).

```sql
SELECT * FROM read_csv('./logs/*.csv.gz', delim = ',', header = true, nullstr = 'N/A', ignore_errors = true, filename = true);
SELECT * FROM read_tsv('./metrics.tsv.zst');
SELECT payload ->> 'route' AS route, COUNT(*) FROM read_json('./events.jsonl') GROUP BY ALL;
```

| Option | Applies To | Default | Notes |
| --- | --- | --- | --- |
| `delim` / `sep` | CSV, TSV | `,` / `\t` | Single-byte delimiter (`'\t'` accepted) |
| `quote` | CSV, TSV | `"` | Single-byte quote character |
| `escape` | CSV, TSV | doubled quote | Single-byte escape for quoted fields |
| `sample_size` | CSV, TSV | `8192` | Rows to sample during type inference |
| `all_varchar` | CSV, TSV | `false` | Read all fields as strings |
| `null_padding` | CSV, TSV | `false` | Fill missing trailing columns with NULL |
| `header` | CSV, TSV | `true` | `false` names columns `column0`, `column1`, ... |
| `nullstr` / `null` | CSV, TSV | `""` & `"null"` | Single string or list of extra NULL markers; a quoted field of a string column is always text |
| `ignore_errors` | CSV, TSV, JSONL | `false` | Skip malformed rows or invalid JSON lines |
| `filename` | Parquet, CSV, TSV, JSONL | `false` | Add virtual `filename` column |

Samples up to `8,192` records (`2 MiB`) across up to 8 files (JSONL promotes nested values and heterogeneous unions to `Variant`); max record `16 MiB`, `stdin` cap `64 MiB` with automatic `.gz`/`.zst` and delimiter detection.

## Custom Format Plugins

Register custom Rust format plugins (`[a-z0-9_-]`, 1–64 chars; cannot collide with built-in formats or `tsv`/`range`/`generate_series`) with extension and 64-byte magic probing; SQL supports `read_<driver>(...)`, `COPY ... (FORMAT <driver>)`, `CREATE TABLE ... USING <driver>` (`STORED AS <driver>`), `COPY ... FROM`, and distributed worker scans/sinks.

### Implementing a format driver

Implement `FormatDriver` in Rust and register it with the session's `FormatRegistry`. The driver supplies its name, extensions and `open_table`. If a suffix is ambiguous, implement `magic_probe_len` and `matches_location`. Use the validated locations, storage credentials and options in `FormatOpenContext` when constructing the source.

The returned `TableSource` owns the schema and the boundaries at which its files can be split. Resolve projections and pushed predicates against that schema. Plan the splits on the coordinator. For distributed reads, serialize enough information to locate each split and implement `decode_stage_source` with the worker's granted storage context. For a streaming source, honor the window budget and the consumer's stop signal. Collect batches from that same reader when implementing the vector-returning entry point.

For writes, implement `create_sink_writer` and return a `FormatSinkWriter` for one part. Its `write_batch` consumes batches and `finish` returns row and byte counts plus format metadata. Write local parts at the provided staging path. Return encoded data for a remote part so the sink can upload it and track rollback. Implement `commit_sink` to publish the validated parts with the format's conflict rules. A transactional format also owns its snapshot or root-pointer update and cleanup of its unpublished objects.
