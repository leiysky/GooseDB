# Open Table & File Formats

GooseDB reads and writes Apache Parquet, Apache Iceberg (v1–v3), CSV, TSV, and JSONL/NDJSON directly across local filesystems and object storage. For custom Rust format plugins, see [Storage Architecture](/architecture/storage).

Supported remote URI schemes: `s3://`, `s3a://`, `s3n://`, `gs://`, `gcs://`, `az://`, `azblob://`, `abfs://`, `abfss://`, `http://`, and `https://` (HTTP probes fall back to `GET Range: bytes=0-0` when `HEAD` returns `403`, `405`, or `501`).

## Apache Parquet

Query single files, globs (`*`, `?`, `**`), and Hive `col=val` partitioned directories directly as quoted table paths or via `read_parquet`:

```sql
SELECT * FROM './events/dt=2026-01-*/part-*.parquet' LIMIT 10;
SELECT filename, COUNT(*) FROM read_parquet('s3://bucket/logs/*.parquet', filename = true) GROUP BY filename;
```

- **Logical types**: Signed and unsigned integers, `DECIMAL(p, s)`, `UTF8`, `BINARY`, `BOOLEAN`, `FLOAT`, `DOUBLE`, `FLOAT16` (`→ Float32`), `DATE`, `TIMESTAMP(MILLIS|MICROS|NANOS)`, `INT96` (`→ TimestampMicros`), `TIME` (`→ Int64` microseconds), `UUID` (`→ Utf8`), and `JSON`, logical `VARIANT`, or nested `STRUCT` / `LIST` / `MAP` (`→ Variant`).
- **Pruning & late materialization**:
  - Skips row groups using min/max zone maps and split-block Bloom filters, and prunes pages through cached `ColumnIndex` and `OffsetIndex` metadata.
  - Pushes join runtime filters (including lossless integer-widened keys) and `LIKE` / `STARTS_WITH` prefix bounds into row-group and page pruning.
  - Evaluates predicates directly on dictionary codes before decoding payloads, projects accessed `Variant` struct leaves, and unions heterogeneous file schemas by column name with lossless numeric widening.
- **Write profiles & encodings**:
  - Parallel row-group writers target `64 MiB` row groups and `8 MiB` column chunks with dictionary encoding enabled by default on non-`Boolean`, non-`Null` columns.
  - `PROFILE` selects `fast_query` (`SNAPPY` + row-group stats), `balanced` (`ZSTD(3)` + page stats), or `compact_archive` (`ZSTD(3)` + page stats + `BYTE_STREAM_SPLIT` float fallback).
  - `COMPRESSION` accepts `auto`, `UNCOMPRESSED` / `NONE`, `SNAPPY`, `ZSTD[(1..=22)]`, `GZIP`, and `LZ4` / `LZ4_RAW`.

| Parquet `ENCODING` | Compatible GooseDB Column Types |
| --- | --- |
| `auto` / `plain` | All non-`Null` types |
| `dictionary` / `rle_dictionary` | All non-`Null` types except `Boolean` |
| `delta` / `delta_binary_packed` | Signed/unsigned integers, `Date32`, `TimestampMicros`, `Decimal(1..=18, s)` |
| `delta_length_byte_array` | `Utf8`, `Binary`, `Variant` |
| `delta_byte_array` | `Utf8`, `Binary`, `Variant`, `Decimal(19..=38, s)` |
| `byte_stream_split` | Integers, floats, `Date32`, `TimestampMicros`, `Decimal(1..=38, s)` |
| `rle` | `Boolean` |

## Apache Iceberg (v1–v3)

GooseDB reads Iceberg v1–v3 tables and writes v2 or v3 (default **v3**) over warehouse paths, directory Iceberg mounts, and Iceberg REST catalogs:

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

- **Persisted write properties**: Table properties under `goose.write.*` preserve `profile`, `compression`, per-column encodings/codecs, and stripe/row-group sizing across `INSERT` and `OPTIMIZE TABLE`.
- **Manifest pruning & row-level deletes**: Prunes manifests and data files across `identity`, `year`, `month`, `day`, `hour`, `bucket[N]`, and `truncate[W]` transforms. Scans lazily apply v2 positional and equality delete files as well as v3 Puffin Deletion Vectors (`deletion-vector-v1`).
- **Schema evolution & atomic commits**: Resolves columns by Parquet field ID, falling back to `schema.name-mapping.default` and column names across type promotions (`Int32 → Int64`, `Float32 → Float64`, `Decimal` widening, `Utf8 → Variant`). Supports v3 default values and row-lineage fields (`_row_id`, `_last_updated_sequence_number`), and retries remote compare-and-swap metadata commits up to 3 attempts.

## CSV, TSV & JSONL / NDJSON

Local scan drivers parse record-aligned blocks of plain, `.gz`, or `.zst` text in parallel. `read_json` (aliases `read_jsonl`, `read_ndjson`) accepts newline-delimited objects, multiline JSON objects, and JSON object arrays, and both CSV/TSV and JSON readers accept `-` (`stdin` up to `64 MiB`).

```sql
SELECT * FROM read_csv('./logs/*.csv.gz', delim = ',', header = true, nullstr = 'N/A', ignore_errors = true, filename = true);
SELECT * FROM read_tsv('./metrics.tsv.zst');
SELECT payload ->> 'route' AS route, COUNT(*) FROM read_json('./events.jsonl') GROUP BY ALL;
```

| Option | Applies To | Default | Notes |
| --- | --- | --- | --- |
| `delim` / `sep` | CSV, TSV | `,` / `\t` | Single-byte field delimiter (`'\t'` accepted) |
| `quote` | CSV, TSV | `"` | Single-byte quote character |
| `escape` | CSV, TSV | doubled quote | Single-byte escape character inside quoted fields |
| `sample_size` | CSV, TSV | `8192` | Maximum rows sampled during schema inference |
| `all_varchar` | CSV, TSV | `false` | Disable type inference and bind every column as `Utf8` |
| `null_padding` | CSV, TSV | `false` | Pad short rows with trailing `NULL` columns |
| `header` | CSV, TSV | `true` | `false` generates column names `column0`, `column1`, ... |
| `nullstr` / `null` | CSV, TSV | `""` & `"null"` | String or list of extra `NULL` markers (quoted strings in `Utf8` columns remain text) |
| `ignore_errors` | CSV, TSV, JSONL | `false` | Skip malformed records instead of aborting the scan |
| `filename` | Parquet, CSV, TSV, JSONL | `false` | Append virtual `filename` (`Utf8`) source path column |

Type inference samples up to `8,192` records (`2 MiB`) across up to 8 files, promoting nested JSON values and mixed-type JSON fields to `Variant`. Individual text records are capped at `16 MiB`.
