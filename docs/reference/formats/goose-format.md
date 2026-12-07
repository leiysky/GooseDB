# Native `.goose` Format

`.goose` is goose's append-only, single-file, multi-table columnar format with atomic commits, per-column codecs, zone maps, and `OPTIMIZE` compaction.

## Binary Layout & Commits

| Offset / Region | Size | Purpose |
| --- | --- | --- |
| `0..64` | 64 B | **Superblock Slot A** (version `1`, `generation`, `committed_len`, catalog span, CRC32) |
| `64..128` | 64 B | **Superblock Slot B** (alternating commit slot `(generation - 1) % 2`) |
| `128..catalog_offset` | variable | `4 MiB` compressed column stripe chunks with per-block CRC32 |
| `catalog_offset..committed_len - 64` | variable | LZ4 JSON catalog snapshot or incremental delta (`<= 64 MiB`) |
| `committed_len - 64..committed_len` | 64 B | **Trailing footer** (mirrors active superblock metadata + CRC32) |

- **Commits**: Appends stripe blocks, catalog segment, and footer (`sync_data()`), then alternates the active 64-byte superblock (`sync_data()`). Remote writes use conditional CAS (`write_if_match` / `write_if_not_exists`).
- **1-RTT remote open & incremental deltas**: Fetches the final `65,536` bytes in one Range-GET (falling back to superblocks A/B) and chains up to `16` delta segments (`<= 64 MiB`) before checkpointing a full snapshot.

## Stripes, Zone Maps & Read Path

- **Sizing**: `32 MiB` target stripe (`64 MiB` max), `8 MiB` column chunk, `2,048` min / `262,144` default / `1,048,576` max rows (`4,096`-aligned), `4 MiB` per-column CRC32 blocks.
- **Reads**: Prunes stripes via column `min`/`max` zone maps (omitted for `Variant` and `NaN` floats), checks scan budgets against chunk `logical_bytes` before decompressing, mounts local uncompressed plain frames directly via `pread`, and ships pre-pruned stripe descriptors to cluster workers.

## Per-Column Encodings, Codecs & Profiles

Bind per column (`ENCODING`/`COMPRESSION` or `'encoding.<col>'`/`'compression.<col>'`); table-level `COMPRESSION` sets the default codec (bare table `ENCODING` is rejected). Settings persist in container metadata across `INSERT` and `OPTIMIZE`. Explicit encodings reject incompatible types rather than falling back.

| Option | Physical Behavior | Applicable Types |
| --- | --- | --- |
| `auto` | `<= 64 KiB` sample probe | All |
| `plain` / `frame` | Flat, constant, or auto-dictionary (`<= 32,768` distinct, `ndv/len <= 45%`) | All |
| `dictionary` | Dictionary encoding | All except `Null` |
| `for` | Frame-of-Reference bit-packing | Integers, `Date32`, `TimestampMicros` |
| `delta` | Zigzag delta bit-packing (128-row mini-blocks) | Integers, `Date32`, `TimestampMicros` |
| `rle` | Run-length encoding | Integers, temporal, `Boolean`, `Decimal`, `Utf8`, `Binary` |
| `byte_stream_split` | Byte-transposed lanes | `Float32`, `Float64`, `Decimal`, `Int8`, `Int16`, `UInt8..UInt64` |

**Codecs**: `auto`, `uncompressed` (`none`), `lz4` (default), `snappy`, `zstd` / `zstd(1..=22)` (default `3`, `WindowLogMax = 22`).

| Profile | Encoding Strategy | Codec Strategy |
| --- | --- | --- |
| `fast_query` | Probes `for` & `rle` (`<= 50%` logical bytes) | `lz4`, or `uncompressed` if `lz4 > 95%` |
| `balanced` (default) | Probes `for`, `delta`, `rle` (`<= 85%`) & `byte_stream_split` (`<= 85%` compressed) | `uncompressed` if both `> 95%`; `zstd(3)` for `Utf8`/`Variant` or `zstd <= 90%` of `lz4`; else `lz4` |
| `compact_archive` | Same as `balanced` | `zstd(3)` unless both `lz4` & `zstd > 95%` |

```sql
CREATE TABLE metrics (
  id BIGINT NOT NULL ENCODING 'delta',
  ts TIMESTAMP NOT NULL ENCODING 'delta',
  val DOUBLE ENCODING 'byte_stream_split' COMPRESSION 'zstd(6)'
) WITH (PROFILE = 'compact_archive', COMPRESSION = 'lz4', TARGET_STRIPE_BYTES = 16777216) AS
SELECT id, NOW() AS ts, CAST(id % 100 AS DOUBLE) AS val FROM range(100000) AS t(id);
```

## Compaction (`OPTIMIZE`)

Reclaim unreachable stripes from overwrites or dropped tables (`DRY_RUN` previews without modifying the file):

```sh
goose app.goose "OPTIMIZE DATABASE (DRY_RUN)"
goose app.goose "OPTIMIZE DATABASE"
```
