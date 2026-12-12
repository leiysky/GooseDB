# Native `.goose` Format (v1)

`.goose` is GooseDB's single-file, multi-table columnar format. A file holds append-only column data, a FlatBuffers catalog, and two alternating root slots that make every commit atomic. This page is the v1 wire specification: every offset, tag and constant below matches the reader in `crates/goose-io/src/goose_db/` and the frozen fixtures in `crates/goose-io/tests/fixtures/goose_compat/`.

All integers are little-endian. Every checksum is CRC32 (IEEE, as computed by `crc32fast`).

## File Layout

A file is two 80-byte root slots, a data region, and, for each commit, a catalog segment followed by an 80-byte footer.

| Offset | Size | Contents |
| --- | --- | --- |
| `0..80` | 80 B | Root slot 0 (odd generations) |
| `80..160` | 80 B | Root slot 1 (even generations) |
| `160..` (`DATA_START`) | variable | Column data pages, page indexes and sidecars, then catalog segments |
| `catalog_offset..committed_len - 80` | `compressed_len` | Catalog segment of the committed generation |
| `committed_len - 80..committed_len` | 80 B | Footer: the committed root in footer layout |

Bytes past `committed_len` are ignored. They belong to an interrupted commit or a later truncated write.

### Root Slots

Writing a new file with its first table publishes a generation-1 snapshot. Adding a table to a previously committed empty catalog publishes a snapshot at the next generation. A root records one committed generation. Generation `g` is written to slot `(g - 1) % 2`, so the previous commit stays intact while the next one is published.

| Header bytes | Footer bytes | Field |
| --- | --- | --- |
| `0..8` | `72..80` | Magic `GOOSEDB1` |
| `8..10` | `60..62` | `version: u16`, always `1` |
| `10` | `62` | `catalog_codec: u8` (`0` uncompressed, `1` LZ4 block) |
| `11..16` | `63..68` | Reserved, must be zero |
| `16..24` | `44..52` | `incompat_features: u64` |
| `24..32` | `52..60` | `ro_compat_features: u64` |
| `32..40` | `0..8` | `generation: u64`, starts at `1` |
| `40..48` | `8..16` | `committed_len: u64` |
| `48..56` | `16..24` | `catalog_offset: u64` |
| `56..64` | `24..32` | `compressed_len: u64` of the stored catalog segment |
| `64..72` | `32..40` | `uncompressed_len: u64` of the FlatBuffers catalog |
| `72..76` | `40..44` | `catalog_crc32: u32` over the stored catalog bytes |
| `76..80` | `68..72` | Root CRC32 over every preceding byte of the root |

The header starts with the magic so a reader identifies the format from the front. The footer ends with it so a tail read identifies a complete commit.

A root is valid when `generation > 0`, `catalog_offset >= 160`, `catalog_offset + compressed_len + 80 == committed_len <= file length`, and `0 < uncompressed_len <= 64 MiB`. With `catalog_codec = 0` the stored length equals `uncompressed_len`; with `1` it is at most the LZ4 bound for `uncompressed_len`.

### Opening and Feature Negotiation

A reader decodes both slots and uses the valid root with the highest generation.

- A slot whose magic or root CRC fails is torn or unwritten. The reader falls back to the other slot.
- A slot whose CRC passes but which carries an unknown `version`, catalog codec, non-zero reserved byte, unknown `incompat_features` bit, or invalid bounds is fatal. The reader returns `DataCorruption` and never rolls back to the older slot, because that slot may describe data the newer commit already superseded.
- Unknown `ro_compat_features` bits allow reads. Appends, overwrites and `DROP TABLE` fail with `InvalidSql` and leave the file unchanged.

v1 readers understand no feature bits in either field. Bit `0` of `incompat_features` (`INCOMPAT_FEATURE_OUT_OF_LINE_BLOBS`) is reserved for out-of-line large values in `StripeBatch.blob_spans`; no v1 writer sets it. Any future change to how existing bytes are interpreted must allocate a new `incompat_features` bit so older readers fail explicitly instead of misreading data.

A remote open reads up to the last `512 KiB` (`REMOTE_TAIL_BYTES`). When the store serves suffix reads (`ObjectStore::try_read_suffix`, currently `http://` and `https://` URLs), one suffix range GET returns both the tail and the object length, so the open takes one round trip and no `HEAD`. Other stores return `None` there, and the reader issues a `HEAD` for the length and then a range GET of the same tail. The reader decodes the footer and, when it fits, the catalog segment from that tail. Each read outside the tail takes one more range GET: a catalog segment larger than the tail, a delta's base segments, or the root slots read when the tail does not end in a valid footer.

### Commits

A local commit appends data pages, the catalog segment and the footer, then calls `sync_data`. It then writes the root into its slot and calls `sync_data` again. A crash before the second write leaves the previous root as the newest valid slot. Remote commits upload the new object with a conditional write (`write_if_match`, or `write_if_not_exists` for a new object).

## Catalog

The catalog is a FlatBuffers buffer with file identifier `GSDB` and root table `CatalogSegment`. Readers verify the buffer once and then read fields in place, so opening a file does not copy the catalog into owned structures. The schema is `crates/goose-io/src/goose_db/catalog.fbs`.

### Segments and Delta Chains

A `CatalogSegment` is either a snapshot or a delta.

- A snapshot lists every live table in `tables`.
- A delta names its predecessor in `base` (a `CatalogSegmentRef` with offset, lengths, CRC32 and codec) and carries `ops`.
- Delta operations are `PutTable` (`1`), `DropTable` (`2`) and `AppendStripes` (`3`). `AppendStripes` adds a `StripeBatch`, merged column summaries, and row and byte counts to an existing table.

An append usually commits a delta, so the commit writes only the new stripes and a small segment. A chain holds at most `16` deltas (`MAX_CATALOG_DELTA_CHAIN`) and at most `64 MiB` of uncompressed catalog bytes. The next commit after either bound writes a full snapshot, which is a checkpoint that resets the chain to depth `0`.

### Catalog Compression

A segment of at most `64 KiB` is stored uncompressed (`catalog_codec = 0`), so readers use it without a decompression step. A larger segment is stored as one LZ4 block (`catalog_codec = 1`) when LZ4 saves at least 15% of its bytes; otherwise it is stored uncompressed.

### Tables

`TableEntry` holds the table name, `Schema`, `next_stripe_id`, `total_rows`, `total_storage_bytes`, a `StripeBatch`, one `TableColumnSummary` per column, `TableWriteOptions`, key-value `metadata`, and `sort_keys`.

- `SortKey` names a column by `Field.id` with `descending` and `nulls_first` flags. It records a declared clustering order.
- `TableColumnSummary` holds `null_count`, `storage_bytes`, `logical_bytes`, encoded `min_scalar` and `max_scalar`, an exact distinct count when every stripe knows one, and `hll_registers`. The registers are a 1,024-register HyperLogLog sketch (`p = 10`, one byte per register) merged across stripes by element-wise maximum, so the planner estimates distinct counts without reading data.
- `TableWriteOptions` records the `profile`, default `compression`, `target_stripe_bytes`, `target_column_chunk_bytes`, `stripe_rows`, per-column `column_options` and `page_rows`. These are advisory hints for later writes. Readers warn on unknown values and always use the page row counts stored in `PGI1`.

### Stripe Batches

`StripeBatch` stores the stripes of one table or delta as a column-major structure of arrays. For `S` stripes and `C` columns, chunk `(stripe, column)` has index `column * S + stripe`. Fixed-size vectors verify in constant time and compress well.

| Field | Length | Contents |
| --- | --- | --- |
| `stripe_ids`, `stripe_rows` | `S` | Stripe identifiers and row counts |
| `uncompressed_len`, `logical_bytes`, `null_count` | `S * C` | Decoded page bytes, in-memory bytes the reader charges before decoding, NULL rows |
| `distinct_kind`, `distinct_value` | `S * C` | `Unknown` (`0`), `Exact` (`1`) or `Approximate` (`2`) distinct count |
| `paged_data_offset`, `paged_data_len` | `S * C` | Byte span of the chunk's pages |
| `paged_page_index` | `S * C` | `BlockSpan` of the chunk's `PGI1` page index |
| `paged_page_count`, `paged_physical_type` | `S * C` | Page count and `PhysicalType` |
| `min_scalars`, `max_scalars` | `PackedBytePool` | Stripe zone-map bounds |
| `dict_spans`, `fsst_spans`, `zstd_dict_spans` | sparse | `IndexedBlockSpan` sidecars sorted by chunk index |
| `blob_spans` | sparse | Reserved; never written by v1 |
| `chunk_metadata` | sparse | `IndexedKeyValue` entries sorted by chunk index |
| `bloom_spans`, `page_dict_mask_spans` | sparse | Optional skip indexes (field IDs 23 and 24, see [Skip Indexes](#skip-indexes)) |

Field IDs 19, 21 and 22 of `StripeBatch` are retired, deprecated slots that keep later fields at their IDs. Field 19 was never written. Fields 21 (`page_dict_masks`) and 22 (`bloom_filters`) held skip indexes inline in the catalog in earlier files; readers ignore any bytes they still carry.

`BlockSpan` is a 24-byte struct: `offset: u64`, `compressed_len: u32`, `uncompressed_len: u32`, `crc32: u32` over the stored bytes, and a zero `reserved: u32`. `IndexedBlockSpan` prefixes it with `chunk_idx: u32` and a reserved `u32`.

`PackedBytePool` stores `N` byte strings as `offsets` (`N + 1` entries) and `data`. An empty slice means the chunk has no bound. Each bound starts with a tag: `1` Boolean, `2..=5` `Int8..Int64`, `6..=9` `UInt8..UInt64`, `10` `Float32`, `11` `Float64`, `12` `Utf8`, `13` `Binary`, `14` `Date32`, `15` timestamp in Unix nanoseconds, `16` `Decimal128`. For UTF-8 and binary values longer than `64` bytes, the lower bound is a prefix tagged `17` or `18`. The upper bound increments the rightmost prefix byte or Unicode scalar that can advance within 64 bytes and drops the rest. It uses tag `12` or `13`. If no successor fits, the writer omits the upper bound. Legacy upper tags `19` and `20` remain unknown bounds. Bounds are omitted for columns holding NaN, for `Variant` and `Null` columns, and for timestamps outside the nanosecond range.

### Skip Indexes

Skip indexes live in the data area, so the catalog size depends only on the schema and the stripe count. `bloom_spans` and `page_dict_mask_spans` are sparse `IndexedBlockSpan` tables sorted by chunk index; a chunk without an index has no entry. Each span is stored uncompressed (`compressed_len == uncompressed_len`) with a CRC32 of its bytes. A chunk's page-level dictionary bitmap immediately follows its `page_index` (outside the `[data .. page_index]` whole-column window for unfiltered scans, yet contiguous with `[dict .. page_index]` for single-request filtered metadata reads), while a stripe's Bloom filters follow its column chunks in column order so planning can read them in one batch. Neither field sets an `incompat_features` bit, so a reader that predates them reads the file identically. A reader ignores the segment's skip indexes when their chunk indices repeat, decrease or fall outside the batch. A reader treats a span outside the committed data, a length outside the bounds below, a checksum mismatch or an entry whose size does not match its column as an absent index, and then reads every page or stripe.

| Field | Written for | Entry layout |
| --- | --- | --- |
| `page_dict_mask_spans` | Dictionary-encoded chunks with at least 2 pages and at most `4 KiB` of bitmap | `rows * ceil(page_count / 8)` bytes, code-major, where `rows` is the dictionary length (up to `4,096` codes) or a power-of-two bucket count of at least `64` that is smaller than the dictionary; code `c` maps to row `c` or `c & (rows - 1)`. Bit `p % 8` of byte `row * ceil(page_count / 8) + p / 8` is set when page `p` holds a code of that row. |
| `bloom_spans` | `INTEGER`, `DATE`, `BIGINT`, `UBIGINT`, `DECIMAL`, `VARCHAR` and `VARBINARY` chunks with at least `1,024` non-null values and up to `262,144` distinct values (at least `32` for dictionary chunks or `2` otherwise) | 8-byte header (`version = 1`, `hash = 1`, two zero bytes, little-endian `u32` block count from `1` to `8,192`), then the blocks: 32 bytes each, eight little-endian `u32` words. |

Planning reads a stripe's Bloom filters only to probe an equality or `IN` predicate. A scan reads a chunk's page-level dictionary bitmap only for a dictionary column filtered by predicates that reject NULL, in the same batched read as the column's dictionary and page index. Opening a file, `COUNT(*)`, unfiltered scans and predicates that can select NULL read neither index.

Each distinct non-null value is hashed with XXH3-64 (seed `0`) over its little-endian `i64` (`INTEGER` and `DATE` values widened to 64 bits), `u64` or `i128` decimal mantissa, or over its raw UTF-8 or binary bytes. Hash `h` selects block `((h >> 32) * block_count) >> 32`. Word `i` of that block sets bit `((h as u32) * SALT[i]) >> 27` (wrapping `u32` multiply), with `SALT = [0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31]`. Writers size the filter at 10 bits per distinct value.

## Types

Every column has one of seven physical types and an optional logical type. The physical type fixes how page bytes are laid out; the logical type restores the SQL type.

| `PhysicalType` | Tag | Stores |
| --- | --- | --- |
| `Null` | `0` | No values |
| `Boolean` | `1` | Bits |
| `Int64` | `2` | Signed 64-bit integers |
| `UInt64` | `3` | Unsigned 64-bit integers |
| `Float64` | `4` | IEEE 754 binary64 bit patterns |
| `Int128` | `5` | Signed 128-bit integers |
| `Binary` | `6` | Byte strings |

| SQL type | Physical type | `LogicalType` |
| --- | --- | --- |
| `Int8`, `Int16`, `Int32` | `Int64` | `LogicalInt { bit_width: 8/16/32, is_signed: true }` |
| `UInt8`, `UInt16`, `UInt32` | `Int64` | `LogicalInt { bit_width: 8/16/32, is_signed: false }` |
| `Int64` | `Int64` | none |
| `UInt64` | `UInt64` | none |
| `Float32` | `Float64` | `LogicalFloat { bit_width: 32 }` |
| `Float64` | `Float64` | none |
| `Date32` | `Int64` | `LogicalDate`: days since 1970-01-01 |
| `TimestampMicros` | `Int64` | `LogicalTimestamp`: Unix nanoseconds, optional `timezone` |
| `Decimal(p <= 18, s)` | `Int64` | `LogicalDecimal { precision, scale }` |
| `Decimal(p > 18, s)` | `Int128` | `LogicalDecimal { precision, scale }` |
| `Utf8` | `Binary` | `LogicalUtf8` |
| `Binary` | `Binary` | none |
| `Variant` | `Binary` | `LogicalVariant` |
| `Null` | `Null` | none |

- `LogicalTimestamp` values are stored as `Int64` Unix nanoseconds, which cover 1677-09-21 to 2262-04-11. A column chunk holding a timestamp outside that range, such as `0001-01-01`, is written as `Frame` pages that keep microseconds, and its stripe has no `min`/`max` bounds.
- `LogicalExtension { name, metadata }` lets a reader that does not know `name` read the column as its physical type.
- `LogicalList`, `LogicalStruct` and `LogicalMap` are reserved schema placeholders. v1 readers reject them.

## Paged Column Chunks

Every column chunk uses one layout: a run of pages, optional sidecars, and a `PGI1` page index written last. Pages of all columns in a stripe cover the same row ranges, so a reader prunes or decodes a page range across columns without per-column row mapping.

```text
paged_data_offset
│ page 0 │ page 1 │ … │ page n-1 │ dict? │ fsst? │ zstd_dict? │ PGI1 page index │
```

Each page is compressed on its own and checksummed in its index entry. A reader can fetch, verify and decode any single page.

### `PGI1` Page Index

The index is a 16-byte header followed by one variable-length entry per page.

| Header bytes | Field |
| --- | --- |
| `0..4` | Magic `PGI1` |
| `4..6` | `version: u16 = 1` |
| `6..8` | `fixed_entry_bytes: u16 = 26`; readers skip any extra fixed bytes a later version appends |
| `8..10` | `incompat_flags: u16`; bit `0` is `PAGE_INDEX_INCOMPAT_SUB_BLOCKS` |
| `10..12` | `compat_flags: u16`; ignored by v1 readers |
| `12..16` | `page_count: u32`; must equal `paged_page_count` |

| Entry bytes | Field |
| --- | --- |
| `0..4` | `rel_offset: u32` from `paged_data_offset` |
| `4..8` | `compressed_len: u32` |
| `8..12` | `uncompressed_len: u32`; at most `64 MiB` except for `SubBlocks` pages |
| `12..16` | `crc32: u32` over the stored page bytes |
| `16..20` | `num_rows: u32`, at least `1` |
| `20..24` | `null_count: u32` |
| `24` | `PageEncoding` |
| `25` | `PageCodec` |
| `26..28` | `stats_len: u16` |
| `28..28 + stats_len` | Stats TLV records |

A v1 reader rejects any `incompat_flags` bit other than bit `0` with `DataCorruption`. The writer sets bit `0` exactly when the chunk has a `SubBlocks` page.

Each stats record is `kind: u8`, `len: u16` and `len` payload bytes. Readers skip unknown kinds.

- `STAT_KIND_MINMAX = 1` holds page bounds: a bound tag, then the values. Tags are `1` `I64`, `2` `U64`, `3` `I128`, `4` `F64` bits, `5` Boolean (two bytes), and `6` byte strings (`truncated_flags: u8`, then `len: u16` and bytes for the lower and upper bound). Byte bounds keep at most `64` bytes; a truncated side sets bit `0` (lower) or bit `1` (upper) of `truncated_flags`, and readers prune with byte bounds only when no side is truncated. Timestamps use nanoseconds and narrow decimals use the `I128` tag.
- `STAT_KIND_SUB_BLOCKS = 2` lists the sub-blocks of a `SubBlocks` page: `count: u16`, then `count` 21-byte entries of `rel_offset`, `compressed_len`, `uncompressed_len`, `crc32` and `num_rows` (each `u32`, relative to the page) and `codec: u8`.

### Sidecars

| Sidecar | Contents |
| --- | --- |
| `dict` | Stripe dictionary for `DictBitPack` pages. Integers: `count: u32`, then `count` `i64` values. Byte strings: `count: u32`, then `len: u32` and bytes per entry. |
| `fsst` | FSST symbol table: `nsyms: u8` (at most `255`), then `len: u8` (`1..=8`) and symbol bytes per symbol |
| `zstd_dict` | Raw Zstd dictionary for `ZstdDict` pages |

Each sidecar is a `BlockSpan` in the matching sparse `StripeBatch` vector, stored uncompressed and verified by CRC32 before use.

### Page Layout

Every decompressed page except `Frame` and `SubBlocks` pages starts with a null header.

| Mode byte | Meaning | Following bytes |
| --- | --- | --- |
| `0` | No NULL rows | none |
| `1` | Every row is NULL | none; the page has no body |
| `2` | Some rows are NULL | `ceil(num_rows / 8)` validity bytes, bit `i % 8` of byte `i / 8` set for a valid row |

Bit-packed lanes store values of `bw` bits each, least-significant bit first, starting at bit `0` of the first byte. `bw = 0` stores no bytes.

| `PageEncoding` | Tag | Body after the null header |
| --- | --- | --- |
| `Constant` | `0` | One value: 8 bytes (`Int64`, `UInt64`, `Float64` bits), 16 bytes (`Int128`), 1 byte (`Boolean`), or `len: u32` and bytes (`Binary`). No body when every row is NULL. |
| `Plain` | `1` | `num_rows` fixed-width values (8 bytes; 16 for `Int128`; `Float32` widened to `Float64` bits), a bitmap in null-header bit order for `Boolean`, or byte strings: `min_len: u32`, `bw: u8`, packed `len - min_len` lanes, then the concatenated bytes |
| `ForBitPack` | `2` | `min: i64` (`u64` for `UInt64`), `bw: u8`, packed `value - min` lanes |
| `DeltaBitPack` | `3` | `first: i64`, `bw: u8`, packed zigzag deltas for rows `1..num_rows` over the whole page |
| `Rle` | `4` | `runs: u32`, `values_len: u32`, the run values as a `ForBitPack` body, then one LEB128 `run_len - 1` per run |
| `DictBitPack` | `5` | `bw: u8`, packed dictionary codes into the `dict` sidecar |
| `Fsst` | `6` | Byte-string layout of `Plain` over FSST-compressed rows; `0xFF` escapes a literal byte |
| `Frame` | `7` | A single-column `GooseFrame` of the page's rows in the in-memory vector layout, with its own validity |
| `SubBlocks` | `8` | Concatenated sub-blocks listed in `STAT_KIND_SUB_BLOCKS`; each is a compressed `Plain` byte-string page with its own null header |
| `ByteStreamSplit` | `9` | `W` lanes of `num_rows` bytes; byte `b` of row `r` is at `b * num_rows + r`. `W = 8` for `Int64`, `UInt64` and `Float64`, and `W = 16` for `Int128`. |

NULL rows hold an unspecified value in fixed-width bodies; the null header decides validity. `Plain` fixed-width, `ForBitPack`, `DictBitPack`, `Fsst` and `ByteStreamSplit` pages decode any single row in constant time, so filtered scans decode only surviving rows. `DeltaBitPack`, `Rle`, `Frame` and `SubBlocks` pages decode sequentially.

`SubBlocks` pages hold large byte strings. When the rows of one page carry more than `1 MiB` of values, the writer splits the page into sub-blocks of at most `1 MiB` (`MAX_PAGE_SUB_BLOCK_BYTES`), or one row when a single value is larger. The page keeps the stripe's row ranges, while reads and decompression stay bounded by the sub-block size. A filtered scan fetches only the sub-blocks holding surviving rows.

| `PageCodec` | Tag | Stored bytes |
| --- | --- | --- |
| `None` | `0` | The decompressed page |
| `Lz4` | `1` | LZ4 block without a length prefix |
| `Zstd` | `2` | Zstd frame; level `3` unless the column requests `zstd(N)`; decoders cap the window at `2^22` bytes |
| `ZstdDict` | `3` | Zstd frame compressed with the chunk's `zstd_dict` sidecar |
| `Snappy` | `4` | Raw Snappy block |

Every codec must decode to exactly `uncompressed_len` bytes. A page whose compressed form would not be smaller is stored with codec `None`. The v1 writer never chooses `ZstdDict` on its own; readers support it for files that carry a Zstd dictionary.

## Writing

### Stripe Sizing

Rows are buffered per table and flushed as stripes.

| Bound | Default | Source |
| --- | --- | --- |
| Target stripe bytes | `64 MiB` | `TARGET_STRIPE_BYTES` |
| Target column chunk bytes | `16 MiB` | `TARGET_COLUMN_CHUNK_BYTES` |
| Hard stripe limit | `64 MiB` | A single row above it fails with `Overflow` |
| Rows per stripe | `2,048` minimum and `4,096`-aligned when a byte target flushes; `131,072` default maximum; `1,048,576` maximum | `STRIPE_ROWS` sets an exact count |
| Rows per page | `4,096` | `page_rows` write option (`1..=1,048,576`) |

Byte targets count fixed-width lanes, out-of-line string bytes and validity bitmaps, so they track the size the reader decodes.

### Encoding Selection

With `ENCODING 'auto'`, the writer encodes three sample pages, the first, middle and last page (only the first when the chunk has at most four pages), and keeps the smallest result. Outside `Frame` columns, constant and all-NULL pages always use `Constant`.

- **Integers, dates, timestamps and narrow decimals** compare `ForBitPack`, `DeltaBitPack`, `Rle` and, for low-cardinality data, `DictBitPack`. A dictionary is tried when the sample has at most `4,096` distinct values (`MAX_DICT_CARD`), fewer than half of 256 or more sampled rows are distinct, and the chunk has at least four rows per distinct value. `ForBitPack` wins near-ties by 2%; `fast_query` adds 3% to the `Rle` size.
- **Byte strings** use `DictBitPack` while no more than half of the first 512 valid rows are distinct and the stripe has at most `4,096` distinct values. Values averaging over `64 KiB` use `Plain` with `Lz4`. Otherwise the sample decides between `Plain` and `Plain` with `Zstd` (Zstd when at least 15% smaller). `Utf8` chunks with at least four pages, a sample of at least `4 KiB` and a Zstd ratio no better than 32% also try FSST, which wins when it is at most 90% of `Plain` and 105% of `Zstd`. FSST trains a 255-symbol table on up to `24 KiB` of sample strings.
- **`UInt64`** uses `ForBitPack`, or `Plain` when a page's value range needs all 64 bits.
- **Floats, booleans and wide decimals** use `Plain`. Floats and wide decimals default to `Lz4`; booleans default to no codec.
- **`Null` and `Variant`** use `Frame` with `Lz4`.

### Column Options

Bind encodings and codecs per column with `ENCODING` / `COMPRESSION` in `CREATE TABLE` or `'encoding.<col>'` / `'compression.<col>'` options. A table-level `COMPRESSION` sets the default codec. Options persist in `TableWriteOptions` across `INSERT` and `OPTIMIZE`. An explicit encoding rejects an incompatible column type with `InvalidSql` instead of falling back.

| `ENCODING` | Pages | Column types |
| --- | --- | --- |
| `auto` | Sampled as above | All |
| `plain` | `Plain` | All |
| `frame` | `Frame`; ordered types keep stripe `min`/`max` bounds | All |
| `dictionary` | `DictBitPack` when the stripe has at most `4,096` distinct values | All except `Null` |
| `for` | `ForBitPack` | Integers, `Date32`, `TimestampMicros`, `Decimal(p <= 18)` |
| `delta` | `DeltaBitPack` | Integers except `UInt64`, `Date32`, `TimestampMicros`, `Decimal(p <= 18)` |
| `rle` | `Rle` | Integers except `UInt64`, `Date32`, `TimestampMicros`, `Decimal(p <= 18)` |
| `byte_stream_split` | `ByteStreamSplit`, `Lz4` by default | Integers, floats, `Date32`, `TimestampMicros`, `Decimal` |

`COMPRESSION` accepts `auto`, `uncompressed` (or `none`), `lz4`, `snappy`, `zstd`, and `zstd(1)` through `zstd(22)`. `PROFILE` accepts `fast_query`, `balanced` (default) and `compact_archive`.

```sql
CREATE TABLE metrics (
  id BIGINT NOT NULL ENCODING 'delta',
  ts TIMESTAMP NOT NULL ENCODING 'for',
  val DOUBLE ENCODING 'byte_stream_split' COMPRESSION 'zstd(6)'
) WITH (COMPRESSION = 'lz4', TARGET_STRIPE_BYTES = 16777216) AS
SELECT id, NOW() AS ts, CAST(id % 100 AS DOUBLE) AS val FROM range(100000) AS t(id);
```

## Reading

Scans narrow the data they read in three levels before decoding rows.

1. **Stripes**: stripe `min`/`max` bounds and NULL counts in the catalog drop stripes that cannot match. A stripe Bloom filter also drops a stripe when every literal of a column `=` or `IN` (up to 64 values) predicate is absent. Each literal must convert exactly to the column type.
2. **Pages**: `PGI1` page bounds drop pages within the surviving stripes, and only the remaining byte ranges are fetched, coalesced across adjacent columns. A page-level dictionary bitmap also drops each `DictBitPack` page that holds no dictionary value passing the predicates.
3. **Rows**: predicates run on encoded pages. Filter columns decode first, and the remaining projected columns decode only the pages, sub-blocks and rows that survive.

Two encodings answer predicates without decoding values.

- **Dictionary masks**: a predicate on a `DictBitPack` column is evaluated once per stripe against the `dict` sidecar. When no dictionary value passes, the reader drops every `DictBitPack` page and every all-NULL page of the stripe before reading them, because each predicate in the mask also rejects NULL. If no page remains, the stripe is skipped without reading any data page. Predicates that can select NULL rows (`IS NULL`, `IS [NOT] DISTINCT FROM`, `OR ... IS NULL`) never use the mask, the page-level dictionary bitmap or the Bloom filter.
- **FSST**: equality and prefix `LIKE` compare the compressed bytes of each row with the compressed literal, so non-matching rows are never decompressed.

Before decoding, the reader charges a chunk's `logical_bytes` to the scan budget (`max_scan_bytes`) and to the per-scan memory window. Every page, sidecar and page index is verified against its CRC32. Any mismatch, unknown tag or inconsistent length fails with `DataCorruption`, except in the advisory skip indexes, which the reader ignores instead.

## Compaction (`OPTIMIZE`)

Overwrites, dropped tables and superseded catalog segments leave unreachable bytes in the file. `OPTIMIZE DATABASE` rewrites the live tables into a new file with one snapshot catalog; `DRY_RUN` reports the reclaimable bytes without changing the file.

```sh
goose app.goose "OPTIMIZE DATABASE (DRY_RUN)"
goose app.goose "OPTIMIZE DATABASE"
```

## Compatibility Corpus

`crates/goose-io/tests/fixtures/goose_compat/` holds frozen v1 files. The checks in `crates/goose-io/src/goose_db/compat_corpus.rs` assert their rows and their on-disk layout: root fields, catalog codec, delta chain depth, sort keys, HyperLogLog registers, page encodings, codecs, sidecars and checksums.

| Fixture | Covers |
| --- | --- |
| `v1_all_types.goose` | Every SQL type, NaN and `-0.0`, timestamps inside and outside the nanosecond range, narrow and wide decimals, inline, heap and over-64-byte strings, `Variant`, all-NULL pages |
| `v1_encodings_codecs.goose` | Every `PageEncoding` except `SubBlocks` and every `PageCodec`, with `dict`, `fsst` and `zstd_dict` sidecars, in 128-row pages |
| `v1_sub_blocks.goose` | A `SubBlocks` page and `PAGE_INDEX_INCOMPAT_SUB_BLOCKS` |
| `v1_catalog_lifecycle.goose` | An empty table, several stripes, a sort key, column HyperLogLog sketches, and a three-delta catalog chain |
| `v1_checkpoint_lz4_catalog.goose` | A checkpoint snapshot after a full delta chain, stored with `catalog_codec = 1` |
| `v99_unknown_version.goose` | Rejected: unknown root version |
| `v1_unknown_incompat.goose` | Rejected: generation 2 sets an unknown `incompat_features` bit while generation 1 stays valid |
| `v1_unknown_ro_compat.goose` | Readable; writes fail on an unknown `ro_compat_features` bit |
| `v1_unknown_pgi1_incompat.goose` | Opens, but scanning fails on an unknown `PGI1` incompatible flag |

A fixture is never regenerated to make a failing check pass. A new fixture is added by extending the corpus writer and running `GOOSE_REGENERATE_COMPAT_CORPUS=1 cargo test -p goose-io --lib compat_corpus`.

## Code Entry Points

- `crates/goose-io/src/goose_db.rs` and `goose_db/{root.rs,write.rs,scan/}`: roots, commits, opening, compaction and the scan path
- `crates/goose-io/src/goose_db/catalog.fbs` and `catalog.rs`: catalog schema, snapshots and delta chains
- `crates/goose-io/src/goose_db/paged/`: `PGI1`, page encodings, codecs, page pruning and decoders
- `crates/goose-io/src/goose_db/fsst.rs`: FSST symbol tables and encoded-domain predicates
- `crates/goose-io/src/goose_db/skip_index.rs`: page-level dictionary bitmaps and stripe Bloom filters
- `crates/goose-io/src/goose_db/stripe.rs`: stripe sizing and stripe writes
