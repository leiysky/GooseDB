# Storage and formats

All file, object-store and catalog access goes through `goose-io`. It implements the storage traits the engine calls (see [Execution engine](execution.md#storage-traits)), and it owns the cache, credentials and I/O scheduling. Keeping this in one crate means one place decides how bytes are read, cached and paid for, and the engine stays free of I/O dependencies.

## Workspace

A workspace describes where data lives and how to reach it: mounts, secrets and settings. It is written in a small language, in a `Goosefile` or typed in the REPL. `goose_io::workspace` compiles it into a `WorkspaceSpec`. The language is described in the [Workspace DSL reference](/reference/workspace-dsl).

A compiled workspace has a fingerprint, a `blake3` hash from `fingerprint()`, so two equal workspaces can be recognized.

A workspace runs under one of two postures (`WorkspacePosture`):

- `TrustedHost`: a local user's workspace. It may read host environment variables and files.
- `RemoteUntrusted`: a workspace submitted to a coordinator. Host environment and files are blocked, and outbound URLs are checked against SSRF; see [Security](security.md).

## Secrets and credentials

The secret registry (`SecretRegistry`) picks the secret for a path by the longest matching prefix of the secret's `scope`. AWS credentials are resolved by `goose_io::aws_credentials`.

OpenDAL's own ambient credential loading is disabled, including the cloud instance metadata service (IMDS). Credentials come only from the workspace.

Verified JWTs can be exchanged for table grants issued by a catalog:

- `auth.passthrough` forwards the token with RFC 8693 token exchange;
- `auth.oidc_sts` delegates it through an STS token exchange.

## Mounts

A mount makes a catalog or directory visible under a name. Mounts are resolved lazily, on first use. The mount registry (`MountRegistry`) supports these kinds:

- `goose`: a `.goose` database;
- `Directory`: a directory of files;
- `IcebergDirectory`: registered Iceberg tables in a warehouse on a local disk or in object storage;
- `IcebergRest`: an Iceberg REST catalog;
- `Sample`: generated sample data.

Sample datasets are generated on the fly by `SampleTableSource`, using the `SplitMix64` generator, which needs O(1) state per row.

### Iceberg directory catalogs

A directory catalog lets a query refer to an Iceberg table by its SQL name. The warehouse is the directory or object-store prefix that holds the registered tables. When planning a scan, GooseDB resolves the name to one metadata file, so a later commit can advance the table while the scan keeps its original revision.

The name index, `_goose_catalog/names.json`, maps each namespace and table name to a stable table identifier (UUID) and location. Each table has its own `current.json` file under that identifier. Publishing a new revision conditionally replaces this file, so two writers can advance different tables independently. If two writers start at the same revision of one table, only one can publish a different successor.

Named CREATE and CREATE TABLE AS write a unique metadata file before publishing the name. INSERT uses the metadata selected when the statement was bound, including its column IDs. Readers resolve subsequent queries through the per-table pointer. A conflict or a lost publication response can leave unreferenced files under the table directory. The writer preserves those files when it cannot establish which revision readers can see. For an existing table, REGISTER transfers publication to the catalog while preserving the imported metadata and data files.

On a local disk the writer locks the catalog file, checks its previous contents and atomically renames its replacement into place. On object storage the writer uses a conditional request with the object's version identifier (ETag). Renaming a table changes its name index entry. Dropping a table first marks its revision as dropped, which prevents an older writer from publishing to it.

## The native `.goose` format

`.goose` is GooseDB's own table format; its files start with the magic `GOOSEDB1`. The user guide is [Native `.goose` Format](/reference/formats/goose-format).

- The file has two 64-byte root slots, A and B, written alternately, so a crash during a write leaves the other one valid. A footer follows the data.
- On object storage, the table catalog sits at the end of the file and is read with one 64 KiB range request from the tail, when it fits.
- Column encodings:
  - `ForBitPack` and `DeltaBitPack`;
  - `Rle` and `ByteStreamSplit`;
  - `Frame`.
- Data is stored in stripes of about 32 MiB, each with a zone map. A *zone map* stores the minimum and maximum of each column, so a scan can skip stripes that cannot match.
- A scan byte budget (`ScanByteBudget`) limits how much a statement reads. On retry, the statement restores its position from a scan checkpoint.
- A sink lock (`SinkTargetLock`) stops two writers from writing the same target.
- `.goose` tables support `OPTIMIZE`.

## Parquet

Parquet reads go through the object store and the cache (see [Cache](#cache)). The reader:

- shares one page index cache (`PageIndexCache`) across scans;
- reuses a fresh local snapshot of an object on a worker (`local_snapshot`);
- decodes the footer of a small, already-resident object in place, without a second request;
- intersects fixed-width integer bounds before the scan starts;
- reads forward through bounded page windows, using the page index;
- coalesces adjacent page runs into one read;
- keeps compressed UTF-8 payloads as `StringView`s, bounded by the live bytes they cover;
- pushes down nested column paths written as literal object paths.

Nested Parquet and Iceberg columns are materialized late: only after a filter has selected rows.

## Iceberg

Iceberg tables of format versions 2 and 3 are read and written. Supported features:

- nested field projection by logical field, before physical leaf columns are resolved;
- deletion vectors;
- `goose.write.*` table properties;
- compaction;
- time travel.

### Iceberg planning statistics

After binding, each referenced table snapshot prepares its column statistics once. Two sources are used:

- A Theta sketch blob for the same snapshot can supply a distinct-count estimate. The value comes from its declared property or from bounded reads of the Puffin file.
- A single unpartitioned data manifest of at most 256 KiB can supply column ranges on its own.

Join ordering reads these statistics from memory. Execution can also bound the number of rows a scan returns, by summing the live data-file row counts from the manifest list or the loaded file entries. Group-key runtime filters use this bound to prove aggregate arithmetic cannot overflow before they skip groups.

Verbose plans report optional statistics that were skipped. Cancellation and query deadlines interrupt preparation.

## Text formats

CSV, TSV and JSON Lines files can be compressed with gzip (`.gz`) or zstd (`.zst`). Decompressed data is parsed in parallel.

The parser writes primitive, binary and `Variant` values directly into columns. In JSON Lines, sibling `Variant` leaves are emitted from one parse of the line.

## Other sources and sinks

- `goose_io::arrow_ipc` streams Arrow IPC without loss of types.
- `range()` and `COPY` are implemented here.
- Spill files are written here too; see [Memory and spilling](memory.md#spilling).

## Cache

Object-store access goes through `OpenDalObjectStore`, which pairs OpenDAL with a two-file cache (`cache2`): `metadata.cache` and `blocks.cache`. The cache is scoped per database host through `ContainerMemory::fork_database_host()`.

Concurrent requests for the same block are merged into one request (singleflight, via `asyncband`).

Cache behavior that protects warm data:

- Oversized scans cannot evict resident blocks that a worker owns.
- Replays of a fragment on a worker that does not own it do not fill the cache (`allow_scan_fill = false`).
- Asynchronous refills (`ScanRefill`) come in bounded batches, and concurrent cache reads and fills are bounded too.
- After the cache is reopened, stored object suffixes are revalidated.
- Parquet prefetch is armed (`arm_morsels`) only after scan ranges are assigned to workers.

The [caching and spill guide](/guide/caching-and-spill) covers configuration.

<a id="io-scheduling"></a>

## I/O scheduling

The host I/O scheduler (`goose_vector::io_scheduler::HostIoScheduler`) admits requests with byte-weighted fair sharing between tenants. It serves both synchronous and asynchronous callers.

Each of these has its own capacity:

- object-store requests;
- catalog and credential HTTP;
- each local device;
- shuffle sends;
- shuffle receives.

**Object-store transfers.** OpenDAL acquires admission per HTTP attempt, at the transport layer.

- Permits are released during retry backoff.
- `Retry-After` and query deadlines are honored.
- An interrupted multipart transfer is cancelled inside the transport, so the cleanup abort still has its upload handle. The abort has its own deadline.
- `Content-Range` bounds of responses are checked.
- Requests whose effect is uncertain, such as a write that may or may not have happened, are not retried.

**Cached reads.** A cached read takes admission only on an origin miss or a metadata revalidation.

- Footer reads are refilled concurrently as each object completes.
- Query deadlines pass through prefetch and cache waits.

**Local devices.** Cache tiers, positional reads, file sinks, native commits and spill share one queue per device.

**Shuffle.** A direct shuffle send releases its network slot once the frame is transferred. Incoming shuffle frames are admitted separately from control traffic, so a slow receiver cannot stall cancellation or heartbeats. A bounded worker queue serves bulk replies apart from control requests. Receive memory stays reserved from the frame's arrival through decoding and handoff.

**Metrics.** For each live resource, the metrics endpoint reports capacity, queued requests, transfers in flight, peak concurrency and total queue wait. It also reports counters for object-store shuffle, hedging and retries.

## Code entry points

- `crates/goose-io/src/workspace/`: workspace language.
- `crates/goose-io/src/secrets.rs`, `credentials.rs`, `aws_credentials.rs`, `delegation.rs`: secrets.
- `crates/goose-io/src/mounts.rs`, `sample/`: mounts and samples.
- `crates/goose-io/src/goose_db/`: `.goose` format.
- `crates/goose-io/src/parquet_reader.rs`, `parquet_reader/`: Parquet.
- `crates/goose-io/src/iceberg/`: Iceberg; `reader/statistics.rs` for planning statistics.
- `crates/goose-io/src/iceberg/directory_catalog.rs` and `directory_catalog/storage.rs` implement named revisions and conditional publication.
- `crates/goose-io/src/text_source.rs`, `text_stream.rs`: text formats.
- `crates/goose-io/src/opendal_store.rs`, `caching.rs`, `cached_reader.rs`: object store and cache.
- `crates/goose-vector/src/io_scheduler.rs`, `crates/goose-io/src/io_scheduler.rs`: I/O scheduling.
