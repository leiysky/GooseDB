# Caching, Memory Budgets & External Spill

GooseDB keeps local disk untouched by default unless you enable object caching (`--cache-dir`) or external spill (`--scratch-dir`).

## Directory Layout (`--scratch-dir` & `--cache-dir`)

When `--scratch-dir <DIR>` (`GOOSE_SCRATCH_DIR`) is configured, GooseDB derives disposable subdirectories (the control plane writes no durable job files):

| Derived Path | Purpose | Override |
| --- | --- | --- |
| `<DIR>/cache` | Two-tier sparse object block cache (skipped on Linux `tmpfs`/`ramfs` unless `--cache-dir` is explicit) | `--cache-dir` / `GOOSE_CACHE_DIR` |
| `<DIR>/spill` | Per-query LZ4 operator spill files | `GOOSE_SCRATCH_DIR` |
| `<DIR>/results` | Ephemeral oversized `SELECT` spills (`goose serve`; purged on startup) | — |

Omitting `--scratch-dir` and `--cache-dir` performs zero local disk writes (oversized coordinator results stay in `memory://job_<id>.parquet`).

## Two-Tier Object Cache

Splits cached files under `<cache_dir>/<scope>/` (or `<scratch_dir>/cache/` per embedded database) so scans never evict hot metadata:

| Cache File | Contents | RAM Share | Disk Share | Block Size |
| --- | --- | --- | --- | --- |
| `metadata.cache` | Parquet footers, PageIndex, Iceberg manifests, Puffin DVs | `cache_memory / 8` (default `32 MiB`) | `max(cache_disk / 8, 3 MiB)` | `128 KiB` |
| `blocks.cache` | Columnar data blocks | `0 B` (disk-only) | `cache_disk - hot_disk` | `256 KiB` |

| Flag | Env Var | Default | Notes |
| --- | --- | --- | --- |
| `--cache-dir` | `GOOSE_CACHE_DIR` | `<scratch-dir>/cache` (skipped on Linux `tmpfs`/`ramfs`) or off | Created on first miss (`0700`), closed warm on exit; explicit path works on any mount |
| `--cache-disk` | `GOOSE_CACHE_DISK` | `1GiB` (`min(1GiB, cgroup / 8)`) | Total disk capacity across both cache files |
| `--cache-memory` | `GOOSE_CACHE_MEMORY` | `256MiB` (`min(256MiB, cgroup / 4)`) | Managed cache RAM (`L1 = cache_memory / 8`) |

- **Versioned keys & singleflight**: Keys hash `(namespace, object_key, block_size, version)` (unversioned objects bypass cache); concurrent misses coalesce into one fetch and abort on mid-read mutation.
- When disk read slots are busy, metadata reads wait up to 200 ms and scan reads up to 1 s. Each tier permits up to 1,024 waiting readers.
- The `goose_object_cache_metadata_read_admission_fallbacks` and `goose_object_cache_scan_read_admission_fallbacks` counters count backing-store read batches started after at least one disk-cache lookup in the batch was rejected under pressure. Cold misses add zero. Multiple rejected blocks in one batch count once.
- `goose_object_cache_inner_get_requests` counts successful backing-store reads. `goose_object_cache_inner_bytes_transferred` counts the bytes those reads returned. Both include Iceberg table metadata discovery. To measure HTTP traffic across all attempts, including retries and partial responses, use the object server’s request and response-body counters. The s1 benchmarks use the change in its GET and Range response-body byte totals over each run.
- **Metadata leases & recovery**: Remote object stores memoize up to `4,096` object metadata leases for `2 seconds` (invalidated on writes/CAS conflicts); `.goose`, HTTP(S), and local paths always probe fresh. Corrupted cache files rebuild automatically (`<cache_dir>/workers/<blake3>` per worker).

## Memory Budgets & External Spill

- **Per-query memory budget**: `--memory-limit` (`GOOSE_MEMORY_LIMIT`) defaults to `L / 2` of Linux cgroup limit `L` for standalone `goose sql`, `L / 8` per slot (`L / 2` across `4` slots) for `goose serve` and `goose worker`, and unbounded on bare metal (explicit limits override automatic slot division up to the container envelope). Tracks shared buffer slices once and releases on completion, error, or cancellation; without `--scratch-dir`, local disk stays untouched and OOM raises `MemoryLimitExceeded` (HTTP `507`) with `--scratch-dir <DIR>` spill guidance (`goose serve` retries read-only queries with `2×` workers up to `--max-workers`).
- **Shared container envelope (`tmpfs` vs disk)**: In a finite cgroup (`L`), active query reservations, opened object-cache tiers, prefetched column chunks (`<= L / 32`), spill writer buffers, and RAM-backed (`tmpfs`/`ramfs`) spill or explicit cache files share `L / 2` (raising typed `MemoryLimitExceeded` instead of kernel OOM when RAM-backed scratch fills), while disk-backed `--scratch-dir` spills outside that RAM budget. Idle scan buffers share a separate `L / 64` cap; cache misses bypass tiers that exceed remaining headroom, and tiny containers disable default object caching when minimum worker queues exceed budget.
- **Local materialization admission**: In a finite cgroup, local coordinator queries with growing state (joins, sorts, windows, `DISTINCT`, set operations, grouped, ordered-set `MODE`/`PERCENTILE_DISC`, or holistic/collection aggregates) queue against estimated input and state capacity while pure streaming scans proceed immediately; waiting queries honor cancellation and deadlines.
- **LZ4 disk spill & orphan recovery (`--scratch-dir`)**: Creates `<scratch_dir>/spill/.goose-spill-<run-id>/` lazily on first spill (`4 MiB` LZ4 chunks + CRC32), unlinks consumed run/partition files when their last reader drops, and holds a Unix directory `flock` per live query so startup reclaims `SIGKILL`-abandoned directories across hash aggregation (`4..=64` partitions, depth `6`), Grace hash join (`Inner`/`Left`/`Right`/`Full`/`LeftSemi`/`LeftAnti`, depth `6`), external sort (fan-in `32`), window (`8` partitions, depth `6`), and set/distinct (`limit / 4`) operators.
- **Scan decompression limit**: `--default-max-scan` (`max_scan_bytes`) caps total logical bytes decompressed/generated across scans.
