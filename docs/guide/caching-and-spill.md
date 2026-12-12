---
title: Memory Budgets, Cache & Spill
description: Configure per-query memory limits, two-tier object caching, and LZ4 disk spill across the goose CLI, pygoose, and stateless clusters.
---

# Memory Budgets, Cache & Spill

GooseDB performs zero local disk writes by default unless you configure `--scratch-dir` or `--cache-dir`. Every query runs inside an explicit memory budget and either spills intermediate operator state to compressed scratch files or fails cleanly with `MemoryLimitExceeded` before exhausting host RAM.

## Quick Configuration Examples

### `goose` CLI

```sh
goose sql \
  --memory-limit 2GiB \
  --scratch-dir /var/tmp/goose \
  --cache-disk 4GiB \
  --cache-memory 512MiB \
  "SELECT l_orderkey, SUM(l_extendedprice) FROM 's3://bucket/lineitem/*.parquet' GROUP BY 1"
```

### Python (`pygoose`)

```python
import pygoose

with pygoose.connect(
    workspace="./Goosefile",
    memory_limit_bytes=2 * 1024 * 1024 * 1024,  # 2 GiB
    num_threads=4,
    scratch_dir="/var/tmp/goose-py",
) as db:
    db.sql("CALL tpch(9)").show()
```

### Coordinator & Stateless Workers

```sh
goose serve -w /etc/goose/Goosefile --http 0.0.0.0:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --token-file /etc/goose-auth/client-token \
  --memory-limit 1GiB --scratch-dir /scratch

goose worker --join http://coordinator:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --scratch-dir /scratch
```

## Scratch & Cache Directory Layout

When `--scratch-dir <DIR>` (`GOOSE_SCRATCH_DIR`) or `scratch_dir="..."` is set, GooseDB derives disposable subdirectories and writes zero durable control-plane state:

| Path | Role | Override |
| --- | --- | --- |
| `<DIR>/spill` | Per-query LZ4-compressed operator spill runs, unlinked as readers finish | `GOOSE_SCRATCH_DIR` |
| `<DIR>/cache` | Two-tier sparse object cache (skipped automatically on Linux `tmpfs`/`ramfs` unless `--cache-dir` is explicit) | `--cache-dir` / `GOOSE_CACHE_DIR` |
| `<DIR>/results` | Ephemeral oversized result buffers on `goose serve` (purged on startup) | — |

To prevent lock contention on shared hosts, CLI commands scope cache files under `<cache_dir>/<scope>/`:

- `goose sql`: `<cache_dir>/sql/`
- `goose serve`: `<cache_dir>/coordinator/`
- `goose worker`: `<cache_dir>/workers/<blake3>/`
- Embedded `pygoose` / `goose-dataframe`: `<scratch_dir>/cache/` per `Database` handle

## Two-Tier Object Cache

GooseDB splits cached remote objects into two sparse files so large table scans never evict hot footers or Iceberg metadata:

| Tier File | Cached Data | RAM Share | Disk Share | Block Size |
| --- | --- | --- | --- | --- |
| `metadata.cache` | Parquet footers, page indexes, Iceberg manifests, Puffin deletion vectors | `cache_memory / 8` (default `32 MiB`) | `max(cache_disk / 8, 3 MiB)` | `128 KiB` |
| `blocks.cache` | Columnar data chunks | `0 B` (disk-only) | `cache_disk - hot_disk` | `256 KiB` |

- **Defaults**: `--cache-disk` (`GOOSE_CACHE_DISK`) defaults to `1GiB` (`min(1GiB, cgroup / 8)` in a container) and `--cache-memory` (`GOOSE_CACHE_MEMORY`) defaults to `256MiB` (`min(256MiB, cgroup / 4)`).
- **Consistency & singleflight**: Cache keys include the remote object version (`ETag` / generation), coalescing concurrent misses into one fetch and bypassing unversioned objects. Remote metadata leases cache up to `4,096` entries for `2 seconds` and invalidate immediately on writes.
- **Pressure fallback**: Under heavy disk I/O contention, lookups that exceed bounded admission waits fall back directly to the object store (`goose_object_cache_*_read_admission_fallbacks` on `/metrics`).

## Memory Budgets, Cgroups & External Spill

- **Per-query budgets (`--memory-limit` / `memory_limit_bytes`)**: On bare metal without an explicit flag, local memory is unbounded. Inside a Linux cgroup with limit `L`, `--memory-limit` defaults to `L / 2` for `goose sql` and `L / 8` per execution slot (`4` slots = `L / 2` total) for `goose serve` and `goose worker`.
- **Disk vs. `tmpfs` scratch in containers**: Mount a disk-backed volume (such as Kubernetes `emptyDir: {}`, not `medium: Memory`) on `--scratch-dir`. When scratch or explicit cache directories sit on Linux `tmpfs`/`ramfs`, GooseDB charges those bytes against the `L / 2` container RAM envelope so queries raise a typed `MemoryLimitExceeded` error (HTTP `507`) instead of triggering a kernel OOM kill.
- **LZ4 external spill & crash cleanup**: When a hash join, hash aggregation, sort, window, or `DISTINCT`/set operator reaches its memory reservation, GooseDB spills `4 MiB` LZ4-compressed, CRC32-verified chunks under `<scratch_dir>/spill/.goose-spill-<run-id>/`. Each active query holds a directory `flock` so the next startup automatically reclaims orphan files left by a `SIGKILL`.
- **Distributed OOM retry**: On `goose serve`, a read-only distributed query that hits `MemoryLimitExceeded` automatically retries once with `2×` workers (up to `--max-workers`).
- **Decompressed scan ceiling**: Set `--default-max-scan <SIZE>` on `goose serve` or `limits.max_scan_bytes` on `/api/v1/jobs` to cap total decompressed scan volume per query.

See [Memory and Spilling Architecture](/architecture/memory) for reservation internals and [CLI Subcommands, Flags & TOML](/reference/cli) for all byte-size flags.
