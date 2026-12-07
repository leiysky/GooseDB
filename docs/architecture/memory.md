# Memory and spilling

Every query runs within a memory budget. Operators reserve memory before they allocate it. When a reservation is refused, an operator that supports spilling writes part of its state to disk and continues. This keeps a large query from taking down the process, and lets one worker run many queries at once.

<ArchDiagram id="memory-and-spill" />

## Memory pools

A memory pool (`MemoryPool`) tracks reserved bytes against a limit. Pools form a tree: a query pool sits under a worker pool, and a stage pool under a query pool.

A reservation is an RAII object: dropping it returns the bytes to the pool.

On a worker, everything shares one node-level root budget:

- the stages running there;
- the shuffle inbox, which holds received shuffle data;
- workspaces for packed shuffle directories and writers;
- retained frames kept for replay.

`available_bytes()` looks at every ancestor pool, so a spill decision sees the tightest limit, not only the local one.

The root budget is backed by the container's memory limit. `ContainerMemory` reads the cgroup limit, and it is shared across the process. Local materialization has its own admission check against it.

Buffers shared by several vectors are counted once; see [Types, vectors and functions](types.md#vectors-and-buffers).

## Spilling

Spilling is enabled by `--scratch-dir`, which selects a disk-backed spill runtime (`DiskSpillRuntime`).

Spill files are written in 4 MiB chunks. Each chunk is LZ4-compressed and has a CRC32 checksum. Spill files are locked with Unix `flock`, so files left behind by a crashed process can be found and removed.

Operators that can spill:

- **Sort**, with an external merge at the end.
- **Hash aggregation**, which partitions its input 4- to 64-way.
- **Hash join**, as a Grace hash join; see below.
- **Window** functions.
- **Set operations** and `DISTINCT`.

## Grace hash join

A Grace hash join partitions both inputs by key and joins one partition at a time, so only one partition must fit in memory.

- Rows are pushed straight into their partitions.
- At a stateful boundary, the join reserves its working memory first.
- An idle driver can take over a partition (`GracePull` handoff).
- The build side keeps the key range of each spilled partition (`SpillKeyRange`).
- When a sealed partition has an exact bitset of its keys, the join can skip work: a membership or uniqueness test can be answered from the bitset alone.

## Process allocator

The CLI links the embedded library, so both use the same Rust allocator.

On Linux with glibc, on x86-64 and arm64, the allocator is jemalloc with prefixed symbols and background page purging. To override its compiled options, set `_RJEM_MALLOC_CONF` before the process starts. Other targets, including macOS, use the system allocator.

Arrow C Data buffers handed to other code keep a release callback. The callback frees each buffer with the allocator that created it, even if a Python consumer keeps it after the session closes.

## Three different memory numbers

Query memory reservations, allocator residency and the operating system's RSS measure different parts of the process. They will not match, and none of them is "wrong".

## Code entry points

- `crates/goose-exec/src/memory_pool.rs`: memory pools.
- `crates/goose-vector/src/container_memory.rs`, `crates/goose-io/src/memory.rs`: container limits.
- `crates/goose-io/src/spill.rs`: disk spill.
- `crates/goose-exec/src/spill_arbiter.rs`, `spill_buffer.rs`: spill decisions.
- `crates/goose-exec/src/operators/hash_join/spill.rs`: Grace hash join.
- `crates/goose-dataframe/src/allocator.rs`: allocator.
