# Execution engine

The execution engine runs a physical plan on one machine. Work is cut into *morsels*: a morsel is one unit of scheduled work, usually a slice of rows from one part of a file. Morsels flow through *pipelines*, chains of operators that pass batches without stopping. A shared thread pool runs the pipelines of all queries in short time slices, so one large query cannot block the others. The engine lives in `goose-exec`.

## Storage traits

The engine never opens files or sockets. It reads and writes through traits defined in `goose-vector::source`:

| Trait | Purpose |
| --- | --- |
| `TableSource` | Reads table data as morsels. |
| `SinkRuntime` | Writes query output to a table or file. |
| `SpillRuntime` | Stores data that does not fit in memory; see [Memory and spilling](memory.md). |
| `ShuffleStore` | Stores shuffle data for distributed queries. |
| `WorkerStorageProvider` | Gives a worker its storage for one stage. |

The implementations come from `goose-io`. The embedding API (`goose-dataframe`) and the coordinator (`goose-control`) pass them in. This is why the core needs no I/O dependency; see [Crate boundaries](crates.md).

## Scheduler

A *driver* runs one pipeline on one thread. The morsel dispatcher (`MorselDispatcher`) hands morsels to drivers. The thread pool (`MorselThreadPool`) runs drivers.

The pool shares CPU fairly between queries with weighted fair queuing. *Weighted fair queuing* (WFQ) gives each query or tenant a share of time in proportion to its weight. A virtual clock (`WfqClock`) tracks each query's use.

- A driver runs for a quantum of 2.5 ms (`DEFAULT_CPU_QUANTUM_NS`) and then checks whether to yield.
- The yield check, `should_yield()`, costs about 1 ns when there is no contention.
- Under contention, the calling thread parks until it is its turn.
- A waiting driver is woken by a generational signal (`DriverSignal`). The generation number prevents a stale wakeup from being taken for a new one.

The same fair-share idea applies at three levels: CPU in this pool, I/O in the [I/O scheduler](storage.md#io-scheduling), and admission in the coordinator's pool. Each level knows the tenant through a tenant tag (`TenantTag`).

## Scan work stealing

When a scan is nearly done, idle drivers can take part of the remaining work. The table source provides this through `scan_tail_rows` and `split_scan_tail`. Splits happen at aligned Parquet page boundaries. The memory already reserved for the split part moves with it (`MemoryReservation` handoff), so the stealing driver does not reserve twice.

## Hash aggregation

The hash table for aggregation is `AggHashTable<K>`. It is specialized by key width and stores keys packed by column.

- Columns are built with a shared `FixedColumnBuilder`.
- String keys keep tag bits from the upper bits of the hash inline (`TAG_SLOTS`), which avoids most string comparisons.
- String data goes into a `StringArena`. The arena adopts input slabs directly when they are the same allocation or dense enough, and grows by 1 MiB tail pages.
- `Variant` keys are backed by slabs.
- Minimum and maximum of strings borrow the input views (`ViewExtrema`) instead of copying.
- When most of a batch shares integer keys, values are combined before they reach the table.
- `COUNT(DISTINCT)` over narrow integers uses a contiguous table. Over UTF-8 values it uses 64 KiB pages.
- Groups of short pairs are kept in a persistent table (`short_pair_groups`).
- Decimal accumulators are sized in one pass.
- When the probe pipeline proves each group is unique, the aggregate finalizes directly (`StreamStep::UniqueGroup`).

## Joins

The hash join table is `HashJoinTable`. It packs scalar and decimal keys.

- It supports `IS NOT DISTINCT FROM` join keys, where a null key matches a null key.
- Unique builds are assembled in parallel, either as a direct index or as a flat table.
- Selected decimal products are computed fused with the join.
- Residual columns are projected only after a match.
- Witness groups (`WitnessGroups`) are stored contiguously.

Two other join operators exist. `AsofJoin` runs `ASOF JOIN`. `SubqueryJoin` runs subqueries that remain joins.

When a join on a unique key feeds `HashAgg -> TopN`, the payload columns are not fetched at the join. They are recovered later, across several join hops, fused with the ranking step.

## Window, sort and top-N

- `WindowExec` runs window functions. A decimal window over a whole partition without `ORDER BY` broadcasts its result over unchanged input batches.
- `Sort` normalizes keys so they compare by leading bits. A large sort ends with an external merge that is pull-based (`MergeCursor`, `SortOutput`).
- `TopN` keeps only the selected rows.

## Runtime filters

A runtime filter is built from a join's build side while the query runs and applied to the probe side's scan. Filter kinds:

- bitsets;
- Bloom filters;
- zone maps;
- key domains from a sibling grouped build.

In a distributed query, filters also cross stages as `KeyRange` filters; see [Distributed execution](distributed.md#cross-stage-filters).

## Local result streaming

A local streaming query leases a result producer. The lease lasts until the reader finishes or drops the stream.

Each producer has credit for one batch of output. A reader that holds a batch therefore pauses its producer, and other queries can use the threads meanwhile.

Each execution context keeps up to one idle producer per available CPU, to reuse for later streams.

## Code entry points

- `crates/goose-exec/src/morsel.rs`, `pool.rs`, `pool/`: dispatcher and thread pool.
- `crates/goose-ir/src/wfq.rs`: the WFQ clock.
- `crates/goose-vector/src/source.rs`: storage traits.
- `crates/goose-exec/src/operators/`: operators (`hash_agg/`, `hash_join/`, `window/`, `sort/`).
- `crates/goose-vector/src/runtime_filter/`: runtime filters.
- `crates/goose-exec/src/engine.rs`, `engine/`: pipelines and drivers.
