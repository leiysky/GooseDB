# GooseDB architecture

GooseDB is an analytical SQL engine written in Rust. The same engine runs embedded in a process (the `goose` CLI, the Python package, the C library) or spread across a coordinator and stateless workers. This page explains how a query flows through the system and why the code is split the way it is. Details live in [docs/architecture/](docs/architecture/); each section below links to its page.

## How a query runs

```mermaid
flowchart LR
  SQL[SQL text] --> P[Parse<br/>goose-sql]
  P --> B[Bind and type-check<br/>goose-sql + goose-function]
  B --> O1[Rewrite<br/>goose-optimizer]
  O1 --> R{Where does it run?}
  R --> O2[Join order for the chosen topology<br/>goose-optimizer]
  O2 --> PP[Physical plan<br/>goose-exec]
  PP --> L[Local pipelines<br/>goose-exec]
  PP --> D[Stages on workers<br/>goose-exec + goose-control]
  L --> IO[Storage I/O<br/>goose-io]
  D --> IO
  L --> Res[Result stream]
  D --> Res
```

1. **Parse.** The parser turns SQL text into a syntax tree and remembers where each piece came from in the text, so errors can point at the exact place. → [SQL front end](docs/architecture/sql.md)
2. **Bind.** The binder looks names up in the catalog, picks the function overload, and inserts casts. After this step every expression has a type. → [Types and functions](docs/architecture/types.md)
3. **Rewrite.** The optimizer applies rules that are always profitable: constant folding, pushing filters down, removing unused columns, and turning correlated subqueries into joins. → [Optimizer](docs/architecture/optimizer.md)
4. **Choose the topology.** GooseDB decides whether the query runs in this process or on workers, and how many. Join order is chosen only after this, because the best order depends on how many machines share the work.
5. **Physical plan.** The planner picks algorithms (hash join, sort, aggregation strategy) and decides where data must move between workers. → [Physical planning](docs/architecture/physical-plan.md)
6. **Execute.** Work is cut into small units called *morsels* (a slice of rows, usually part of a Parquet row group). A shared thread pool runs them, so one slow query cannot block others. Operators that run out of memory spill to disk. → [Execution engine](docs/architecture/execution.md)
7. **Distribute (optional).** For a distributed query, the coordinator splits the plan into *stages* connected by data exchanges and sends each stage to workers. Workers keep no state between queries. → [Distributed execution](docs/architecture/distributed.md)
8. **Read and write data.** All file and object-store access goes through one crate, which also owns caching and credentials. For a registered Iceberg table, it resolves the SQL name to a specific metadata file before scanning. → [Storage and formats](docs/architecture/storage.md)

## Crates and why the boundaries are where they are

The rule behind the split: **the engine core never touches the outside world.** Parsing, planning and execution know nothing about files, networks, async runtimes or serialization. Everything that does I/O sits at the edge and is passed in through traits. This keeps the core deterministic and testable, and lets the same engine run embedded or distributed. `cargo x lint` enforces the allowed dependencies (`xtask/src/policy.rs`).

**Core (no I/O):**

- **`goose-ir`**: the shared vocabulary — logical plans, expressions, schemas, error codes, statistics. Everything else depends on it, so it depends on almost nothing.
- **`goose-vector`**: columnar data in memory — aligned buffers, string views, selection masks — plus the traits through which the engine reads and writes data. The traits are defined here so that the engine can call storage without depending on it.
- **`goose-function`**: every scalar, aggregate and window function, with its type rules. Kept separate so the binder and the executor use one registry.
- **`goose-optimizer`**: logical rewrites and join ordering. It sees plans and statistics only.
- **`goose-exec`**: physical planning, the morsel scheduler, memory accounting, spilling, and the distributed stage runtime.

**Edge (talks to the world):**

- **`goose-sql`**: parser and binder. Pure, but kept apart from the core because it owns the grammar dependencies.
- **`goose-io`**: Parquet, Iceberg, CSV/JSON and the native `.goose` format; object stores through OpenDAL; the cache; credentials and authentication; the workspace file (`Goosefile`). It is the only crate allowed to use OpenDAL, the cache and the compression libraries. It may use the core data crates, but not the planner or executor.
- **`goose-dataframe`**: the embeddable API: databases, sessions, streaming results and the C ABI (`goose.h`). It wires the core to `goose-io`. → [Embedding API](docs/architecture/embedding.md)
- **`goose-control`**: the coordinator service — HTTP job API, cluster membership, metrics, the web console. → [Coordinator service and CLI](docs/architecture/coordinator.md)
- **`goose-cli`**: the single `goose` binary and its subcommands.

**Testing and benchmarks:** → [Testing](docs/architecture/testing.md)

- **`goose-test-utils`**: a row-by-row reference engine, the `.slt` runner and multi-mode parity tests.
- **`goose-bench`**: benchmarks, run with `cargo x bench`.
- **`goose-test-s3`**: S3 interoperability tests.

→ Full dependency table: [Crate boundaries](docs/architecture/crates.md)

## Cross-cutting mechanisms

| Topic | One-line summary | Page |
| --- | --- | --- |
| Memory | Every query has a memory budget; operators reserve before they allocate and spill when refused. | [Memory and spilling](docs/architecture/memory.md) |
| Allowed dependencies | `cargo x lint` checks every crate's dependencies and host access. | [Crate boundaries](docs/architecture/crates.md) |
| Scheduling | One thread pool shared fairly between queries in short time slices. | [Execution engine](docs/architecture/execution.md) |
| Data exchange | Workers exchange data either directly over TCP or through the object store. | [Distributed execution](docs/architecture/distributed.md) |
| Failure and retry | Stages can be retried; results are published once. | [Distributed execution](docs/architecture/distributed.md) |
| I/O admission | Object-store and disk requests are queued per device so one query cannot saturate them. | [Storage and formats](docs/architecture/storage.md) |
| Security | Token auth, tenant isolation, SSRF limits for untrusted workspaces. | [Security](docs/architecture/security.md) |
| Observability | `EXPLAIN ANALYZE`, `goose profile`, Prometheus metrics. | [Observability](docs/architecture/observability.md) |

## Terms

Short definitions of the terms used here are in the [glossary](docs/architecture/glossary.md). All topic pages are listed in the [architecture overview](docs/architecture/overview.md).

## Verifying changes

See [CONTRIBUTING.md](CONTRIBUTING.md#verification-gates) for the checks every change must pass.
