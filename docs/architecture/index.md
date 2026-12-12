---
title: Architecture
description: How GooseDB is built — crate boundaries, SQL front end, vectorized execution, spilling, distributed stages, storage, and security.
---

# Architecture

GooseDB is an analytical SQL engine written in Rust. The same engine runs embedded in a process (the `goose` CLI, `pygoose`, and the C11 library) or distributed across a coordinator and stateless workers. This overview explains how a query flows through the system and why the workspace crates are split the way they are; shared terms are defined in the [Glossary](/reference/glossary).

## How a query runs

<ArchDiagram id="query-lifecycle" />

1. **Parse.** The parser turns SQL text into a syntax tree and records byte spans so diagnostics point at the exact source location. → [SQL front end](/architecture/sql)
2. **Bind.** The binder looks names up in the catalog, picks function overloads, and inserts implicit casts so every expression has a resolved type. → [Types, vectors and functions](/architecture/types)
3. **Rewrite.** The optimizer applies relational rewrites that are always profitable: constant folding, filter pushdown, unused-column pruning, and turning correlated subqueries into joins. → [Optimizer](/architecture/optimizer)
4. **Choose the topology.** GooseDB decides whether the query runs in-process or on workers, and how many workers share the scan. Join order is chosen after this step because the cheapest join tree depends on the execution topology. → [Optimizer](/architecture/optimizer)
5. **Physical plan.** The physical planner selects algorithms (hash join, sort, aggregation strategy) and places data exchanges where rows must move between workers. → [Physical planning](/architecture/physical-plan)
6. **Execute.** Work is cut into small units called [*morsels*](/reference/glossary) (slices of rows, typically part of a Parquet row group or `.goose` stripe) and scheduled on a shared thread pool so one slow query cannot block others. Operators that exceed their memory budget spill compressed blocks to disk. → [Execution engine](/architecture/execution), [Memory and spilling](/architecture/memory)
7. **Distribute (optional).** For a distributed query, the coordinator splits the physical plan into *stages* connected by exchanges and dispatches them to workers. Workers hold no catalog or session state between queries. → [Distributed execution](/architecture/distributed)
8. **Read and write data.** All file, catalog, and object-store access goes through `goose-io`, which also owns caching, credentials, and I/O admission. For a registered Iceberg table, planning resolves the SQL name to one metadata snapshot before scanning. → [Storage and formats](/architecture/storage), [`.goose` v1 Wire Specification](/architecture/goose-format-spec)

## Crates and why the boundaries are where they are

The rule behind the split is strict: **the engine core never touches the outside world.** Parsing, planning, and execution know nothing about files, networks, async runtimes, or serialization; everything that performs I/O sits at the edge and enters through traits. This keeps the core deterministic and testable while letting the same engine run embedded or distributed, enforced by `cargo x lint` (`xtask/src/policy.rs`).

**Core (zero I/O):**

- **`goose-ir`**: the shared vocabulary — logical plans, expressions, schemas, error codes, statistics, and `GlobalContext`. Every other crate depends on it, so it depends on almost nothing.
- **`goose-vector`**: columnar data in memory — 64-byte aligned buffers, string views, selection masks, and `GooseFrame` — plus the storage traits through which the engine reads and writes without depending on storage crates. → [Types, vectors and functions](/architecture/types)
- **`goose-function`**: scalar, aggregate, and window functions with their type rules, kept in one shared registry for both the binder and the executor.
- **`goose-optimizer`**: logical rewrites, CTE planning, and topology-aware join ordering over plans and statistics. → [Optimizer](/architecture/optimizer)
- **`goose-exec`**: physical planning, the morsel scheduler, memory accounting, spilling, and the distributed stage runtime. → [Physical planning](/architecture/physical-plan), [Execution engine](/architecture/execution)

**Edge (interfaces, I/O, and services):**

- **`goose-sql`**: SQL lexer, parser, and binder. Pure and synchronous, kept separate from the core so grammar dependencies stay isolated. → [SQL front end](/architecture/sql)
- **`goose-io`**: Parquet, Iceberg, CSV/TSV/JSONL, and the native `.goose` format; object stores via OpenDAL; the two-tier cache; credentials and auth delegation; and the `Goosefile` workspace DSL. It is the only crate allowed to use OpenDAL, `cache2`, and compression codecs, and it never depends on the planner or executor. → [Storage and formats](/architecture/storage), [`.goose` v1 Wire Specification](/architecture/goose-format-spec)
- **`goose-dataframe`**: the embeddable Rust API (`Database`, `Session`) and the 12-symbol C11 ABI (`goose.h`). It wires the engine core to `goose-io`. → [Embedding API](/architecture/embedding)
- **`goose-control`**: the stateless HTTP coordinator service — job API, cluster membership, Prometheus metrics, and the embedded Web Console. → [Coordinator service and CLI](/architecture/coordinator)
- **`goose-cli`**: the single `goose` binary and its seven subcommands. → [Coordinator service and CLI](/architecture/coordinator)

**Testing and benchmarks:** → [Testing](/architecture/testing)

- **`goose-test-utils`**: row-by-row reference oracle, `.slt` runner, and multi-mode differential parity suites.
- **`goose-bench`**: regression and query-suite benchmarks run with `cargo x bench`.
- **`goose-test-s3`**: S3 object-store interoperability tests.

Full dependency matrix and host-access rules: [Crate boundaries](/architecture/crates).

## Cross-cutting mechanisms

| Topic | One-line summary | Page |
| --- | --- | --- |
| Allowed dependencies | `cargo x lint` checks every crate's normal dependencies, host boundary, and library rules. | [Crate boundaries](/architecture/crates) |
| Memory and spilling | Every query reserves from a bounded memory pool before allocating and spills to disk when refused. | [Memory and spilling](/architecture/memory) |
| Scheduling | One shared thread pool schedules morsels fairly across concurrent queries in short quanta. | [Execution engine](/architecture/execution) |
| Data exchange and retry | Workers exchange shuffle data over direct TCP or object storage; stages retry cleanly before result publication. | [Distributed execution](/architecture/distributed) |
| I/O admission | Object-store, disk, and shuffle transfers share byte-weighted fair queues per device. | [Storage and formats](/architecture/storage#io-scheduling) |
| Native `.goose` wire format | Atomic dual-root header/footer layout, FlatBuffers catalog, paged encodings, and skip indexes. | [`.goose` v1 Wire Specification](/architecture/goose-format-spec) |
| Embedding and C11 ABI | In-process sessions, Arrow C Stream interchange, `pygoose`, and remote SDKs. | [Embedding API](/architecture/embedding) |
| Coordinator and CLI | Stateless HTTP `/api/v1/jobs` service, streaming Arrow IPC results, and `goose` CLI subcommands. | [Coordinator service and CLI](/architecture/coordinator) |
| Security | Bearer authentication, tenant isolation, and SSRF confinement for untrusted remote workspaces. | [Security](/architecture/security) |
| Observability | `EXPLAIN ANALYZE`, `goose profile`, `goose-flow-v0` live trace sampling, and Prometheus `/metrics`. | [Observability](/architecture/observability) |
| Verification | Differential row-wise oracle, four-mode `.slt` suites, adversarial fuzzing, and release gates. | [Testing](/architecture/testing) |

## On-demand compute

[Flock compute control plane](/architecture/compute-control-plane) describes lazy coordinator startup, worker scaling and the lifetime of job references.

## Repository summary and verification

A compact single-file summary lives in [ARCHITECTURE.md](https://github.com/GeeseLabs/GooseDB/blob/main/ARCHITECTURE.md) at the repository root. Every engine and documentation change is checked against the verification gates in the [Contributing guide](/contributing/) and [CONTRIBUTING.md](https://github.com/GeeseLabs/GooseDB/blob/main/CONTRIBUTING.md#verification-gates).
