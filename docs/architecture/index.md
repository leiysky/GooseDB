---
title: Architecture
description: How GooseDB is built — crate boundaries, SQL front end, vectorized execution, spilling, distributed stages, storage, and security.
---

# Architecture

These pages explain how GooseDB is built, one topic per page. Start with [ARCHITECTURE.md](https://github.com/leiysky/GooseDB/blob/main/ARCHITECTURE.md) for the end-to-end data-flow diagram and the role of each crate; the pages below hold the details. Terms are defined in the [Glossary](/reference/glossary).

<ArchDiagram id="query-lifecycle" />

| Page | What it covers |
| --- | --- |
| [Crate boundaries](/architecture/crates) | Allowed dependencies, host access, library code rules. |
| [SQL front end](/architecture/sql) | Parser, source locations, binder, adding syntax. |
| [Types, vectors and functions](/architecture/types) | Data types, in-memory layout, GooseFrame, function registry. |
| [Optimizer](/architecture/optimizer) | Rewrites, CTEs, topology-aware join ordering. |
| [Physical planning](/architecture/physical-plan) | Physical properties and strategy choices. |
| [Execution engine](/architecture/execution) | Scheduler, operators, runtime filters, local streaming. |
| [Memory and spilling](/architecture/memory) | Memory pools, spill, allocator. |
| [Distributed execution](/architecture/distributed) | Stage graph, modes, retry, placement, shuffle, adaptive execution. |
| [Storage and formats](/architecture/storage) | Workspace, secrets, `.goose`, Parquet, Iceberg, cache, I/O scheduling. |
| [Embedding API](/architecture/embedding) | `Database`, `Session`, C ABI, Python. |
| [Coordinator service and CLI](/architecture/coordinator) | `goose` subcommands, jobs, results, HTTP API. |
| [Security](/architecture/security) | Authentication, tenants, untrusted workspaces. |
| [Observability](/architecture/observability) | Analyzed plans, `goose profile`, metrics. |
| [Testing](/architecture/testing) | Reference engine, execution modes, test suites. |
