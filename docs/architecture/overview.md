# Architecture overview

These pages explain how GooseDB is built, one topic per page. Start with [ARCHITECTURE.md](https://github.com/leiysky/GooseDB/blob/main/ARCHITECTURE.md) for the data-flow diagram and the role of each crate; the pages below hold the details. Terms are defined in the [glossary](glossary.md).

| Page | What it covers |
| --- | --- |
| [Crate boundaries](crates.md) | Allowed dependencies, host access, library code rules. |
| [SQL front end](sql.md) | Parser, source locations, binder, adding syntax. |
| [Types, vectors and functions](types.md) | Data types, in-memory layout, GooseFrame, function registry. |
| [Optimizer](optimizer.md) | Rewrites, CTEs, topology-aware join ordering. |
| [Physical planning](physical-plan.md) | Physical properties and strategy choices. |
| [Execution engine](execution.md) | Scheduler, operators, runtime filters, local streaming. |
| [Memory and spilling](memory.md) | Memory pools, spill, allocator. |
| [Distributed execution](distributed.md) | Stage graph, modes, retry, placement, shuffle, adaptive execution. |
| [Storage and formats](storage.md) | Workspace, secrets, `.goose`, Parquet, Iceberg, cache, I/O scheduling. |
| [Embedding API](embedding.md) | `Database`, `Session`, C ABI, Python. |
| [Coordinator service and CLI](coordinator.md) | `goose` subcommands, jobs, results, HTTP API. |
| [Security](security.md) | Authentication, tenants, untrusted workspaces. |
| [Observability](observability.md) | Analyzed plans, `goose profile`, metrics. |
| [Testing](testing.md) | Reference engine, execution modes, test suites. |
| [Glossary](glossary.md) | Short definitions of terms. |
