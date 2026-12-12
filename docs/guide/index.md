---
title: What is GooseDB?
description: Open-source Rust analytical SQL engine querying Parquet and Apache Iceberg in-process from Python, Rust, C11, and CLI or across stateless coordinator and worker clusters.
---

# What is GooseDB?

GooseDB is an open-source analytical SQL engine written in Rust under the Apache-2.0 license. It queries Apache Parquet, Apache Iceberg (v1–v3), CSV/TSV, JSON Lines, and `.goose` files directly on local disk or cloud object storage without an ingestion daemon or external metadata store.

One deterministic SQL front end, cost-based optimizer, and vectorized execution engine run across embedded libraries and distributed clusters. Every query enforces explicit memory budgets, scan-byte ceilings, and deadlines, spilling intermediate state to local scratch storage when operators outgrow RAM.

## One Engine from Laptop to Stateless Cluster

| Mode | Entrypoint | Primary Use Cases |
| --- | --- | --- |
| **Embedded Python, Rust & C11 ABI** | `import pygoose`, `goose-dataframe`, `goose.h` | In-process SQL over Parquet and Iceberg with zero-copy Apache Arrow C Stream interchange into `pyarrow`, Polars, and pandas |
| **Local CLI & Interactive REPL** | `goose` / `goose sql` | Ad-hoc exploration over local files and object stores, `Goosefile` catalog mounts, and offline operator profiling |
| **Stateless Cluster & Remote SDKs** | `goose serve` + `goose worker` | Shared HTTP `/api/v1/jobs` gateway, direct-TCP worker scale-out (including scale-to-zero), multi-tenant fair scheduling, and the embedded Web Console |

## Open Lakehouse Storage Without Ambient State

GooseDB separates declarative SQL from environment wiring so the same query runs unchanged on a laptop and on a shared coordinator:

- **Direct open-format analytics**: Scan and write Parquet and Iceberg v2/v3 tables with column projection, page-index and Bloom-filter pruning, runtime join filters, and Iceberg deletion vectors.
- **Explicit credential boundaries**: Object-store credentials and catalog mounts live in a declarative [`Goosefile`](/reference/workspace-dsl) or session overlay. GooseDB never reads ambient host cloud variables or instance metadata unless explicitly configured.
- **Stateless scale-out**: Coordinators hold no persistent catalog database, and workers hold no host secrets. Small queries execute locally with zero scheduling overhead while larger scans lease direct-TCP workers on demand.

## Documentation Map

- **[Guide](/guide/quickstart)** — Task-oriented walkthroughs for [installation](/guide/installation), [Parquet, Iceberg & cloud storage](/guide/data-sources), [CLI & REPL](/guide/cli-and-repl), [memory, cache & spill](/guide/caching-and-spill), [profiling](/guide/profiling), embedding, and cluster operations.
- **[Reference](/reference/)** — Complete specifications for SQL syntax, data types, functions, `goose` CLI flags and TOML config, Workspace DSL (`Goosefile`), client APIs, HTTP endpoints, and file formats.
- **[Architecture](/architecture/)** — Crate boundaries, query lifecycle, cost-based optimizer, morsel-driven execution, memory governance, distributed shuffle, and security internals.
- **[Benchmarks](/benchmarks/)** — SF100 analytical benchmark results, live execution dataflow traces, and reproducible harness instructions.
- **[Blog](/blog/)** — Engineering deep dives and release write-ups.

## Next Steps

- [Quickstart](/guide/quickstart) · [Installation & Platforms](/guide/installation) · [Parquet, Iceberg & Cloud Storage](/guide/data-sources)
- [CLI & Interactive REPL](/guide/cli-and-repl) · [Memory Budgets, Cache & Spill](/guide/caching-and-spill) · [Profiling & Observability](/guide/profiling)
- [Python (`pygoose`)](/guide/embed/python) · [Rust & C11 ABI](/guide/embed/c-abi-and-rust) · [TypeScript & Go Clients](/guide/embed/sdks)
- [Coordinator & Workers](/guide/cluster/coordinator-and-workers) · [Security & Deployment](/guide/cluster/security-and-deployment) · [Operations Runbook](/guide/cluster/operations-runbook)
