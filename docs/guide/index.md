---
title: What is GooseDB?
description: Query Parquet and Iceberg in Python or the CLI, or send the same SQL to a cluster near your data.
---

# What is GooseDB?

GooseDB is an open-source analytical SQL engine written in Rust under the Apache-2.0 license. Query files directly in your application process. When tables live in another region, you can send the query to a cluster there and fetch just the results you need.

## Where to start

| What you want to do | Try this |
| --- | --- |
| Explore data on your laptop | [Run your first query in Python or the CLI](/guide/quickstart), then read and write Parquet and Iceberg. |
| Keep your local session and send reads of one catalog to a cluster | [Run the same SQL in two terminals](/guide/local-to-cluster), quit the client and reconnect to fetch two rows. |
| Operate a shared SQL service | [Start a coordinator and workers](/guide/cluster/coordinator-and-workers), check where a query ran and verify worker startup and drain. |

## Where a query runs

The `goose` CLI and the Python, Rust and C11 interfaces can run SQL inside the calling process. Python results support the Arrow C Stream interface for use with PyArrow, Polars and pandas.

A client [Goosefile](/reference/workspace-dsl) can bind a catalog to a remote connection. The coordinator there decides whether to run the query itself or dispatch work to workers. You can also use the Web Console, HTTP jobs API, TypeScript or Go clients directly.

## Storage and resources

Read Parquet, Iceberg v1–v3, CSV, TSV, JSON Lines and `.goose` files on disk or in object storage without importing them. Configure credentials explicitly per mount. GooseDB only uses host cloud variables or instance metadata when configured to do so.

Local and distributed execution share the SQL front end, cost-based optimizer and vectorized operators. Set a memory limit, scan budget and deadline per query. Under memory pressure, operators can [spill intermediate data to scratch storage](/guide/caching-and-spill).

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
