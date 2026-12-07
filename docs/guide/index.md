---
title: What is GooseDB?
description: Overview of GooseDB execution modes — local CLI and REPL, embedded Python/Rust/C ABI, and stateless coordinator/worker clusters.
---

# What is GooseDB?

GooseDB is an open-source analytical SQL engine written in Rust (Apache-2.0). It queries Parquet, Iceberg, CSV/TSV, JSON Lines, and `.goose` files directly where they live — on local disk or object storage (S3, GCS, Azure, HTTP) — without a mandatory ingest step or metadata daemon.

The same SQL dialect, optimizer, and vectorized operators run in-process, from the command line, and across stateless cluster workers. Every query can enforce a memory limit, a scan-byte budget, and a deadline, spilling to disk when operators outgrow memory.

## Execution Modes

| Mode | Entrypoint | Best For |
| --- | --- | --- |
| **Local CLI & REPL** | `goose` / `goose sql` | Local file exploration, multi-source joins, `.goose` working sets, profiling, and `Goosefile` workflows |
| **Embedded Python, Rust & C ABI** | `import pygoose` / `goose-dataframe` (`goose.h`) | In-process queries and concurrent sessions streaming Apache Arrow C Streams with zero Python dependencies |
| **Stateless Cluster & Clients** | `goose serve` + `goose worker` / Python, TypeScript & Go clients | Shared HTTP `/api/v1/jobs` gateway, elastic worker scale-out (including scale-to-zero), and the embedded Web Console |

## How the Docs Are Organized

- **[Guide](/guide/quickstart)** — Task-oriented walkthroughs for installation, CLI/REPL usage, memory and spill limits, embedding, and running a cluster.
- **[Reference](/reference/)** — Exhaustive specifications for SQL data types, type rules, queries, DDL/DML, Workspace DSL (`Goosefile`), file formats, HTTP API, metrics, Web Console, and the glossary.
- **[Architecture](/architecture/)** — Internals, crate boundaries, query execution pipeline, distributed runtime, storage, and security design.
- **[Benchmarks](/benchmarks/)** — Single-machine SF100 TPC-H and TPC-DS comparison against DuckDB 2.0.1, methodology, and reproducible scripts.
- **[Blog](/blog/)** — Release notes, engineering deep dives, and benchmark write-ups.

## Next Steps

- [Quickstart](/guide/quickstart) · [CLI & REPL](/guide/cli-and-repl) · [Sample Datasets](/guide/sample-datasets) · [Caching, Memory & Spill](/guide/caching-and-spill)
- [Python (`pygoose`)](/guide/embed/python) · [C ABI & Rust](/guide/embed/c-abi-and-rust) · [TypeScript & Go Clients](/guide/embed/sdks)
- [Coordinator & Workers](/guide/cluster/coordinator-and-workers) · [Security & Deployment](/guide/cluster/security-and-deployment) · [Operations Runbook](/guide/cluster/operations-runbook)
