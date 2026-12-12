---
title: Reference
description: Complete technical reference for GooseDB SQL, built-in functions, CLI, Workspace DSL, Python and C11 clients, file formats, HTTP API, metrics, Web Console, and terminology.
---

# Reference

Technical specifications for GooseDB's SQL dialect, built-in functions, `goose` CLI, `Goosefile` Workspace DSL, embedded and remote clients, storage formats, HTTP Jobs API, and terminology.

## SQL

| Page | Covers |
| --- | --- |
| [Data Types & Expressions](/reference/sql/data-types) | Type matrix, literals, checked overflow, casts, `TRY`, bitwise operators, and semi-structured `Variant` |
| [SQL Type Rules](/reference/sql/type-rules) | Implicit widening, variadic common types, `DIV` vs `/`, function overload resolution, and `NOT IN` semantics |
| [Query Syntax](/reference/sql/queries) | `SELECT`, leading `FROM`, wildcard modifiers, subscripting, `JOIN` / `ASOF JOIN`, `GROUP BY`, `WINDOW`, `QUALIFY`, `PIVOT` / `UNPIVOT`, CTEs, and subqueries |
| [Functions Reference](/reference/sql/functions) | Built-in numeric, string/regex, temporal, conditional, `Variant`, aggregate, window, and table functions |
| [DDL, DML & Maintenance](/reference/sql/dml-and-ddl) | `CREATE TABLE`, `INSERT [OVERWRITE]`, `COPY TO`, `REGISTER TABLE`, `DROP TABLE`, `OPTIMIZE`, and catalog introspection |

## CLI & Workspaces

| Page | Covers |
| --- | --- |
| [CLI Reference (`goose`)](/reference/cli) | All 7 subcommands (`sql`, `serve`, `worker`, `profile`, `config`, `job`, `workspace`), flags, `goose.toml`, output modes, exit codes, and REPL dot-commands |
| [Workspace DSL (`Goosefile`)](/reference/workspace-dsl) | Declarative mounts, scoped secrets, session settings, and `TrustedHost` vs `RemoteUntrusted` security boundaries |

## Client SDKs & Embedded ABI

| Page | Covers |
| --- | --- |
| [Python API (`pygoose`)](/reference/clients/python) | `connect`, `Database`, `Session`, `Cursor`, `QueryResult`, `RemoteSession`, `Job`, and zero-copy Arrow / DataFrame interop |
| [C11 ABI (`goose.h`)](/reference/clients/c-abi) | All 12 `GOOSE_API` functions, `struct_size` ABI compatibility, structured JSON error reports, and Arrow C Stream ownership contracts |

## Storage & File Formats

| Page | Covers |
| --- | --- |
| [Open Table & File Formats](/reference/formats/open-formats) | Parquet, Apache Iceberg (v1–v3), CSV/TSV, JSONL/NDJSON, and remote object storage URI schemes |
| [Native `.goose` Format](/reference/formats/goose-format) | Single-file multi-table storage, supported SQL types, encodings, codecs, write profiles, and `OPTIMIZE` compaction |

## HTTP API, Metrics & Web Console

| Page | Covers |
| --- | --- |
| [Protocols, Metrics & Web Console](/reference/api/protocols-and-console) | `/api/v1/jobs` control and data planes, notebook storage endpoints, Prometheus `/metrics`, and the embedded Web Console |

## Terminology

| Page | Covers |
| --- | --- |
| [Glossary](/reference/glossary) | Short definitions of terms used across the Guide, Reference, and Architecture docs |
