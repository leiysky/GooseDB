---
title: Reference
description: Complete technical reference for GooseDB SQL, Workspace DSL, file formats, HTTP API, metrics, Web Console, and terminology.
---

# Reference

Flat, technical specifications for GooseDB's SQL dialect, `Goosefile` Workspace DSL, supported file and table formats, coordinator HTTP API, and terminology.

## SQL

| Page | Covers |
| --- | --- |
| [Data Types & Expressions](/reference/sql/data-types) | Type matrix, literals, checked overflow, casts, `TRY`, bitwise operators, and semi-structured `Variant` |
| [SQL Type Rules](/reference/sql/type-rules) | Implicit widening, variadic common types, `DIV` vs `/`, function overload resolution, and `NOT IN` semantics |
| [Queries & Functions](/reference/sql/queries) | `SELECT`, joins, `PIVOT`/`UNPIVOT`, `UNNEST`, CTEs, window functions, and scalar/aggregate/table functions |
| [DML, DDL & Maintenance](/reference/sql/dml-and-ddl) | `CREATE TABLE`, `INSERT [OVERWRITE]`, `COPY TO`, `REGISTER TABLE`, `OPTIMIZE`, and catalog introspection |

## Configuration & Workspaces

| Page | Covers |
| --- | --- |
| [Workspace DSL (`Goosefile`)](/reference/workspace-dsl) | Declarative mounts, scoped secrets, session settings, and `TrustedHost` vs `RemoteUntrusted` security boundaries |

## Storage & File Formats

| Page | Covers |
| --- | --- |
| [Open Table & File Formats](/reference/formats/open-formats) | Parquet, Apache Iceberg (v1–v3), CSV/TSV, JSONL/NDJSON, object storage URI schemes, and custom format plugins |
| [Native `.goose` Format](/reference/formats/goose-format) | Append-only container layout, encodings, codecs, write profiles, and `OPTIMIZE` compaction |

## HTTP API, Metrics & Web Console

| Page | Covers |
| --- | --- |
| [Protocols, Metrics & Web Console](/reference/api/protocols-and-console) | `/api/v1/jobs` control and data planes, notebook storage endpoints, Prometheus `/metrics`, and the embedded Web Console |

## Terminology

| Page | Covers |
| --- | --- |
| [Glossary](/reference/glossary) | Short definitions of terms used across the Guide, Reference, and Architecture docs |
