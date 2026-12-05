# What is goose?

goose is an open-data SQL engine in one self-contained Rust binary and zero-dependency Python package, scaling to stateless cluster workers.

## Lighter · Faster · Stronger

- **Lighter**: `0` external runtime dependencies (`goose` CLI and `import pygoose` with `dependencies = []`), `0` tuning knobs, 3 subcommands (`sql`, `serve`, `worker`), and a declarative `Goosefile` over Parquet, JSONL, CSV, Iceberg, built-in `sample` datasets, and `.goose` files.
- **Faster**: `~5 ms` CLI cold start, 64-byte aligned columnar vectors (variable-width strings/binary, binary `Variant`), three-stage RBO/CBO optimizer, two-tier RAM/NVMe object caching, and zero-copy 11-symbol Apache Arrow C Streams.
- **Stronger**: Catalog-vs-path scope isolation, `Goosefile`-scoped credentials (never reading host env or `~/.aws` unless the session opts in with `GOOSE_AMBIENT_CREDENTIALS=1` or the `allow_ambient_credentials` setting), per-query memory/scan/deadline budgets with LZ4 external spill, multi-tenant weighted fair scheduling, and `0..N` stateless coordinator/worker scale-out.

## Execution Modes

| Mode | Entrypoint | Best For |
| --- | --- | --- |
| **Local CLI & REPL** | `goose` / `goose sql` | Project file exploration, multi-source joins, `.goose` working sets, and `Goosefile` workflows |
| **Embedded Python, Rust & C ABI** | `import pygoose` / `goose-dataframe` (`goose.h`) | In-process queries and concurrent sessions over Apache Arrow C Streams |
| **Stateless Cluster & HTTP SDKs** | `goose serve` + `goose worker` / Python, TS & Go clients | Shared HTTP `/api/v1/jobs` gateway, elastic worker scale-out, and Web Console |

## Next Steps

- [Quickstart](/guide/quickstart) · [Workspace DSL (`Goosefile`)](/guide/workspace-dsl) · [CLI & REPL](/guide/cli-and-repl)
- [Python](/embed/python) · [C ABI & Rust](/embed/c-abi-and-rust) · [HTTP SDKs (TS & Go)](/embed/sdks)
- [Architecture Overview](/architecture/overview)
