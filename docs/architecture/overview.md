# Architecture Overview

goose separates logical plans, columnar vectors, execution pipelines, storage I/O, and cluster control across 12 Rust crates (MSRV `1.98`).

## 1. Crate Boundaries (`xtask/src/policy.rs`)

Normal dependencies are checked mechanically by `cargo x lint`:

| Crate | Responsibility | Normal Dependency Boundary |
| --- | --- | --- |
| `goose-ir` | Logical plans, typed/untyped exprs, `ColumnId`, `ErrorCode`, schemas, `UniqueKeySet`, shared `stats::cardinality`/`scan`, allocation-free plan/expr traversals, `Variant`, `GlobalContext`, `TenantTag`, `WfqClock` | **Exact**: `hashcrew`, `stacksafe` only |
| `goose-vector` | 64-byte aligned vectors, `StringView`, `BinaryView`, `SelectivityVector`, `GooseFrame`, storage traits (`TableSource`, `SinkRuntime`, `SpillRuntime`, `ShuffleStore`, `WorkerStorageProvider`) | **Exact**: `goose-ir`, `exn`, `macroweave` |
| `goose-function` | Type-checked scalar/aggregate/window registry, range pruning, kernels | **Exact**: `goose-ir`, `goose-vector`, `exn`, `macroweave`, `regex`, `stacksafe` |
| `goose-optimizer` | Pre-routing RBO/CTE extraction and post-admission topology-aware `JoinReorder` backed by `goose-ir::stats` | **Exact**: `goose-function`, `goose-ir`, `goose-vector`, `stacksafe` |
| `goose-sql` | SQL parser, binder, `SHOW`/`OPTIMIZE`/`CALL`, `$name` params, splitter | **Exact**: `goose-function`, `goose-ir`, `exn`, `nom`, `nom-rule`, `stacksafe` |
| `goose-io` | OpenDAL, `cache2`, `WeightedIoLimiter`, `.goose` (`GOOSEDB1`), Parquet/Iceberg/text, `FormatDriver`, `workspace` DSL, `auth`, `arrow_ipc`, `credentials`, `http_client`, LZ4 spill, Arrow FFI, `sample` | Owns `apache-avro`, `arrow-ipc`, `cache2`, `crc32fast`, `flate2`, `lz4_flex`, `opendal`, `opendal-http-transport-reqwest`, `roaring`, `snap`, `zstd`, Arrow/Parquet, `aws-lc-rs`/`base64`/`subtle`; **forbids** engine crates |
| `goose-exec` | Quantum morsel pipelines, `MemoryPool`, external spill, distributed exchange | **Exact**: `goose-function`, `goose-ir`, `goose-vector`, `crossbeam-deque`, `datasketches`, `exn`, `fastant`, `parking_lot`, `stacksafe` |
| `goose-dataframe` | `Database`, CoW `Session`, `QueryStream`, `ExecutionProgressSnapshot`, Arrow Stream, 11-symbol `goose.h` | **Exact**: `goose-exec`, `goose-function`, `goose-io`, `goose-ir`, `goose-optimizer`, `goose-sql`, `goose-vector`, `exn` |
| `goose-control` | Ephemeral coordinators, `/api/v1/jobs`, Prometheus `/metrics`, provisioners, web console | **Exact**: `asyncband`, `blake3`, `goose-dataframe`, `goose-exec`, `goose-io`, `goose-ir`, `goose-optimizer`, `goose-sql`, `goose-vector`, `bytes`, `exn`, `fastant`, `fastrace`, `log`, `parking_lot`, `serde`, `serde_json`, `tokio` |
| `goose-cli` | Single `goose` binary (`sql`, `serve`, `worker`) | `goose-dataframe`, `fastant`, `clap`, `toml`, `reqwest`, `logforth`, `asyncband`; **forbids** `IO_ONLY`, `arrow-*`, `parquet` |
| `goose-test-utils` | Row-wise oracle, `.slt` runner, 4-mode differential harness | Workspace crates + `exn`, `stacksafe` |
| `goose-bench` | Fixed-seed benchmark suite (`cargo x bench`) | Workspace crates + `fastant`, `serde`, `serde_json` |

Core engine crates (`goose-ir`, `goose-vector`, `goose-function`, `goose-optimizer`, `goose-exec`) forbid `goose-io`, `tokio`, `serde`, `arrow-*`, `parquet`, `cache2`, `flate2`, `lz4_flex`, `opendal`, and `zstd`. Host env, clock, and CPU-count reads route through `goose_ir::GlobalContext` (`HostMode::System` vs `HostMode::Hermetic`). Library crates forbid `#[allow(...)]`, `Result<_, String>`, `println!`, and `eprintln!`.

## 2. Query Lifecycle

```text
Pure SQL (+ bound $params)
  ▼ goose-sql (UntypedExpr -> goose-function::type_check -> Expr + ColumnId)
LogicalPlan
  ▼ goose-optimizer (optimize_pre_routing: normalize, fixed-point RBO, WithCtes/CteRef; finalize_for_topology: single topology-aware JoinReorder + cleanup)
Optimized LogicalPlan
  ▼ goose-exec (PhysicalPlanner: unified distribution/uniqueness/ordering/lineage properties + build_side + StageExecutionMode: auto | interactive | batch)
PhysicalPlan
  ├─► Local / Pull Stream: MorselDispatcher + cooperative scan tail stealing + generational DriverSignal wakeups + MemoryPool + LZ4 spill (pull-based external sort merge)
  └─► Cluster (Worker Protocol v1; mismatched peers rejected at handshake): Coordinator compiles dependency-driven StageDag -> embeds EncodedStageScan + bounded-load Rendezvous worker_ring (load-balanced for loopback local Parquet sharing the host page cache) -> direct-TCP workers -> 64-bucket credit-window multiplexed shuffle (cost-gated zero-retention direct push, direct AlignedSlab single-frame ingress, uncompressed loopback DirectTcp, HotLocal inline memory-only replay, replication-budget-bounded hot-bucket skew split, adaptive KeyRange/Bloom pruning & AQE) or packed ObjectStore shuffle (one immutable data segment + merged index/completion manifest; manifest-only on empty output; coalesced Range GETs + p95 hedging + bulk delete) -> Credit-Paced Root Stream / Sink
```

- **Columnar memory**: 64-byte aligned `AlignedBuffer<T>`/`AlignedSlab` with deduplicated `MemoryPool` refcounting, shared `FixedColumnBuilder`, bitpacked `SelectivityVector`, and 64-byte aligned `GooseFrame` (`GSF1` v1) for zero-copy shuffle/spill mounting.
- **Vectorized kernels & 3-layer WFQ**: Width-dispatched/columnar-packed `AggHashTable<K>` (inline upper-bit string `TAG_SLOTS`, density-gated `StringArena` adoption, slab-backed `Variant` keys, borrowed `ViewExtrema`, batch-majority integer precombination, contiguous narrow-integer & `64 KiB`-page UTF-8 `COUNT(DISTINCT)`, persistent `short_pair_groups`, probe-pipeline `UniqueGroup`), multi-hop deferred unique-join payload recovery fused with `HashAgg -> TopN`, packed scalar/decimal `HashJoinTable` (`IS NOT DISTINCT FROM`, parallel unique direct-index/flat builds, fused selected decimal products, contiguous `WitnessGroups`), `AsofJoin`, `SubqueryJoin`, `WindowExec` (including unordered whole-partition decimal broadcast over unchanged batches), normalized leading-bit `Sort` with pull-based external final merge, runtime filters (local, sibling grouped-build, cross-stage `KeyRange` across proven grouped probes & sealed Grace exact bitsets), late-materialized nested Parquet/Iceberg (worker `local_snapshot` reuse, resident small-object footer decoding, concurrent footer refill, forward-indexed page windows, adjacent native page-run coalescing, literal object-path pushdown, deferred prefetch arming after affinity split routing, and non-polluting off-owner replay views) + single-parse sibling-leaf JSONL/direct-to-column text scans, and `TenantTag`/`WfqClock` scheduling across `MorselThreadPool` (2.5 ms quanta, ~1 ns uncontended `should_yield()`, event-driven `DriverSignal` exchange wakes), `HostIoScheduler` / `WeightedIoLimiter` (per-attempt transport-layer object admission, transport-cancelled multipart abort cleanup, bounded async `ScanRefill`, and control-isolated multiplexed shuffle), and coordinator `Pool` (`goose_tenant_*`).
- **Stage execution, recovery & streaming results**: `StageExecutionMode` (`auto` default with cost-gated single-consumer zero-retention direct push, transitive `>= 4×` observed-volume retention escalation, and unpublished root/interior-barrier overlap; `interactive` pipelined MPP; `batch` stage-materialized fragment replay & AQE) is configured declaratively via `WorkspaceSpec`, `JobRequest.stage_execution_mode`, or C/Python config and echoed on `JobRecord.stage_execution_mode`. Unpublished read-only streaming or direct-push jobs retry from `ScanCheckpoint` at most once, automatically upgrading that retry to materialized `batch` retention while binding prepared overlap seats (`PREPARED_STAGE`) to worker instances and fencing in-flight `CreditJob` debits before retry. Under Worker Protocol **v1**, older peers are rejected at handshake, and object-store shuffle publishes one merged index/completion manifest per attempt (manifest-only when output is empty). Root stages stream credit-paced `GooseFrame`-encoded `RowVector` batches to coordinators for incremental durable result storage or HTTP-negotiated single-reader `stream_arrow` live cursors (withholding Arrow EOS and HTTP terminators until terminal job publication commits).
- **Storage traits**: `goose-exec` calls `goose-vector::source` traits (`TableSource`, `SinkRuntime`, `SpillRuntime`, `ShuffleStore`, `WorkerStorageProvider`) injected by `goose-dataframe` and `goose-control`.

### SQL grammar and diagnostics

`validate_sql_syntax` parses one statement without a catalog. `sql_to_statement` uses the same grammar, then binds the syntax tree against the session. For example, `CALL tpch(0)` has a valid argument list. Binding reports the invalid query number at `0`. Read-only submission also checks sample arguments before permitting a query.

New productions belong in `goose-sql/src/syntax/parser/`. Compose token rules for statement and clause structure and use the Pratt precedence table for scalar operators. The expression parser predicts its production from the leading token. A successful parse discards speculative errors without allocating messages. Rejected input replays the same rules over the same tokens to collect expected tokens and clause names. Preserve quoted names, option values and source ranges in the syntax tree. A new option's meaning belongs in its binder. For syntax changes, check the tree and original byte ranges in parser tests. For changes to SQL results, add a case under `tests/sqllogictest/` so the execution modes run the same SQL.

## 3. Quality Gates

```sh
cargo x lint
RUSTUP_TOOLCHAIN=1.98.0 RUSTFLAGS="-D warnings" cargo check --workspace --all-targets
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace
RUSTFLAGS="-D warnings" cargo x test
cargo x bench --quick
npm --prefix docs ci && npm --prefix docs run build
```

Verified with a row-wise oracle (`goose-test-utils`), declarative `.slt` golden suites across 4 modes (`Local`, `Parallel`, `Distributed`, `Forced-Spill`), 264 TPC-H cross-storage runs, `./scripts/verify-release.sh` (11 `goose.h` exports + C11 smoke), and `python/tests/test_goose.py` (stdlib + PyArrow Arrow C Stream).
