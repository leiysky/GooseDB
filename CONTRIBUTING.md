# Contributing to goose

goose runs SQL over open table and file formats on local disks and object storage. Query changes should preserve results across local and distributed execution and account for bytes read, peak memory, and intermediate rows.

goose targets **Rust 1.98.0 (MSRV)** on edition `2024` with `unsafe_op_in_unsafe_fn = "deny"`, `allow_attributes = "deny"`, and `allow_attributes_without_reason = "deny"`. Linting runs stable Clippy (with `clippy.toml` disallowed primitives), nightly `rustfmt`, `taplo`, `typos`, `hawkeye`, `cargo-deny`, and workspace dependency/source policy checks (`xtask/src/policy.rs`).

## Workspace

The engine crates live in `crates/`. Public SQL contracts are exercised in `tests/sqllogictest/` and cross-crate execution tests in `crates/goose-test-utils/tests/`. The language clients live in `python/` and `sdks/`. Run `cargo x --help` at the repository root for the supported development commands. The implementation is in [xtask](xtask/src/main.rs).

## Tooling Setup

```sh
rustup toolchain install 1.98.0 --profile minimal
rustup toolchain install stable --profile minimal --component clippy
rustup toolchain install nightly --profile minimal --component rustfmt
cargo install --locked hawkeye cargo-deny taplo-cli typos-cli
```

## Verification Gates

Run all workspace checks before opening a pull request (CI runs these alongside C ABI packaging verification and quick benchmarks):

```sh
cargo x policy
cargo x check
cargo x lint
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace
RUSTFLAGS="-D warnings" cargo x test
RUSTUP_TOOLCHAIN=1.98.0 RUSTFLAGS="-D warnings" cargo x check
cargo x bench --quick
cargo build --bin goose && cargo build -p goose-dataframe && ./scripts/verify-release.sh target/debug
```

Pull requests that only change `docs/` (or `scripts/bench/export_site_json.py`) skip the engine gates in CI. They still run `typos`, `hawkeye check`, `cargo x policy` and the documentation site build, and every gate job still reports so required checks are satisfied. Pushes to `main` always run the full suite.

Use `cargo x lint --fix` to apply safe Clippy fixes, format Rust and TOML, and update Apache-2.0 headers, then re-run `cargo x lint`. When editing the embedded Web Console under `console/`, run `npm --prefix console run build` to regenerate the committed offline bundle at `crates/goose-control/assets/console.html` (Rust builds and Docker images do not require Node.js).

### Object storage interoperability

Run `cargo test --locked -p goose-test-s3` to check the OpenDAL client against
the pinned s1 service. `scripts/verify-wheel.sh` installs the same s1 tag and
runs the Parquet and Iceberg request budgets against the installed wheel. Set
`GOOSE_TEST_S3_BIN` to use an existing s1 binary when reproducing the gate locally.

To upgrade s1, update the `s1` tag under `[workspace.dependencies]` in the root
`Cargo.toml` and in `scripts/verify-wheel.sh` in the same PR, refresh the workspace lockfile, and
run both checks.

## Regression Benchmarks

```sh
cargo x bench --quick
cargo x bench --save-baseline target/bench-before.json
cargo x bench --compare-baseline target/bench-before.json --max-regression-pct 10
```

Use the function examples to isolate CPU time spent evaluating prebuilt batches of 4,096 rows on one thread. Run the same examples with the same toolchain on both revisions. If a revision lacks the examples, copy the example sources and their shared `common/` directory into it before building.

```sh
cargo run --release -p goose-function --example functions
cargo run --release -p goose-function --example dictionary
cargo run --release -p goose-function --example patterns
```

Check the output hashes before comparing timings. Each line reports the median of seven samples in nanoseconds per row. For performance changes, alternate the order of the two binaries across five paired runs and report the median for each revision.

The dictionary example varies the number of entries from 16 to 4,096. The 4,096-entry case measures the fallback when every row has a distinct code. Use `length` as a control and check `plain_scan` in the query suite for the cost of summing lengths after a Parquet scan.

For complete queries, reuse the generated fact table to measure scalar expressions, grouped and filtered aggregates, and window offsets. Keep the same manifest and data directory for both binaries.

```sh
cargo x bench --rows 250000 --threads 1 --data-dir target/function-data --filter q01
python3 scripts/bench/function_suite.py target/function-data > target/functions.json
cargo x bench --threads 1 --query-suite target/functions.json --save-baseline target/functions-before.json
```

Use `--query-suite suite.json` to run SQL against an immutable local dataset. Paths resolve relative to the manifest. For example, this manifest benchmarks one Parquet table.

```json
{
  "dataset": "events-2026-01-01",
  "input_rows": 100000,
  "input_bytes": 3145728,
  "memory_limit_bytes": 1073741824,
  "tables": {"events": {"format": "parquet", "files": ["events.parquet"]}},
  "queries": {"event_count": "SELECT COUNT(*) FROM events"}
}
```

For an Iceberg table, supply `{"format":"iceberg","root":"events","snapshot_id":123}` as the table entry. A suite must specify its snapshot. A Parquet table can supply a `file_sizes` object mapping its declared paths to expected byte lengths; mismatches fail before timing. The throughput columns use the declared size of the whole input. The baseline records the manifest, query checksums and timings. Compare runs with the same manifest and execution settings.

```sh
cargo x bench --query-suite suite.json --save-baseline before.json
cargo x bench --query-suite suite.json --compare-baseline before.json
```

### Compare join estimates across storage formats

Build the probe and pass a read-only query to the comparison script. The probe uses
one local driver to measure cardinalities. Use the benchmark runner for timings.

```sh
cargo build -p goose-bench --example join-estimates
python3 scripts/compare-join-estimates.py tables.json query.sql \
  --probe target/debug/examples/join-estimates --output results --expect expected.json
```

Each entry in `tables.json` names one table and supplies its local `data` Parquet
path, Iceberg `metadata` path and numeric `snapshot` ID. Store the same rows in
both formats. The directory mount reads `<name>.parquet` for each table.
Use distinct output column lists for the leaves of each join component so the
script can verify which input each bit identifies across all three bindings.

The report records each enumerated subset's price, point estimate, upper bound
and source. The optional expectations file supplies `subset_count` and
`observations`. Each observation has a `mode` (mounted, parquet or iceberg),
`component`, `mask`, and `actual` row count. Set `max_q_error` for a point
estimate or `max_cost_ratio` for a risk-adjusted price. A certified upper bound
is checked whenever present. To execute a binding as well, supply
`"profile_limits": {"iceberg": {"max_q_error": 10, "min_match_fraction": 0.5}}`.
The executed plan must also have zero observed bound violations.

### Sampled filter selectivity

Setting `GOOSE_MICRO_SAMPLE=1` lets the optimizer evaluate a scan's predicates on
at most 65,536 rows of a local source with at least 100,000 rows. It does this only
when the predicates constrain several columns or the estimate fell back to a default.
`GOOSE_MICRO_SAMPLE=all` also samples object storage. Sampling is off by default.
To compare plans, estimates, timings and results with and without sampling, run:

```sh
cargo build --release -p goose-bench --example micro-sample
target/release/examples/micro-sample gen data 4000000 1
target/release/examples/micro-sample run data synthetic 5
target/release/examples/micro-sample run data tpch 3 5 7 8 9
```

### Cold reference comparison

An external runner can check an independently measured cold reference. Supply the intended candidate revision, query names and number of paired process blocks. Each pair uses the same dataset revision, storage profile and execution resources. The runner checks the returned rows before it sets `answers_match`.

```sh
python3 scripts/check-query-reference.py pairs.json --revision "$REVISION" --queries scan filter aggregate --blocks 5
```

The JSON envelope contains `candidate_revision`, `reference_revision`, `dataset_revision`, `storage_profile`, `"phase":"cold"` and a `pairs` array. Each entry has `query`, zero-based `block`, `candidate_seconds`, `reference_seconds` and `answers_match`. Every named query must be within 10% of its reference median by default. The command also prints the geometric mean. Missing measurements and incorrect answers fail the comparison.

The nightly SF100 workflow uses a Linux runner labeled `sf100`. Set the repository variables `GOOSE_SF100_MANIFEST` and `GOOSE_SF100_BASELINE` to the paths of the prepared dataset manifest and its historical report on that runner. The workflow runs on the default branch at eight threads and archives both the first report and any repeat for 30 days. A slowdown must exceed the percentage threshold and three times the sum of the baseline and current median absolute deviations. The same workload must cross both thresholds on an automatic second run to fail. Configuration or answer mismatches fail immediately. A maintainer promotes a report only after reviewing its input revision, answers, execution settings and timings. Preserve the prior version and record the source commit and run ID when switching the runner baseline. Nightly runs never replace it automatically. An empty manifest variable leaves the nightly job disabled.

### Replaying seeded SQL checks

Each optimizer direction has an independent seed stream. To replay a failing
seed, use the direction and starting seed printed by the test. For example:

```sh
GOOSE_SQL_DIRECTION=subqueries GOOSE_SQL_TEST_SEED=17 GOOSE_SQL_TEST_CASES=1 \
  cargo test -p goose-test-utils --test optimizer_shapes -- --nocapture
```

Choose `joins`, `subqueries`, `aggregate_window`, `sets_ctes`, or `predicates`.
For a coverage failure, replay the whole reported interval so the denominator
matches. The tests count a seed once per rule that actually changed a plan.
They compare result rows against the bound-plan interpreter and repeat the
comparison with each rule disabled in turn. NoREC compares two equivalent
counts. CERT reports when adding a predicate increases a comparable
cardinality estimate.

The nightly GitHub-hosted workflow builds the test binaries once and divides
100,000 consecutive seeds per direction into 32 shards. It also runs the
original `seeded_sql` suite across the same seed interval. The workflow run
number selects the starting offset, so rerunning a job repeats its interval.

To compare the existing directional generator, independent random query trees
and coverage-guided mutations, run the opt-in planning search on a host with
a thread CPU clock:

```sh
GOOSE_SQL_SEARCH_CPU_MS=5000 cargo test --release -p goose-test-utils \
  --test optimizer_shapes compare_random_and_coverage -- --ignored --nocapture
```

Each search gets the same planning-thread CPU budget. The report includes
the number of candidate queries, distinct changed-rule sets and distinct
parent/child operator pairs. The guided search keeps queries that add coverage
and mutates their typed layers. After the timed portion, the test checks
retained queries against the interpreter with all rules enabled and with each
rule disabled in turn. A result mismatch prints the setup, original query and a
shorter query when removing layers preserves the optimizer stage and row
difference.

## Crate Dependency Boundaries

Enforced mechanically across all 13 workspace crates by `xtask/src/policy.rs`. `IO_ONLY` is `apache-avro`, `arrow-ipc`, `cache2`, `crc32fast`, `flate2`, `lz4_flex`, `opendal`, `opendal-http-transport-reqwest`, `roaring`, `snap`, and `zstd`.

- `goose-ir`: `hashcrew`, `stacksafe` only.
- `goose-vector`: `goose-ir`, `exn`, `macroweave` only.
- `goose-function`: `goose-ir`, `goose-vector`, `exn`, `macroweave`, `regex`, `stacksafe` only.
- `goose-optimizer`: `goose-function`, `goose-ir`, `goose-vector`, `stacksafe` only.
- `goose-sql`: `goose-function`, `goose-ir`, `exn`, `nom`, `nom-rule`, `stacksafe` only.
- `goose-exec`: `goose-function`, `goose-ir`, `goose-vector`, `crossbeam-deque`, `datasketches`, `exn`, `fastant`, `parking_lot`, `stacksafe` only.
- `goose-dataframe`: `goose-exec`, `goose-function`, `goose-io`, `goose-ir`, `goose-optimizer`, `goose-sql`, `goose-vector`, `exn`, `parking_lot`, `tikv-jemallocator` only.
- `goose-control`: `asyncband`, `blake3`, `goose-dataframe`, `goose-exec`, `goose-io`, `goose-ir`, `goose-optimizer`, `goose-sql`, `goose-vector`, `bytes`, `exn`, `fastant`, `fastrace`, `libc`, `log`, `parking_lot`, `serde`, `serde_json`, `tokio` only.
- Core crates (`goose-ir`, `goose-vector`, `goose-function`, `goose-optimizer`, `goose-exec`) forbid normal dependencies on `goose-io`, `tokio`, `serde`, `arrow-array`, `arrow-buffer`, `arrow-schema`, `parquet`, and every `IO_ONLY` crate.
- `goose-io`: Exclusively owns the `IO_ONLY` crates (and isolates `arrow-*` and `parquet`). Must not depend on `goose-sql`, `goose-optimizer`, `goose-exec`, `goose-dataframe`, `goose-control`, or `goose-cli`.
- `goose-dataframe` owns the Rust allocator shared by the CLI and embedded library. Linux glibc on x86-64 and arm64 uses prefixed jemalloc. macOS and other targets use the system allocator. This crate must not depend on `goose-control` or `goose-cli`.
- `goose-control`: Must not depend on `goose-cli` or `IO_ONLY` crates.
- Test-only fixtures in `goose-io` (`SimulatedObjectStore`, the credential rotation fixture) compile only under `cfg(test)` or the `test-utils` / `credential-test-fixtures` features. Enable those features from `[dev-dependencies]`, or from `goose-bench`, never from a crate that ships. Workspace test runs enable them through dev-dependencies; run `cargo test -p goose-io --features test-utils` to include the simulated-store integration suites when testing `goose-io` alone.
- `goose-cli`: Must not depend on `IO_ONLY` crates, `arrow-array`, `arrow-buffer`, `arrow-ipc`, `arrow-schema`, or `parquet`.

## Query engine design

1. **General Optimization Only (Zero Overfitting)**: Every planner rule and execution optimization must derive from general relational properties (`LogicalProperties`), physical data layouts, and shared cost models. Never hardcode query templates, AST shapes, table names, or benchmark-specific shortcuts.
2. **Correctness & Pure Declarative SQL First**: Preserve exact type/NULL/overflow/NaN/decimal semantics, deterministic cancellation, and crash-safe recovery across all execution modes. Keep SQL strictly pure (`SELECT`/DML/DDL/`COPY`/`OPTIMIZE`); session mounts, secrets, settings, and `stage_execution_mode` (`auto | interactive | batch`) belong exclusively in `WorkspaceSpec`, `JobRequest`, and SDKs—never imperative SQL `SET`.
3. **Full Vectorization & Minimal Readable LOC**: Execute over 64-byte aligned vectors (`AlignedBuffer`, `SelectivityVector`, `GooseFrame`), compact width/macro-dispatched kernels (`macroweave`), and compiler auto-vectorization without hand-written CPU-specific intrinsics unless explicitly justified. Consolidate shared abstractions and prefer net-smaller, readable code over duplicated fast paths.
4. **Strict Crate DAG (`cargo x policy`)**:
   - `goose-ir` (`LogicalPlan`, `Expr`, `ErrorCode`, `Variant`, `GlobalContext`) -> `goose-vector` (columns, `GooseFrame`, storage traits) -> `goose-function` (registry, `type_check`, kernels) -> `goose-sql` | `goose-optimizer` | `goose-exec` (morsel engine, `MemoryPool`, WFQ, shuffle/AQE).
   - `goose-io` exclusively owns `IO_ONLY` (`opendal`, `cache2`, `parquet`, `apache-avro`, `arrow-ipc`, codecs, `.goose`, LZ4 spill). Core crates and `goose-cli` never depend on `IO_ONLY`, `arrow-*`, or `parquet`.
   - `goose-dataframe` exposes embedded `Database`/`Session` and the 12-symbol C11 ABI; `goose-control` runs stateless HTTP coordinators, active-active workers, and the single-file air-gapped Console; `goose-cli` provides the single `goose` binary.
5. **Single Host Boundary & Foundational Stack**: Route all OS/env/clock/parallelism/cgroup reads through `goose_ir::GlobalContext` (`crates/goose-ir/src/global.rs`). Use `fastant::Instant`, `fastrace`, `logforth`, `exn::Result<T, CrateError>`, `asyncband`, `parking_lot`, and `cache2` (`std::time::Instant`, `tokio::sync::*`, `std::sync::{Mutex, RwLock, Condvar}` outside the dependency-free `goose-ir` and `goose-vector`, library `println!`/`eprintln!`, `Result<_, String>`, and `#[allow(...)]` are denied; use `#[expect(..., reason = "...")]` only when unavoidable).
6. **Strict Resource & Failure Governance**: Account every operator, exchange, and cache under `MemoryPool`, `ScanByteBudget`, `QueryDeadline`, 3-layer WFQ (`TenantTag`), and `DiskSpillRuntime`. Distinguish pipelined `interactive` pre-publication whole-query retry (`ScanCheckpoint`) from materialized `batch` stage-fragment replay.
7. **Clean-Sheet Repository Discipline**: Keep source, docs, tests, and commit messages self-contained—zero external engine/product names, comparative wording, `"inspired"` phrasing, or `docs/rfcs`. Keep external cross-engine harnesses outside the repository.

## Review checklist

Review the design before interpreting benchmark results.

1. Check the public entry point, how rules compose, and where the implementation enforces each invariant.
2. Use one implementation for each concept. For example, the binder consumes the parser's tokens and syntax tree.
3. Encode required transitions in types so a caller cannot omit a step and silently produce a wrong result.
4. Reject incompatible peers and formats with a stable error code before execution. Under memory pressure, spill the largest spillable consumer before returning a resource error.
5. Separate proven bounds from estimates. With only two row counts, their product bounds an equijoin. Plan choice accounts for the uncertainty of missing statistics. EXPLAIN shows the bound, the estimate and the source of each.
6. Name constants for their meaning and document their origin. Name modules for the layer they implement.
7. Write verifiable facts in documentation and commit messages. Associate measurements with the revision tested.
8. Describe the benefit of a rewrite in terms a reviewer can check, such as simpler rules, precise errors, or an invariant enforced by a type.

## Nine-Pillar Engineering Charter

| Pillar | Standard | Mechanical Gate |
| --- | --- | --- |
| 1. Crate boundaries | Keep core crates pure/synchronous and isolate codecs/storage in `goose-io`. | `xtask/src/policy.rs` (`cargo x lint`) |
| 2. Foundational primitives | Use `fastant::Instant`, `fastrace`, `logforth`, `exn`, `asyncband`, and `cache2`. | `clippy.toml` (`disallowed-types` / `disallowed-methods`) |
| 3. Typed errors & purity | Preserve `goose_ir::ErrorCode` end-to-end; forbid `Result<_, String>`, `println!`, and `eprintln!` in library crates. | `xtask/src/policy.rs` source policy checks |
| 4. Single host/runtime boundary | Centralize all host OS reads (env, clock, parallelism, cgroup, host files) and shared runtime services on `goose_ir::GlobalContext`; enforce path/endpoint confinement and URI/secret redaction. | `clippy.toml` `disallowed-methods` + `xtask/src/policy.rs` `HOST_BOUNDARIES` |
| 5. Zero silent suppression | Fix warnings at the source; allow only reasoned `#[expect(..., reason = "...")]`; keep 13-line Apache-2.0 headers and clean dependencies. | `[workspace.lints.clippy]`, `hawkeye`, `cargo deny` |
| 6. Interface orthogonality & ABI | Keep CLI shorthands, SQL `OVERWRITE`/mount DDL, and protocol surfaces consistent; preserve the 12-symbol C11 ABI (`crates/goose-dataframe/include/goose.h`). | `scripts/verify-release.sh` in CI |
| 7. Principled execution | Base rewrites on relational properties and cost models; keep vector specialization under `MemoryPool`, selection-mask, deadline, and budget contracts. | Structural IDs, `MemoryPool` & spill tests |
| 8. Multi-mode verification | Validate semantics across local, distributed, spill, and protocol modes and guard regressions with deterministic benchmarks. | Differential oracle (`goose-test-utils`), `.slt`, `cargo x bench --quick` in CI |
| 9. Clean-sheet discipline | Keep code, docs, and commits self-contained without `docs/rfcs` or comparative wording. | `xtask/src/policy.rs` clean-sheet guard |

## Rust changes and regression tests

Name types for their role. Use `Options` for unvalidated caller input and `Config` for resolved settings. Logical and physical query plans have distinct engine contracts. Keep module interfaces small, put imports at the top, and let [rustfmt.toml](rustfmt.toml) determine import grouping. Use the narrowest visibility that serves a production caller.

### Test layers

Choose the smallest layer that can expose the regression. Give each test one reason to fail. Keep checks at a second layer when they establish a separate contract, such as cancellation releasing an active storage request after a query stops consuming rows.

| Command | Scope | Where to add a case |
| --- | --- | --- |
| `cargo x test --layer unit` | Private invariants, state transitions and algorithms | Beside the implementation under `#[cfg(test)]`. This also runs binary and test-enabled example harnesses. |
| `cargo x test --layer behavior` | Public API results, error codes, SQL semantics and plans | `tests/behavior.rs`, `tests/behavior/main.rs`, a focused contract suite, or `tests/sqllogictest/*.slt` |
| `cargo x test --layer integration` | Storage, worker coordination, spill, protocol and cross-mode interactions | `tests/it/main.rs` or a dedicated integration matrix |

Put `--layer` first after `test`. Append a name filter or `-- --list` to narrow or inspect a run. The runner discovers targets from Cargo metadata. External suites named `it` and the standalone matrices in [external_test_layer](xtask/src/main.rs) run in integration. Other external suites run in behavior. Run `cargo x test` locally for all three layers and doctests. CI reports each layer in a separate step of the same OS and Rust version job and runs `cargo test --workspace --doc` for doctests. A failing layer leaves the other layers enabled so each reports its own failures.

Use a barrier, notification, or controlled clock for scheduling and latency. Set timeouts to bound waits for progress. Verify cache hits, admission, cleanup and work saved with returned data, counters or observed state. Use benchmarks for throughput comparisons.

The SQL runner discovers top-level `.slt` files and gives each file its own session and scratch directory. Keep related setup and queries in one file. Behavior tests run standard suites with one and four local drivers. Integration tests repeat them under memory pressure and on TCP workers. The plan expectations in `rbo.slt` run with one driver. Each `query` declares one type character per output column, including for empty results. Use `rowsort` when order is unspecified and `nosort` to check an explicit order.

### Distributed layout property tests

Run `cargo test --locked -p goose-exec --lib layout_property` for the fixed-seed suite.
Set `PROPTEST_CASES=10000` and `PROPTEST_RNG_SEED` to a recorded unsigned integer
to replay a longer run. The nightly SQL correctness workflow logs its random seed and
runs 10,000 cases per property, including the TCP adaptive join check. Proptest shrinks a failure and saves its seed in
`proptest-regressions/`; commit the regression file with the fix.

### Seeded SQL correctness tests

The workspace tests run 12 reproducible cases with one and four drivers. Each case generates nullable integer relations, a nested predicate and a join, checks the typed results against the row interpreter, and verifies that the true, false and unknown partitions together preserve every original row. Each seed includes matching keys, duplicate rows, and an unmatched left key. The test checks that at least one predicate keeps a group of two or more rows while filtering out other joined rows. For left joins it also checks the NULL-padded row. It compares every attempted predicate, including ones that filter out all rows. After eight random predicates it uses a predicate with known passing and failing rows. Run with `-- --nocapture` to see coverage counts for each driver configuration.

Run a longer sweep with `GOOSE_SQL_TEST_SEED=1000 GOOSE_SQL_TEST_CASES=1000 cargo test -p goose-test-utils --test seeded_sql`. To replay a failure, use the reported seed and set `GOOSE_SQL_TEST_CASES=1`. The failure includes SQL with the input rows inline.

The reference evaluator and execution engine share the bound plan, so a type inference or implicit cast error introduced during binding can affect both results equally.

### Adversarial SQL and `.goose` corruption suites

`cargo test -p goose-exec --test sql_adversarial_diff` compares SQL results with a reference
evaluator written directly over Rust structs, independent of the binder and planner. Its tables
mix fixed edge rows (NULLs, empty strings, `i64::MAX`, NaN, signed zeros, infinities, decimal
bounds, duplicate and skewed keys) with seeded random rows. The queries cover three-valued
logic, `NOT IN` and quantified subqueries, correlated subqueries, shadowed CTE names, window
frames, `ROLLUP`/`CUBE`/`GROUPING SETS` with `HAVING`, guarded division, and outer, semi, anti
and non-equi joins, each on one driver and on four drivers with tiny batches. Expected
semantics follow [the type rules](docs/reference/sql/type-rules.md).

`cargo test -p goose-io --test goose_db_corrupt_adversarial` truncates, bit-flips and re-seals
valid multi-stripe `.goose` files and reads them through the local-file reader and an in-memory
object store. A read must fail with an error or return exactly the original rows. One test
repeats the absurd row-count cases in a child process limited to 2 GiB of address space, so an
allocation sized from untrusted metadata fails the test instead of passing on overcommit.

### Fuzzing untrusted input

`fuzz/` holds coverage-guided targets for the `Variant`, `.goose`, distributed wire, HTTP, SQL,
and Arrow C Data Interface decoders. It is a separate Cargo workspace that needs nightly
`cargo-fuzz`. The workspace tests also replay each target's seeds and a fixed set of
mutations (`cargo test -p goose-test-utils --test fuzz_smoke`). When you change a decoder or
parser, run its target for a few minutes. Add a seeded regression test for any crash it
finds. See [fuzz/README.md](fuzz/README.md).

### Optimizer plan snapshots

SQL fixtures in `tests/optimizer/` run through the public EXPLAIN entry point and snapshot
both logical and physical plans. Run `cargo test -p goose-dataframe sql_optimizer_plans`.
Focused optimizer rule tests compare the full indented plan, including scan projections,
pushed predicates and join keys. Run `cargo test -p goose-optimizer`. On a mismatch,
inspect the diff and the adjacent `.snap.new` file. To accept an intentional plan
change, run the affected test with `INSTA_UPDATE=always`, review the resulting
`.snap` diff, and commit it with the optimizer change.

## Documentation and release notes

Follow the [documentation style guide](docs/contributing/doc-style.md) when writing guides, architecture pages, and changelog entries.

Describe observable results, errors, and resource ownership at the API boundary. Link to files with repository-relative paths. Keep setup and operating instructions current in [the guides](docs/). Put historical changes in [CHANGELOG.md](CHANGELOG.md).

Maintain the Unreleased section against the last published version. Group related changes by their effect on callers. A performance entry names the workload and data scale; a breaking change describes what the caller must update. Fold fixes made during development into the final description of that feature. Internal tooling changes belong in the PR description.

## Publishing a release

The release workflow refuses to build when the tag disagrees with `Cargo.toml`'s `[workspace.package].version` or `python/pyproject.toml`'s `project.version`, so bump both before tagging. The tag is `v<version>`; the publish job also checks that the archives carry that version.

Uploads go to PyPI through the `pypi` environment, which requires an approval. Two rules keep a version uploadable:

- **Never delete a file from PyPI.** A deleted filename cannot be reused, not even for the same version, so a release that loses its sdist cannot regain it; only a new version can carry it.
- **Test uploads use a development version** (for example `1.0.0.dev0`), never a version you intend to release. Uploading and removing a real version's file burns that filename permanently.

If a filename was already burned, publish the rest of the version rather than bumping just to restore one file, and say in the release notes which file is missing and where else it can be obtained.

## Commits and pull requests

Give each commit and pull request a subject of the form `type: imperative summary` or `type(scope): imperative summary`. Choose a [configured type](.github/semantic.yml) and use the scope to name the affected subsystem when it helps. For example, `fix(io): preserve null rows in dictionary scans`. Use the commit body to explain why when the subject alone leaves the reason unclear.

The title check covers pull requests. When squash-merging, verify that the resulting commit subject follows the same convention.

In the PR description, summarize the observable change, its motivation, and the checks you ran. Include the input and expected result for a query fix. For performance changes, report the comparison method, scale, thread count, and mechanism measured. Include design notes when a reviewer needs to understand a tradeoff.
