# Testing

GooseDB checks query results by running the same SQL in several execution modes and comparing the answers, with a simple row-by-row engine as the reference. A bug that appears only when a query spills, runs in parallel or runs on workers shows up as a difference between modes. The commands every change must pass are in [CONTRIBUTING.md](https://github.com/leiysky/GooseDB/blob/main/CONTRIBUTING.md#verification-gates).

## Reference engine

`goose-test-utils` contains a row-wise oracle: a slow engine that evaluates queries one row at a time. Its results are the expected answers for differential tests.

## SQL logic tests

Declarative golden tests live in `tests/sqllogictest/` as `.slt` files. Each file runs in four modes:

- `Local`
- `Parallel`
- `Forced-Spill`, which forces operators to spill
- `Distributed`, which runs on TCP workers

## Other suites

- Each crate has an integration suite in `tests/it/main.rs`. Every test uses an isolated global context.
- Differential parity tests compare the four modes directly.
- `goose-exec/tests/sql_adversarial_diff.rs` checks NULL, NaN, subquery, window, grouping-set and outer-join edge cases against a reference evaluator written over plain Rust values, and `goose-io/tests/goose_db_corrupt_adversarial.rs` checks that truncated, bit-flipped and re-sealed `.goose` files fail cleanly on local and object-store reads.
- TPC-H runs across storage formats: 264 runs in total.
- `./scripts/verify-release.sh` checks the 11 `goose.h` exports and builds a C11 smoke test.
- The Python tests (`python/tests/test_goose.py`) run with `python3 -m unittest discover -s python/tests`. They cover the standard-library path and the PyArrow Arrow C Stream path.
- `goose-test-s3` runs interoperability tests against a pinned S3 test service.
- `goose-bench` is a fixed-seed benchmark suite, run with `cargo x bench`. It includes SSB and sink benchmarks.

## Check commands

The full list is in CONTRIBUTING.md. The architecture docs also referred to these:

```sh
cargo x check
cargo x lint
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace
RUSTFLAGS="-D warnings" cargo x test
RUSTUP_TOOLCHAIN=1.98.0 RUSTFLAGS="-D warnings" cargo x check
RUSTUP_TOOLCHAIN=1.98.0 RUSTFLAGS="-D warnings" cargo check --workspace --all-targets
cargo x bench --quick
npm --prefix docs ci && npm --prefix docs run build
```

The last line builds this documentation site.

## Code entry points

- `crates/goose-test-utils/`: oracle, `.slt` runner, parity harness, TPC-H data.
- `tests/sqllogictest/`: SQL logic tests.
- `crates/goose-bench/`: benchmarks.
- `crates/goose-test-s3/`: S3 interoperability.
