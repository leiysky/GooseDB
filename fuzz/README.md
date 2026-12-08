# Fuzz targets

Coverage-guided fuzz targets for the boundaries where GooseDB decodes or parses untrusted input.

| Target | Boundary |
| --- | --- |
| `fuzz_variant` | `Variant` binary decoding and `validate_deep`, `Variant` JSON parsing, and path parsing |
| `fuzz_goose_v2` | Native `.goose` files: superblock slots, catalog, stripes, pages, and statistics |
| `fuzz_wire_codec` | Distributed RPC messages, row vector chunks, and plan, expression, schema, scalar, type, sink, partitioning, and profile codecs |
| `fuzz_http_parser` | HTTP request framing and header parsing in the coordinator's HTTP server |
| `fuzz_sql_parser` | SQL statement splitting, lexing, parsing, and binding |
| `fuzz_arrow_ffi` | Arrow C Data Interface import of malformed schema and array descriptors |

Every target must return normally: malformed input should produce a typed error. A panic, a
hang, or a failed invariant is a bug. Values that decode must re-encode to a stable form
(`fuzz_wire_codec`), JSON that parses must render and parse back to an equal value
(`fuzz_variant`), and so on; see each entry point for its checks.

## Seeded smoke runs

Except for `fuzz_http_parser`, each target calls a `fuzz_once` function in
[`goose_test_utils::fuzz`](../crates/goose-test-utils/src/fuzz.rs). The workspace tests replay
each target's seed corpus and a fixed set of deterministic mutations, so `cargo test` covers
them without a fuzzing toolchain:

```sh
cargo test -p goose-test-utils --test fuzz_smoke
# A different mutation stream, or more cases per target:
GOOSE_FUZZ_SMOKE_SEED=7 GOOSE_FUZZ_SMOKE_CASES=20000 cargo test --release -p goose-test-utils --test fuzz_smoke
```

The HTTP parser is internal to `goose-control`; its seeded run is the
`mutated_requests_parse_or_fail_cleanly` unit test:

```sh
cargo test -p goose-control --lib mutated_requests_parse_or_fail_cleanly
```

A failing smoke case reports its case number and the input bytes in hex. Save the bytes to a
file and pass the file to the matching fuzz target to replay it.

## Coverage-guided fuzzing

This directory is a separate Cargo workspace, so the engine workspace never builds it. It
requires a nightly toolchain and [`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz):

```sh
cargo install cargo-fuzz
cd fuzz
cargo +nightly fuzz list
cargo +nightly fuzz run fuzz_variant -- -max_total_time=300
```

Seed corpora give the structured targets a head start. Write them once, then pass the target's
directory to `cargo fuzz run`:

```sh
GOOSE_FUZZ_CORPUS_DIR="$PWD/fuzz/corpus" cargo test -p goose-test-utils --test fuzz_smoke \
  write_seed_corpora -- --ignored
cd fuzz && cargo +nightly fuzz run fuzz_wire_codec corpus/fuzz_wire_codec
```

`cargo fuzz` stores crashing inputs under `artifacts/<target>/`. Reproduce one with
`cargo +nightly fuzz run <target> <artifact>`. Add a regression test for the fix next to the
code it changes.

`fuzz_goose_v2` writes each input to a temporary file, and `fuzz_http_parser` sends each input
to a loopback server, so both run more slowly than the in-memory targets.
