---
title: Contributing
description: How to build, test, lint, and write documentation for GooseDB.
---

# Contributing to GooseDB

GooseDB targets **Rust 1.98.0 (MSRV)** on edition `2024` with strict crate dependency boundaries, typed errors, and multi-mode differential SQL verification. For the complete engineering charter, seeded SQL test replay, and release publishing checklist, see [CONTRIBUTING.md](https://github.com/GeeseLabs/GooseDB/blob/main/CONTRIBUTING.md) in the repository root.

## Tooling Setup

```sh
rustup toolchain install 1.98.0 --profile minimal
rustup toolchain install stable --profile minimal --component clippy
rustup toolchain install nightly --profile minimal --component rustfmt
cargo install --locked hawkeye cargo-deny taplo-cli typos-cli
```

## Verification Gates

Run the workspace gates before opening a pull request:

```sh
cargo x policy
cargo x check
cargo x lint
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace
RUSTFLAGS="-D warnings" cargo x test
RUSTUP_TOOLCHAIN=1.98.0 RUSTFLAGS="-D warnings" cargo x check
cargo x bench --quick
```

Use `cargo x lint --fix` to apply safe Clippy fixes, format Rust and TOML, and update Apache-2.0 headers.

## Documentation & Release Notes

- Follow the [Documentation Style Guide](/contributing/doc-style) when editing guides, reference pages, architecture docs, or [CHANGELOG.md](https://github.com/GeeseLabs/GooseDB/blob/main/CHANGELOG.md).
- To preview or build the documentation site locally:

```sh
npm --prefix docs ci
npm --prefix docs run dev
npm --prefix docs run build
node docs/scripts/check-blog.mjs
```

- See [Architecture](/architecture/) and [Crate boundaries](/architecture/crates) before adding dependencies across workspace crates.
