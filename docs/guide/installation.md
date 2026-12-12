---
title: Installation & Platforms
description: Installation options for pygoose wheels on PyPI, building the goose CLI and C11 library from source, running Docker Compose clusters, and importing TypeScript and Go clients.
---

# Installation & Platforms

Install the `pygoose` wheel for in-process SQL or an HTTP client. To start a coordinator or run SQL from a terminal, build the `goose` CLI or use Docker Compose. The Python wheel does not install the CLI.

For catalog routing and job recovery in the development version, [build the CLI and Python bindings together](/guide/local-to-cluster).

## Installation options

| Component | Distribution | Supported Platforms & Requirements | Install / Build Command |
| --- | --- | --- | --- |
| **Python (`pygoose`)** | PyPI prebuilt wheels | Python `3.10+`, zero Python dependencies; Linux `x86_64` & `aarch64` (`glibc >= 2.28`), macOS `14+` Apple silicon (`arm64`) | `pip install pygoose` |
| **CLI (`goose`)** | Source build (`goose-cli`) | Rust `1.98.0+` toolchain (Linux, macOS) | `cargo build --locked --release -p goose-cli` |
| **Coordinator & Worker Cluster** | Docker Compose (`deploy/compose.yaml`) | Docker Engine with Compose plugin | `docker compose -f deploy/compose.yaml up --build` |
| **Rust & C11 ABI (`goose.h`)** | Source build (`goose-dataframe`) | Rust `1.98.0+` or Docker (`--target cabi`) | `cargo build --locked --release -p goose-dataframe` |
| **TypeScript HTTP Client** | In-repository module (`sdks/typescript`) | Node.js `24+` (zero npm runtime dependencies) | Import `sdks/typescript/goose.ts` from checkout |
| **Go HTTP Client** | In-repository module (`sdks/go`) | Go `1.22+` (standard library only) | `go mod edit -replace` to local `sdks/go` |

## 1. Python (`pygoose` from PyPI)

`pygoose` bundles the native `libgoose_dataframe` engine inside platform wheels and requires zero third-party Python packages:

```sh
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install pygoose
python3 -c 'import pygoose; print(pygoose.version()); pygoose.sql("CALL tpch(6)").show()'
```

You can also install with `uv pip install pygoose`. Optional Apache Arrow consumers such as `pyarrow`, `polars`, and `pandas` interoperate zero-copy through the Arrow PyCapsule C Stream interface when installed in the same environment.

On platforms without a prebuilt native wheel, `pygoose` can still connect to remote `goose serve` coordinators over Python's standard HTTP library when built with `GOOSE_NO_BUNDLE_LIB=1`, or load a locally compiled library via `GOOSE_LIB_PATH`.

## 2. `goose` CLI from Source

Building the `goose` binary from source requires **Rust 1.98.0 or newer**:

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
cargo build --locked --release -p goose-cli
export PATH="$PWD/target/release:$PATH"
goose --version
```

The single `goose` executable provides local queries (`goose sql`), offline profiling (`goose profile`), `Goosefile` validation (`goose workspace`), remote job inspection (`goose job`), the HTTP coordinator (`goose serve`), and stateless workers (`goose worker`).

## 3. Local Coordinator & Worker Cluster (Docker Compose)

From a repository checkout, start a 3-node cluster (1 coordinator and 2 direct-TCP workers) without installing a local Rust toolchain:

```sh
git clone https://github.com/GeeseLabs/GooseDB.git
cd GooseDB
docker compose -f deploy/compose.yaml up --build
```

The default host binding is loopback. To change it, set `GOOSE_HTTP_PORT` to a host address and port, such as `127.0.0.1:9090`. Once healthy, open `http://127.0.0.1:8080` in a browser and unlock the embedded Web Console with the default local token `goose-dev-token`. Override `GOOSE_CLIENT_TOKEN` and `GOOSE_CLUSTER_TOKEN` before exposing the port beyond localhost.

## 4. Rust Crate & C11 Library (`libgoose_dataframe`)

Embed GooseDB in Rust applications by adding `goose-dataframe` from a workspace or git checkout, or compile the 12-symbol C11 shared and static libraries matching `crates/goose-dataframe/include/goose.h`:

```sh
cargo build --locked --release -p goose-dataframe
```

The build writes `libgoose_dataframe.so` (Linux) or `libgoose_dataframe.dylib` (macOS) and `libgoose_dataframe.a` under `target/release/`. To export Linux C11 libraries and `goose.h` into `./dist` using Docker without a local Rust toolchain:

```sh
docker build --target cabi --output dist .
```

## 5. TypeScript & Go Remote Clients

Until tagged package releases begin on npm and Go module proxies, reference the zero-dependency HTTP clients directly from a repository checkout:

- **TypeScript (`sdks/typescript`)**: Import `connect` from `./sdks/typescript/goose.ts` on Node.js `24+`.
- **Go (`sdks/go`)**: Map `github.com/GeeseLabs/GooseDB/sdks/go` to your local `sdks/go` directory with `go mod edit -replace`.

See [TypeScript & Go Clients](/guide/embed/sdks) for connection, parameter binding, and streaming examples.
