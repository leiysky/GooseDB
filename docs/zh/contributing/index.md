---
title: 贡献指南
description: GooseDB 的工具链要求、Crate 边界门禁、多模式差分 SQL 验证及文档与博客构建规范。
source: /contributing/index
---

# 参与贡献 GooseDB

GooseDB 采用 Rust `2024` Edition 开发，最低支持 Rust 版本为 **1.98.0（MSRV）**，并通过机械化门禁强制执行 Crate 依赖边界、强类型错误码与跨执行模式差分 SQL 验证。完整的九柱工程宪章、随机种子 SQL 失败回放与发版检查清单见仓库根目录的 [`CONTRIBUTING.md`](https://github.com/GeeseLabs/GooseDB/blob/main/CONTRIBUTING.md)。

## 1. 开发工具链安装

安装 MSRV `1.98.0`、`stable`（含 Clippy）、`nightly`（含 `rustfmt`）以及代码风格与许可证检查工具：

```sh
rustup toolchain install 1.98.0 --profile minimal
rustup toolchain install stable --profile minimal --component clippy
rustup toolchain install nightly --profile minimal --component rustfmt
cargo install --locked hawkeye cargo-deny taplo-cli typos-cli
```

## 2. Crate 边界与工作区验证门禁

提交 Pull Request 前请在本地运行完整验证门禁（`cargo x` 由仓库内的 `xtask` 实现）：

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

- **依赖与纯净度门禁（`cargo x policy`）**：校验全部 13 个工作区 Crate 的直接依赖白名单（确保核心层零 I/O，并将 OpenDAL、缓存与编解码依赖严格隔离在 `goose-io` 内）、单一宿主系统访问边界（`goose_ir::GlobalContext`）、库代码零 `println!`/`eprintln!` 与零 `Result<_, String>`，以及 Clean-Sheet 源码与文档措辞规范。跨 Crate 引入依赖前请先阅读 [系统架构总览](/zh/architecture/) 与 [Crate 依赖边界 (EN)](/architecture/crates)。
- **自动修复格式与许可证头**：运行 `cargo x lint --fix` 可自动应用安全的 Clippy 修复、格式化 Rust 与 TOML 文件并补齐 13 行 Apache-2.0 文件头，随后再次运行 `cargo x lint` 确认清零。

## 3. 多模式差分 SQL 测试

引擎查询语义变更必须在单线程、多线程并行、强制磁盘落盘以及分布式阶段执行模式下产出一致结果：

- **公开 SQL 逻辑测试**：位于 `tests/sqllogictest/`（`.slt`），跨 Crate 执行与多模式等价性测试位于 `crates/goose-test-utils/tests/`。
- **随机种子与优化器形状回放**：当方向性随机 SQL 测试报告差异时，可按日志输出的查询方向与种子精确单步复现：

```sh
GOOSE_SQL_DIRECTION=subqueries GOOSE_SQL_TEST_SEED=17 GOOSE_SQL_TEST_CASES=1 \
  cargo test -p goose-test-utils --test optimizer_shapes -- --nocapture
```

- **对抗性差分与文件损坏套件**：修改绑定器、算子或 `.goose` 存储解码器时，请额外运行独立参考求值器对比套件 `cargo test -p goose-exec --test sql_adversarial_diff` 与损坏恢复测试 `cargo test -p goose-io --test goose_db_corrupt_adversarial`。

## 4. 文档、架构图与博客校验

仅修改 `docs/`（或 `scripts/bench/export_site_json.py`）的 Pull Request 在 CI 中会跳过重型 Rust 编译门禁，但仍会严格执行 `typos`、`hawkeye check`、`cargo x policy` 以及完整文档站点构建：

- 编写指南、参考手册、架构专题或更新 [`CHANGELOG.md`](https://github.com/GeeseLabs/GooseDB/blob/main/CHANGELOG.md) 时，请遵循 [GooseDB 文档风格规范](/zh/contributing/doc-style)。
- 在本地校验声明式架构图、博客 Frontmatter 并构建 VitePress 文档站点：

```sh
npm --prefix docs ci
node docs/scripts/check-diagrams.mjs
node docs/scripts/check-blog.mjs
npm --prefix docs run build
```
