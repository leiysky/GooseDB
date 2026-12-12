// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeSet;
use std::process::Command;

use serde::Deserialize;

#[derive(Deserialize)]
struct Metadata {
    packages: Vec<Package>,
}

#[derive(Deserialize)]
struct Package {
    name: String,
    dependencies: Vec<Dependency>,
}

#[derive(Deserialize)]
struct Dependency {
    name: String,
    kind: Option<String>,
}

const IO_ONLY: [&str; 11] = [
    "apache-avro",
    "arrow-ipc",
    "cache2",
    "crc32fast",
    "flate2",
    "lz4_flex",
    "opendal",
    "opendal-http-transport-reqwest",
    "roaring",
    "snap",
    "zstd",
];

fn dependencies(package: &Package) -> Result<(), String> {
    // Only normal (non-dev, non-build) dependencies define runtime crate boundaries.
    // Cargo reports the package name even for renamed, optional, and target-specific dependencies.
    let normal: BTreeSet<_> = package
        .dependencies
        .iter()
        .filter(|d| d.kind.is_none())
        .map(|d| d.name.as_str())
        .collect();

    let expected: Option<&[&str]> = match package.name.as_str() {
        "goose-ir" => Some(&["hashcrew", "stacksafe"]),
        "goose-vector" => Some(&["goose-ir", "exn", "macroweave"]),
        "goose-function" => Some(&[
            "goose-ir",
            "goose-vector",
            "exn",
            "macroweave",
            "regex",
            "stacksafe",
        ]),
        "goose-optimizer" => Some(&["goose-function", "goose-ir", "goose-vector", "stacksafe"]),
        "goose-sql" => Some(&[
            "goose-function",
            "goose-ir",
            "exn",
            "nom",
            "nom-rule",
            "stacksafe",
        ]),
        "goose-exec" => Some(&[
            "goose-function",
            "goose-ir",
            "goose-vector",
            "crossbeam-deque",
            "datasketches",
            "exn",
            "fastant",
            "parking_lot",
            "stacksafe",
        ]),
        "goose-dataframe" => Some(&[
            "goose-exec",
            "goose-function",
            "goose-io",
            "goose-ir",
            "goose-optimizer",
            "goose-sql",
            "goose-vector",
            "exn",
            "parking_lot",
            "tikv-jemallocator",
        ]),
        "goose-control" => Some(&[
            "asyncband",
            "blake3",
            "goose-dataframe",
            "goose-exec",
            "goose-io",
            "goose-ir",
            "goose-optimizer",
            "goose-sql",
            "goose-vector",
            "bytes",
            "exn",
            "fastant",
            "fastrace",
            "libc",
            "log",
            "parking_lot",
            "serde",
            "serde_json",
            "tokio",
        ]),
        _ => None,
    };
    if let Some(allowed) = expected
        && normal != allowed.iter().copied().collect()
    {
        return Err(format!(
            "{} requires normal direct dependencies {allowed:?}, found {normal:?}",
            package.name
        ));
    }

    if matches!(
        package.name.as_str(),
        "goose-ir" | "goose-vector" | "goose-function" | "goose-optimizer" | "goose-exec"
    ) {
        for forbidden in [
            "goose-io",
            "tokio",
            "serde",
            "arrow-array",
            "arrow-buffer",
            "arrow-schema",
            "parquet",
        ]
        .into_iter()
        .chain(IO_ONLY)
        {
            if normal.contains(forbidden) {
                return Err(format!(
                    "{} must not have normal dependency on {forbidden}",
                    package.name
                ));
            }
        }
    }

    if package.name == "goose-io" {
        for forbidden in [
            "goose-sql",
            "goose-optimizer",
            "goose-exec",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
        ] {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-io must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    if package.name == "goose-dataframe" {
        for forbidden in ["goose-control", "goose-cli"] {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-dataframe must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    let wall: &[&str] = match package.name.as_str() {
        "goose-control" => &["goose-cli"],
        "goose-cli" => &[
            "arrow-array",
            "arrow-buffer",
            "arrow-ipc",
            "arrow-schema",
            "parquet",
        ],
        _ => &[],
    };
    for forbidden in wall {
        if normal.contains(forbidden) {
            return Err(format!(
                "{} must not have normal dependency on {forbidden}",
                package.name
            ));
        }
    }

    if package.name != "goose-io" {
        for io_only in IO_ONLY {
            if normal.contains(io_only) {
                return Err(format!("{} uses {io_only} outside goose-io", package.name));
            }
        }
    }

    Ok(())
}

pub fn check() -> Result<(), String> {
    let output = Command::new("cargo")
        .args([
            "metadata",
            "--format-version",
            "1",
            "--all-features",
            "--no-deps",
        ])
        .output()
        .map_err(|e| e.to_string())?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    let metadata: Metadata = serde_json::from_slice(&output.stdout).map_err(|e| e.to_string())?;
    for pkg in &metadata.packages {
        dependencies(pkg)?;
    }
    check_repository()?;
    println!("Workspace dependency and source policy checks passed.");
    Ok(())
}

const HOST_BOUNDARIES: &[&str] = &[
    "crates/goose-ir/src/global.rs",
    "crates/goose-dataframe/build.rs",
];

const NON_BLOCKING_SCAN_CURSORS: &[&str] = &[
    "crates/goose-io/src/goose_db/scan/cursor.rs",
    "crates/goose-io/src/goose_db/scan/cursor/aggregate.rs",
    "crates/goose-io/src/parquet_reader/cursor.rs",
    "crates/goose-io/src/range_source.rs",
];

const LIBRARIES: &[&str] = &[
    "goose-ir",
    "goose-vector",
    "goose-function",
    "goose-optimizer",
    "goose-sql",
    "goose-io",
    "goose-exec",
    "goose-dataframe",
    "goose-control",
];

/// Foundation crates without a `parking_lot` dependency, which keep `std::sync` locks.
const STD_LOCKS: &[&str] = &["goose-ir", "goose-vector"];

/// Core engine and storage crates that must remain CPU-architecture-agnostic so
/// the compiler chooses instruction scheduling and vectorization uniformly.
const PORTABLE_CORE: &[&str] = &[
    "goose-ir",
    "goose-vector",
    "goose-function",
    "goose-optimizer",
    "goose-sql",
    "goose-io",
    "goose-exec",
];

#[derive(Clone, Copy)]
struct Token<'a> {
    text: &'a str,
    offset: usize,
}

fn raw_string_end(bytes: &[u8], start: usize) -> Option<usize> {
    let prefix = match bytes.get(start..)? {
        [b'r', ..] => 1,
        [b'b' | b'c', b'r', ..] => 2,
        _ => return None,
    };
    let hashes = bytes[start + prefix..]
        .iter()
        .take_while(|&&byte| byte == b'#')
        .count();
    let quote = start + prefix + hashes;
    if bytes.get(quote) != Some(&b'"') {
        return None;
    }
    let suffix = &bytes[quote + 1..];
    let end = suffix.iter().enumerate().find_map(|(index, &byte)| {
        (byte == b'"'
            && suffix.get(index + 1..index + 1 + hashes) == Some(&bytes[start + prefix..quote]))
        .then_some(quote + index + 2 + hashes)
    });
    Some(end.unwrap_or(bytes.len()))
}

fn quoted_end(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut end = start + 1;
    while let Some(&byte) = bytes.get(end) {
        end += 1;
        match byte {
            b'\\' => end = (end + 1).min(bytes.len()),
            byte if byte == quote => break,
            _ => {}
        }
    }
    end
}

fn comment_end(bytes: &[u8], start: usize) -> usize {
    let mut depth = 1;
    let mut index = start + 2;
    while index < bytes.len() && depth > 0 {
        match &bytes[index..] {
            [b'/', b'*', ..] => {
                depth += 1;
                index += 2;
            }
            [b'*', b'/', ..] => {
                depth -= 1;
                index += 2;
            }
            _ => index += 1,
        }
    }
    index
}

fn rust_tokens(source: &str, retain_strings: bool) -> Vec<Token<'_>> {
    let ident = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_' || !byte.is_ascii();
    let bytes = source.as_bytes();
    let mut index = 0;
    let mut tokens = Vec::new();
    while index < bytes.len() {
        let start = index;
        let byte = bytes[index];
        if byte.is_ascii_whitespace() {
            index += 1;
        } else if bytes[index..].starts_with(b"//") {
            index += bytes[index..]
                .iter()
                .position(|&byte| byte == b'\n')
                .unwrap_or(bytes.len() - index);
        } else if bytes[index..].starts_with(b"/*") {
            index = comment_end(bytes, index);
        } else if let Some(end) = raw_string_end(bytes, index) {
            index = end;
            if retain_strings {
                tokens.push(Token {
                    text: &source[start..index],
                    offset: start,
                });
            }
        } else if byte == b'"' || matches!(&bytes[index..], [b'b' | b'c', b'"', ..]) {
            index = quoted_end(bytes, index + usize::from(byte != b'"'), b'"');
            if retain_strings {
                tokens.push(Token {
                    text: &source[start..index],
                    offset: start,
                });
            }
        } else if byte == b'\'' || bytes[index..].starts_with(b"b'") {
            let quote = index + usize::from(byte == b'b');
            let first = quote + 1;
            if bytes.get(first) == Some(&b'\\') {
                index = quoted_end(bytes, quote, b'\'');
            } else if let Some(ch) = source[first..].chars().next() {
                let after = first + ch.len_utf8();
                if bytes.get(after) == Some(&b'\'') {
                    index = after + 1;
                }
            }
            if start == index {
                // This is a lifetime or label.
                index += 1;
                tokens.push(Token {
                    text: &source[start..index],
                    offset: start,
                });
            }
        } else {
            index += 1;
            if ident(byte) {
                while bytes.get(index).is_some_and(|&byte| ident(byte)) {
                    index += 1;
                }
            }
            tokens.push(Token {
                text: &source[start..index],
                offset: start,
            });
        }
    }
    tokens
}

fn starts_with(tokens: &[Token<'_>], expected: &[&str]) -> bool {
    tokens.len() >= expected.len()
        && tokens
            .iter()
            .zip(expected)
            .all(|(token, expected)| token.text == *expected)
}

fn after_pair(tokens: &[Token<'_>], start: usize, open: &str, close: &str) -> usize {
    let mut depth = 0;
    for (index, token) in tokens.iter().enumerate().skip(start) {
        if token.text == open {
            depth += 1;
        } else if token.text == close {
            depth -= 1;
            if depth == 0 {
                return index + 1;
            }
        }
    }
    tokens.len()
}

/// Splits the tokens between a predicate's parentheses at top-level commas.
fn cfg_arguments<'t, 'a>(tokens: &'t [Token<'a>]) -> Vec<&'t [Token<'a>]> {
    let mut arguments = Vec::new();
    let mut depth = 0_usize;
    let mut start = 0;
    for (index, token) in tokens.iter().enumerate() {
        match token.text {
            "(" => depth += 1,
            ")" => depth = depth.saturating_sub(1),
            "," if depth == 0 => {
                arguments.push(&tokens[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    arguments.push(&tokens[start..]);
    arguments.retain(|argument| !argument.is_empty());
    arguments
}

/// Returns whether a `cfg` predicate can hold only when compiling tests.
///
/// `all(..)` is test-only when any argument is; `any(..)` only when every argument is.
/// `any(test, feature = "x")` therefore stays production code, because enabling the
/// feature compiles it into a normal build.
fn cfg_test_only(predicate: &[Token<'_>]) -> bool {
    match predicate {
        [single] => single.text == "test",
        [operator, open, inner @ .., close] if open.text == "(" && close.text == ")" => {
            let arguments = cfg_arguments(inner);
            match operator.text {
                "all" => arguments.iter().any(|argument| cfg_test_only(argument)),
                "any" => {
                    !arguments.is_empty()
                        && arguments.iter().all(|argument| cfg_test_only(argument))
                }
                _ => false,
            }
        }
        _ => false,
    }
}

/// Matches a `#[cfg(..)]` or `#![cfg(..)]` attribute whose predicate is test-only.
/// Returns the attribute's token length and whether it is an inner attribute.
fn test_cfg(tokens: &[Token<'_>]) -> Option<(usize, bool)> {
    let inner = starts_with(tokens, &["#", "!"]);
    let open = 1 + usize::from(inner);
    if !starts_with(tokens, &["#"]) || !starts_with(tokens.get(open..)?, &["[", "cfg", "("]) {
        return None;
    }
    let close = after_pair(tokens, open + 2, "(", ")");
    if tokens.get(close)?.text != "]" {
        return None;
    }
    cfg_test_only(&tokens[open + 3..close - 1]).then_some((close + 1, inner))
}

fn is_async_test_attribute(tokens: &[Token<'_>]) -> bool {
    starts_with(tokens, &["#", "[", "tokio", ":", ":", "test"])
}

fn production_tokens(source: &str) -> Vec<Token<'_>> {
    let raw = rust_tokens(source, false);
    let mut production = Vec::with_capacity(raw.len());
    let mut blocks = Vec::new();
    let mut index = 0;
    while index < raw.len() {
        let remaining = &raw[index..];
        let cfg = test_cfg(remaining);
        if let Some((_, true)) = cfg {
            let Some((block_start, output_start)) = blocks.pop() else {
                return Vec::new();
            };
            production.truncate(output_start);
            index = after_pair(&raw, block_start, "{", "}");
            continue;
        }
        let attribute_len = if let Some((len, false)) = cfg {
            len
        } else if starts_with(remaining, &["#", "[", "test", "]"]) {
            4
        } else {
            match raw[index].text {
                "{" => blocks.push((index, production.len())),
                "}" => {
                    blocks.pop();
                }
                _ => {}
            }
            production.push(raw[index]);
            index += 1;
            continue;
        };
        index += attribute_len;
        while starts_with(&raw[index..], &["#", "["]) {
            index = after_pair(&raw, index + 1, "[", "]");
        }
        while index < raw.len() {
            match raw[index].text {
                "{" => {
                    index = after_pair(&raw, index, "{", "}");
                    break;
                }
                "(" => index = after_pair(&raw, index, "(", ")"),
                "[" => index = after_pair(&raw, index, "[", "]"),
                ";" => {
                    index += 1;
                    break;
                }
                _ => index += 1,
            }
        }
    }
    production
}

fn has_string_error(tokens: &[Token<'_>]) -> bool {
    if !starts_with(tokens, &["Result", "<"]) {
        return false;
    }
    let mut depth = 1;
    let mut comma = None;
    let mut index = 2;
    while index < tokens.len() {
        match tokens[index].text {
            "<" => depth += 1,
            ">" if tokens[index - 1].text != "-" => {
                depth -= 1;
                if depth == 0 {
                    return comma.is_some_and(|comma| {
                        let mut error: Vec<_> = tokens[comma + 1..index]
                            .iter()
                            .map(|token| token.text)
                            .collect();
                        if error.last() == Some(&",") {
                            error.pop();
                        }
                        matches!(
                            error.as_slice(),
                            ["String"] | ["std" | "alloc", ":", ":", "string", ":", ":", "String"]
                        )
                    });
                }
            }
            "(" => {
                index = after_pair(tokens, index, "(", ")");
                continue;
            }
            "[" => {
                index = after_pair(tokens, index, "[", "]");
                continue;
            }
            "," if depth == 1 && comma.is_none() => comma = Some(index),
            _ => {}
        }
        index += 1;
    }
    false
}

fn is_lock(token: &Token<'_>) -> bool {
    matches!(token.text, "Mutex" | "RwLock" | "Condvar")
}

/// Matches a lock after `sync::`, either directly or in a `{..}` import group.
fn sync_lock(tokens: &[Token<'_>]) -> bool {
    match tokens.first().map(|token| token.text) {
        Some("{") => tokens[..after_pair(tokens, 0, "{", "}")]
            .iter()
            .any(is_lock),
        _ => tokens.first().is_some_and(is_lock),
    }
}

/// Matches a path to a `std::sync` lock: `std::sync::Mutex`, `std::sync::{Arc, Mutex}`, or
/// `std::{sync::Mutex}`.
fn names_std_lock(tokens: &[Token<'_>]) -> bool {
    if !starts_with(tokens, &["std", ":", ":"]) {
        return false;
    }
    let path = &tokens[3..];
    if starts_with(path, &["sync", ":", ":"]) {
        return sync_lock(&path[3..]);
    }
    if !starts_with(path, &["{"]) {
        return false;
    }
    let group = &path[..after_pair(path, 0, "{", "}")];
    (0..group.len()).any(|index| {
        starts_with(&group[index..], &["sync", ":", ":"]) && sync_lock(&group[index + 3..])
    })
}

/// Matches CPU-architecture-specific gates, intrinsics, feature probes, or inline
/// assembly in portable core crates.
fn is_arch_specific(tokens: &[Token<'_>]) -> bool {
    let is_arch_path = |path: &[Token<'_>]| {
        if starts_with(path, &["arch", ":", ":"])
            || matches!(path, [single] if single.text == "arch")
        {
            return true;
        }
        if !starts_with(path, &["{"]) {
            return false;
        }
        let group = &path[..after_pair(path, 0, "{", "}")];
        (0..group.len()).any(|index| {
            starts_with(&group[index..], &["arch", ":", ":"])
                || (group[index].text == "arch"
                    && matches!(group.get(index + 1).map(|t| t.text), Some("," | "}" | "as")))
        })
    };
    match tokens {
        [ident, ..] if matches!(ident.text, "target_arch" | "target_feature") => true,
        [root, c1, c2, rest @ ..]
            if matches!(root.text, "std" | "core") && c1.text == ":" && c2.text == ":" =>
        {
            starts_with(rest, &["arch"]) || is_arch_path(rest)
        }
        [mac, bang, ..]
            if bang.text == "!"
                && (matches!(mac.text, "asm" | "global_asm" | "naked_asm")
                    || (mac.text.starts_with("is_")
                        && mac.text.ends_with("_feature_detected"))) =>
        {
            true
        }
        _ => false,
    }
}

fn source_violation(path: &str, source: &str, offset: usize, message: &str) -> String {
    let line = source[..offset]
        .bytes()
        .filter(|&byte| byte == b'\n')
        .count()
        + 1;
    format!("{path}:{line}: {message}")
}

fn check_host_source(path: &str, source: &str) -> Result<(), String> {
    let cgroup = ["/sys", "/fs", "/cgroup"].concat();
    let tokens = rust_tokens(source, true);
    for (index, token) in tokens.iter().enumerate() {
        let remaining = &tokens[index..];
        let violation = match remaining {
            [scope, first, second, function, ..]
                if first.text == ":"
                    && second.text == ":"
                    && match scope.text {
                        "env" => matches!(
                            function.text,
                            "var" | "var_os" | "vars" | "vars_os" | "home_dir"
                        ),
                        "SystemTime" => function.text == "now",
                        "thread" => function.text == "available_parallelism",
                        _ => false,
                    } =>
            {
                Some("host calls must use GlobalContext")
            }
            _ if token.text.contains(&cgroup) => Some("cgroup paths belong in GlobalContext"),
            _ if matches!(token.text, "disallowed_methods" | "disallowed_types") => {
                Some("disallowed method and type suppressions belong in the host boundary")
            }
            _ => None,
        };
        if let Some(violation) = violation {
            return Err(source_violation(path, source, token.offset, violation));
        }
    }
    Ok(())
}

#[cfg(test)]
fn check_source(path: &str, source: &str) -> Result<(), String> {
    check_file(path, source, false)
}

/// Checks one Rust source. A `test_only` file is declared by a test-only module, so the
/// library rules skip it; the host rules still apply.
fn check_file(path: &str, source: &str, test_only: bool) -> Result<(), String> {
    let mut parts = path.split('/');
    if parts.next() != Some("crates") {
        return Ok(());
    }
    if !HOST_BOUNDARIES.contains(&path) {
        check_host_source(path, source)?;
    }
    let Some(package) = parts.next() else {
        return Ok(());
    };
    if test_only || parts.next() != Some("src") {
        return Ok(());
    }
    let library = LIBRARIES.contains(&package);
    let std_locks = STD_LOCKS.contains(&package);
    let portable_core = PORTABLE_CORE.contains(&package);
    let tokens = production_tokens(source);
    for (index, token) in tokens.iter().enumerate() {
        let remaining = &tokens[index..];
        let violation = match remaining {
            [printer, bang, ..]
                if library
                    && matches!(printer.text, "println" | "eprintln")
                    && bang.text == "!" =>
            {
                Some("library output must use a return value or structured logging")
            }
            _ if library && has_string_error(remaining) => {
                Some("library errors must use a typed error")
            }
            _ if library && is_async_test_attribute(remaining) => {
                Some("async tests in library sources belong in a test-only module")
            }
            _ if !std_locks && names_std_lock(remaining) => {
                Some("use parking_lot::{Mutex, RwLock, Condvar} instead of std::sync locks")
            }
            _ if portable_core && is_arch_specific(remaining) => Some(
                "core crates must stay architecture-agnostic (no target_arch, std::arch, or inline asm)",
            ),
            [ident, ..]
                if matches!(
                    ident.text,
                    "block_in_place" | "block_on_io" | "block_on_cleanup_io"
                ) =>
            {
                Some(
                    "use channel/spawn onto goose-io (run_io / bounded channels) instead of block_in_place or block_on_io",
                )
            }
            [dot, method, open, ..]
                if library && dot.text == "." && method.text == "block_on" && open.text == "(" =>
            {
                Some(
                    "library crates must not call .block_on(..); submit futures to goose-io via run_io or bounded channels",
                )
            }
            [ident, ..]
                if NON_BLOCKING_SCAN_CURSORS.contains(&path)
                    && matches!(
                        ident.text,
                        "run_io" | "run_cleanup_io" | "try_get_chunks" | "get_chunks"
                    ) =>
            {
                Some(
                    "cooperative scan batch cursors must yield MorselPoll::PendingIo instead of blocking on run_io or get_chunks",
                )
            }
            _ => None,
        };
        if let Some(violation) = violation {
            return Err(source_violation(path, source, token.offset, violation));
        }
    }
    Ok(())
}

fn check_clean_sheet(path: &str, source: &str) -> Result<(), String> {
    let phrase = ["inspired", "by"].join(" ");
    if let Some(line) = source
        .lines()
        .position(|line| line.to_ascii_lowercase().contains(&phrase))
    {
        return Err(format!(
            "{path}:{}: clean-sheet wording violation",
            line + 1
        ));
    }
    Ok(())
}

fn git_files(args: &[&str]) -> Result<Vec<String>, String> {
    let output = Command::new("git")
        .args(["ls-files", "-z"])
        .args(args)
        .output()
        .map_err(|error| error.to_string())?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    let paths = String::from_utf8(output.stdout).map_err(|error| error.to_string())?;
    Ok(paths.split_terminator('\0').map(str::to_owned).collect())
}

/// Directory that holds the files of child modules declared in `path`.
fn module_directory(path: &str) -> String {
    let (directory, file) = path.rsplit_once('/').unwrap_or(("", path));
    if matches!(file, "lib.rs" | "main.rs" | "mod.rs") || directory.ends_with("/src/bin") {
        directory.to_owned()
    } else {
        format!("{directory}/{}", file.trim_end_matches(".rs"))
    }
}

/// Files and directory prefixes (ending in `/`) of the top-level `mod name;` declarations
/// in `source` that are compiled only for tests.
fn test_module_paths(path: &str, source: &str) -> Vec<String> {
    let tokens = rust_tokens(source, true);
    let mut found = Vec::new();
    let mut depth = 0_usize;
    let mut index = 0;
    while index < tokens.len() {
        if depth > 0 || !starts_with(&tokens[index..], &["#", "["]) {
            match tokens[index].text {
                "{" => depth += 1,
                "}" => depth = depth.saturating_sub(1),
                _ => {}
            }
            index += 1;
            continue;
        }
        let mut test_only = false;
        let mut file = None;
        while starts_with(&tokens[index..], &["#", "["]) {
            let end = after_pair(&tokens, index + 1, "[", "]");
            let attribute = &tokens[index..end];
            test_only |= test_cfg(attribute).is_some_and(|(len, _)| len == attribute.len());
            if let [_, _, name, equals, value, _] = attribute
                && name.text == "path"
                && equals.text == "="
            {
                file = value
                    .text
                    .strip_prefix('"')
                    .and_then(|value| value.strip_suffix('"'));
            }
            index = end;
        }
        if tokens.get(index).is_some_and(|token| token.text == "pub") {
            index += 1;
            if tokens.get(index).is_some_and(|token| token.text == "(") {
                index = after_pair(&tokens, index, "(", ")");
            }
        }
        if let [keyword, name, semicolon, ..] = &tokens[index.min(tokens.len())..]
            && test_only
            && keyword.text == "mod"
            && semicolon.text == ";"
        {
            match file {
                Some(file) => {
                    let directory = path.rsplit_once('/').map_or("", |(directory, _)| directory);
                    found.push(format!("{directory}/{file}"));
                }
                None => {
                    let directory = module_directory(path);
                    found.push(format!("{directory}/{}.rs", name.text));
                    found.push(format!("{directory}/{}/", name.text));
                }
            }
        }
    }
    found
}

fn check_repository() -> Result<(), String> {
    if std::path::Path::new("docs/rfcs").exists() {
        return Err("Clean-sheet source must not include docs/rfcs".to_owned());
    }
    let mut sources = Vec::new();
    for path in git_files(&["--cached", "--others", "--exclude-standard", "--", "crates"])? {
        if path.ends_with(".rs") && std::path::Path::new(&path).exists() {
            let source =
                std::fs::read_to_string(&path).map_err(|error| format!("{path}: {error}"))?;
            sources.push((path, source));
        }
    }
    let test_modules: Vec<_> = sources
        .iter()
        .flat_map(|(path, source)| test_module_paths(path, source))
        .collect();
    for (path, source) in &sources {
        let test_only = test_modules.iter().any(|module| {
            module == path || (module.ends_with('/') && path.starts_with(module.as_str()))
        });
        check_file(path, source, test_only)?;
    }
    for path in git_files(&[
        "--cached",
        "--others",
        "--exclude-standard",
        "--",
        "*.rs",
        "*.md",
    ])? {
        if !std::path::Path::new(&path).exists() {
            continue;
        }
        let source = std::fs::read_to_string(&path).map_err(|error| format!("{path}: {error}"))?;
        check_clean_sheet(&path, &source)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIB: &str = "crates/goose-exec/src/lib.rs";

    #[test]
    fn rejects_host_dependencies_outside_the_explicit_boundaries() {
        for source in [
            "env::var(\"KEY\")",
            "std::env :: var_os(\"KEY\")",
            "env::vars()",
            "env::vars_os()",
            "env::home_dir()",
            "SystemTime::now()",
            "thread::available_parallelism()",
            "#[expect(clippy::disallowed_methods, reason = \"test\")] fn f() {}",
            "#[allow(clippy::disallowed_methods)] fn f() {}",
            &format!(
                "const CGROUP: &str = \"{}\";",
                ["/sys", "/fs", "/cgroup"].concat()
            ),
        ] {
            for path in [
                LIB,
                "crates/goose-cli/src/main.rs",
                "crates/goose-exec/tests/a.rs",
            ] {
                assert!(check_source(path, source).is_err(), "{path}: {source}");
            }
            for path in HOST_BOUNDARIES {
                assert!(check_source(path, source).is_ok(), "{path}: {source}");
            }
        }
        assert!(check_source(LIB, "host.available_parallelism()").is_ok());
    }

    #[test]
    fn ignores_literal_comments_and_test_items() {
        let source = r####"
            // println!("no");
            /* outer /* env::vars() */ eprintln!("no") */
            const SOURCE: &str = r###"env::var("KEY"); println!("no")"###;
            const ESCAPED: &str = "eprintln!(\"no\")";
            #[cfg(test)]
            #[path = "example.rs"]
            mod fixtures {
                fn probe() -> Result<(), String> { println!("hello"); }
            }
            #[test]
            fn another_probe() { println!("no"); }
            fn run() -> Result<(), TypedError> { Ok(()) }
        "####;
        assert!(check_source(LIB, source).is_ok());
        let source = "#![cfg(test)]\nfn f() { println!(\"ok\"); }";
        assert!(check_source(LIB, source).is_ok());
        let source = "mod fixtures { #![cfg(test)] fn f() { println!(\"ok\"); } }";
        assert!(check_source(LIB, source).is_ok());
        assert!(
            check_source(
                LIB,
                &format!("{source} fn run() {{ println!(\"wrong\"); }}")
            )
            .is_err()
        );
    }

    #[test]
    fn detects_direct_output_and_string_errors_in_library_sources() {
        for source in [
            "println!(\"wrong\")",
            "eprintln!(\"wrong\")",
            "fn run() -> Result<Vec<(u8, u8)>, String> { todo!() }",
            "fn run() -> Result<(), std::string::String,> { todo!() }",
        ] {
            assert!(check_source(LIB, source).is_err(), "{source}");
            assert!(check_source("crates/goose-cli/src/main.rs", source).is_ok());
        }
        assert!(check_source(LIB, "fn run() -> Result<String, TypedError> { todo!() }").is_ok());
    }

    #[test]
    fn classifies_compound_test_cfg_predicates() {
        for (predicate, test_only) in [
            ("test", true),
            ("all(test, unix)", true),
            ("all(target_os = \"linux\", test)", true),
            ("all(test, any(unix, windows),)", true),
            ("any(test, all(test, unix))", true),
            ("any(test, feature = \"test-utils\")", false),
            ("not(test)", false),
            ("all(not(test), unix)", false),
            ("any()", false),
            ("unix", false),
        ] {
            let tokens = rust_tokens(predicate, false);
            assert_eq!(cfg_test_only(&tokens), test_only, "{predicate}");
        }
    }

    #[test]
    fn strips_compound_test_scopes_but_keeps_feature_gated_code() {
        for source in [
            "#[cfg(all(test, unix))] mod tests { fn f() { println!(\"ok\"); } }",
            "#[cfg(any(test, all(test, unix)))] fn f() { println!(\"ok\"); }",
            "#![cfg(all(test, target_os = \"linux\"))]\nfn f() { println!(\"ok\"); }",
            "mod m { #![cfg(all(unix, test))] fn f() { println!(\"ok\"); } }",
        ] {
            assert!(check_source(LIB, source).is_ok(), "{source}");
        }
        for source in [
            "#[cfg(any(test, feature = \"test-utils\"))] fn f() { println!(\"no\"); }",
            "#[cfg(not(test))] fn f() { println!(\"no\"); }",
            "mod m { #![cfg(any(test, unix))] fn f() { println!(\"no\"); } }",
        ] {
            assert!(check_source(LIB, source).is_err(), "{source}");
        }
    }

    #[test]
    fn rejects_async_tests_outside_test_scopes_in_library_sources() {
        let stray = "#[tokio::test(flavor = \"multi_thread\")] async fn probe() {}";
        assert!(check_source(LIB, stray).is_err());
        assert!(check_source(LIB, "#[tokio::test] async fn probe() {}").is_err());
        assert!(check_source("crates/goose-cli/src/main.rs", stray).is_ok());
        assert!(check_source("crates/goose-exec/tests/a.rs", stray).is_ok());
        assert!(check_file(LIB, stray, true).is_ok());
        for scope in ["cfg(test)", "cfg(all(test, unix))"] {
            let source = format!("#[{scope}] mod tests {{ {stray} }}");
            assert!(check_source(LIB, &source).is_ok(), "{source}");
        }
    }

    #[test]
    fn rejects_disallowed_type_suppressions_outside_the_host_boundary() {
        for source in [
            "#[allow(clippy::disallowed_types)] fn f() {}",
            "#[expect(clippy::disallowed_types, reason = \"test\")] fn f() {}",
        ] {
            assert!(check_source(LIB, source).is_err(), "{source}");
            assert!(check_source("crates/goose-exec/tests/a.rs", source).is_err());
            for path in HOST_BOUNDARIES {
                assert!(check_source(path, source).is_ok(), "{path}: {source}");
            }
        }
    }

    #[test]
    fn resolves_test_only_module_files() {
        let source = r#"
            #[cfg(test)]
            mod tests;
            #[cfg(all(test, unix))]
            pub(crate) mod unix_tests;
            #[cfg(test)]
            #[path = "fixtures/data.rs"]
            mod data;
            #[cfg(any(test, feature = "test-utils"))]
            pub mod sim;
            mod production;
            mod inline { #[cfg(test)] mod nested; }
        "#;
        assert_eq!(
            test_module_paths("crates/goose-io/src/lib.rs", source),
            [
                "crates/goose-io/src/tests.rs",
                "crates/goose-io/src/tests/",
                "crates/goose-io/src/unix_tests.rs",
                "crates/goose-io/src/unix_tests/",
                "crates/goose-io/src/fixtures/data.rs",
            ]
        );
        assert_eq!(
            test_module_paths("crates/goose-io/src/caching.rs", "#[cfg(test)] mod tests;"),
            [
                "crates/goose-io/src/caching/tests.rs",
                "crates/goose-io/src/caching/tests/"
            ]
        );
        assert_eq!(
            module_directory("crates/goose-io/src/object_store/mod.rs"),
            "crates/goose-io/src/object_store"
        );
    }

    #[test]
    fn rejects_std_locks_outside_foundation_crates() {
        for source in [
            "use std::sync::Mutex;",
            "use ::std::sync::RwLock;",
            "use std::sync::Condvar;",
            "use std::sync::{Arc, Mutex};",
            "use std::{collections::HashMap, sync::{Arc, RwLock}};",
            "struct S { m: std::sync::Mutex<u8> }",
            "fn f() { let m = std::sync::RwLock::new(0); }",
        ] {
            for path in [
                LIB,
                "crates/goose-io/src/lib.rs",
                "crates/goose-cli/src/main.rs",
                "crates/goose-bench/src/bin/ssb/main.rs",
            ] {
                assert!(check_source(path, source).is_err(), "{path}: {source}");
            }
            for path in [
                "crates/goose-ir/src/global.rs",
                "crates/goose-vector/src/scan_budget.rs",
                "crates/goose-io/tests/it/main.rs",
                "crates/goose-io/examples/tpchgen.rs",
            ] {
                assert!(check_source(path, source).is_ok(), "{path}: {source}");
            }
            assert!(check_file(LIB, source, true).is_ok(), "{source}");
            let scoped = format!("#[cfg(test)] mod tests {{ {source} }}");
            assert!(check_source(LIB, &scoped).is_ok(), "{scoped}");
        }
        for source in [
            "use parking_lot::Mutex;",
            "use std::sync::Arc;",
            "use std::sync::{atomic::AtomicU64, Arc, OnceLock};",
            "use std::sync::mpsc;",
            "use asyncband::mutex::Mutex;",
            "// std::sync::Mutex",
            "const DOC: &str = \"std::sync::Mutex\";",
        ] {
            assert!(check_source(LIB, source).is_ok(), "{source}");
        }
    }

    #[test]
    fn rejects_arch_specific_code_in_portable_core_crates() {
        for source in [
            "#[cfg(target_arch = \"x86_64\")] fn f() {}",
            "fn f() -> bool { cfg!(target_arch = \"aarch64\") }",
            "#[target_feature(enable = \"avx2\")] fn f() {}",
            "use std::arch::x86_64::_mm_prefetch;",
            "use core::arch::aarch64;",
            "use std::{ptr, arch::x86_64::_mm_prefetch};",
            "use core::{arch};",
            "fn f() { unsafe { asm!(\"nop\"); } }",
            "fn f() -> bool { is_x86_feature_detected!(\"avx2\") }",
            "fn f() -> bool { is_aarch64_feature_detected!(\"neon\") }",
        ] {
            for path in [
                LIB,
                "crates/goose-vector/src/lib.rs",
                "crates/goose-io/src/lib.rs",
            ] {
                assert!(check_source(path, source).is_err(), "{path}: {source}");
            }
            assert!(
                check_source("crates/goose-dataframe/src/allocator.rs", source).is_ok(),
                "{source}"
            );
            assert!(
                check_source("crates/goose-cli/src/profile/memory.rs", source).is_ok(),
                "{source}"
            );
            assert!(check_file(LIB, source, true).is_ok(), "{source}");
        }
        for source in [
            "#[cfg(target_endian = \"little\")] fn f() {}",
            "#[cfg(target_pointer_width = \"64\")] fn f() {}",
            "#[cfg(unix)] fn f() {}",
            "// std::arch::x86_64",
            "const DOC: &str = \"target_arch\";",
        ] {
            assert!(check_source(LIB, source).is_ok(), "{source}");
        }
    }

    #[test]
    fn flags_case_insensitive_clean_sheet_wording() {
        let phrase = ["InSpIrEd", "BY"].join(" ");
        assert!(check_clean_sheet("README.md", &format!("First line\n{phrase} a design")).is_err());
        assert!(check_clean_sheet("README.md", "Goose uses columnar execution.").is_ok());
    }

    #[test]
    fn rejects_block_in_place_and_ad_hoc_block_on_in_library_sources() {
        for source in [
            "fn f() { tokio::task::block_in_place(|| 1); }",
            "use tokio::task::block_in_place;",
            "fn f() { goose_io::block_on_io(async {}); }",
            "fn f() { block_on_cleanup_io(async {}); }",
        ] {
            for path in [
                LIB,
                "crates/goose-io/src/object_store.rs",
                "crates/goose-control/src/http_server/jobs.rs",
                "crates/goose-cli/src/main.rs",
            ] {
                assert!(check_source(path, source).is_err(), "{path}: {source}");
            }
            assert!(check_file(LIB, source, true).is_ok(), "{source}");
        }

        for source in [
            "fn f(rt: &tokio::runtime::Runtime) { rt.block_on(async {}); }",
            "fn f() { tokio::runtime::Handle::current().block_on(async {}); }",
        ] {
            for path in [
                LIB,
                "crates/goose-io/src/object_store.rs",
                "crates/goose-dataframe/src/database.rs",
                "crates/goose-control/src/http_server/jobs.rs",
            ] {
                assert!(check_source(path, source).is_err(), "{path}: {source}");
            }
            assert!(
                check_source("crates/goose-cli/src/main.rs", source).is_ok(),
                "{source}"
            );
            let test_fn = format!("#[test] {source}");
            assert!(check_source(LIB, &test_fn).is_ok(), "{test_fn}");
        }

        for source in [
            "fn f() { crate::run_io(async {}); }",
            "fn f(t: &PrefetchMorselTicket) { let _ = t.try_get_chunks(); }",
            "fn f(t: &PrefetchMorselTicket) { let _ = t.get_chunks(); }",
        ] {
            for path in NON_BLOCKING_SCAN_CURSORS {
                assert!(
                    check_source(path, source).is_err(),
                    "{path} accepts {source}"
                );
            }
        }
    }
}
