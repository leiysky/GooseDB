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
    if let Some(allowed) = expected {
        if normal != allowed.iter().copied().collect() {
            return Err(format!(
                "{} requires normal direct dependencies {allowed:?}, found {normal:?}",
                package.name
            ));
        }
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

fn production_tokens(source: &str) -> Vec<Token<'_>> {
    let raw = rust_tokens(source, false);
    let mut production = Vec::with_capacity(raw.len());
    let mut blocks = Vec::new();
    let mut index = 0;
    while index < raw.len() {
        let remaining = &raw[index..];
        if starts_with(remaining, &["#", "!", "[", "cfg", "(", "test", ")", "]"]) {
            let Some((block_start, output_start)) = blocks.pop() else {
                return Vec::new();
            };
            production.truncate(output_start);
            index = after_pair(&raw, block_start, "{", "}");
            continue;
        }
        let attribute_len = if starts_with(remaining, &["#", "[", "cfg", "(", "test", ")", "]"]) {
            7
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
            _ if token.text == "disallowed_methods" => {
                Some("disallowed method suppressions belong in the host boundary")
            }
            _ => None,
        };
        if let Some(violation) = violation {
            return Err(source_violation(path, source, token.offset, violation));
        }
    }
    Ok(())
}

fn check_source(path: &str, source: &str) -> Result<(), String> {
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
    if !LIBRARIES.contains(&package) || parts.next() != Some("src") {
        return Ok(());
    }
    let tokens = production_tokens(source);
    for (index, token) in tokens.iter().enumerate() {
        let remaining = &tokens[index..];
        let violation = match remaining {
            [printer, bang, ..]
                if matches!(printer.text, "println" | "eprintln") && bang.text == "!" =>
            {
                Some("library output must use a return value or structured logging")
            }
            _ if has_string_error(remaining) => Some("library errors must use a typed error"),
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

fn check_repository() -> Result<(), String> {
    if std::path::Path::new("docs/rfcs").exists() {
        return Err("Clean-sheet source must not include docs/rfcs".to_owned());
    }
    for path in git_files(&["--cached", "--others", "--exclude-standard", "--", "crates"])? {
        if path.ends_with(".rs") && std::path::Path::new(&path).exists() {
            let source =
                std::fs::read_to_string(&path).map_err(|error| format!("{path}: {error}"))?;
            check_source(&path, &source)?;
        }
    }
    for path in git_files(&["--", "*.rs", "*.md"])? {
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
        assert!(check_source(
            LIB,
            &format!("{source} fn run() {{ println!(\"wrong\"); }}")
        )
        .is_err());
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
    fn flags_case_insensitive_clean_sheet_wording() {
        let phrase = ["InSpIrEd", "BY"].join(" ");
        assert!(check_clean_sheet("README.md", &format!("First line\n{phrase} a design")).is_err());
        assert!(check_clean_sheet("README.md", "Goose uses columnar execution.").is_ok());
    }
}
