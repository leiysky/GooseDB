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

//! End-to-end real-binary CLI tests for `--format jsonl` (`--format ndjson` alias):
//! - Local zero-catalog SQL piped as compact JSONL with native unescaped nested `Variant` JSON.
//! - Remote coordinator query streamed as JSONL.

use std::process::Command;

use serde_json::Value;

use crate::common::CliFixture;
use crate::common::start_server;

#[test]
fn cli_pipe_closure_is_success_without_stderr_in_every_output_format() {
    use std::process::Stdio;
    for format in ["table", "json", "jsonl", "csv"] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_goose"))
            .args([
                "sql",
                "--format",
                format,
                "-c",
                "SELECT REPEAT('x', 200000)",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(child.stdout.take());
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "{format}: {:?}", output.status);
        assert!(output.stderr.is_empty(), "{format}: {:?}", output.stderr);
    }
}

#[test]
fn cli_local_format_jsonl_and_ndjson_emit_unescaped_variant_json() {
    let fixture = CliFixture::new();
    let dir = &fixture.0;

    let jsonl_input = dir.join("events.jsonl");
    std::fs::write(
        &jsonl_input,
        concat!(
            r#"{"id":1,"service":"checkout","meta":{"region":"us","latency_ms":12}}"#,
            "\n",
            r#"{"id":2,"service":"search","meta":{"region":"eu","latency_ms":45}}"#,
            "\n",
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_goose");
    let sql = format!(
        "SELECT id, service, meta FROM '{}' ORDER BY id",
        jsonl_input.display()
    );

    for fmt in ["jsonl", "ndjson"] {
        let out = Command::new(bin)
            .args([sql.as_str(), "--format", fmt])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "goose --format {fmt} failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8(out.stdout).unwrap();
        let lines: Vec<&str> = stdout.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "expected exactly 2 JSONL lines for --format {fmt}: {stdout}"
        );

        let r0: Value = serde_json::from_str(lines[0]).unwrap();
        let r1: Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(r0["id"], 1);
        assert_eq!(r0["service"], "checkout");
        // Variant must be emitted as a native JSON object, NEVER a double-escaped JSON string!
        assert!(
            r0["meta"].is_object(),
            "expected Variant column as raw JSON object, got {:?}",
            r0["meta"]
        );
        assert_eq!(r0["meta"]["region"], "us");
        assert_eq!(r0["meta"]["latency_ms"], 12);

        assert_eq!(r1["id"], 2);
        assert_eq!(r1["service"], "search");
        assert_eq!(r1["meta"]["region"], "eu");
        assert_eq!(r1["meta"]["latency_ms"], 45);
    }
}

#[test]
fn cli_remote_format_jsonl_and_ndjson_stream_clean_objects() {
    let fixture = CliFixture::new();
    let dir = &fixture.0;

    let jsonl_input = dir.join("items.jsonl");
    std::fs::write(
        &jsonl_input,
        concat!(
            r#"{"id":10,"payload":{"ok":true,"tags":["fast","open"]}}"#,
            "\n",
            r#"{"id":20,"payload":{"ok":false,"tags":["retry"]}}"#,
            "\n",
        ),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_goose");
    let cfg_home = dir.join("cfg_home");
    std::fs::create_dir_all(&cfg_home).unwrap();
    let mut server = Command::new(bin);
    server
        .env("XDG_CONFIG_HOME", &cfg_home)
        .env("HOME", &cfg_home);
    let (srv, url) = start_server(server, &[dir.to_str().unwrap()]);

    let sql = format!(
        "SELECT id, payload FROM '{}' ORDER BY id",
        jsonl_input.display()
    );
    let submit = Command::new(bin)
        .env("XDG_CONFIG_HOME", &cfg_home)
        .env("HOME", &cfg_home)
        .args(["sql", "--endpoint", &url, "-c", &sql, "--format", "jsonl"])
        .output()
        .unwrap();
    drop(srv);

    assert!(
        submit.status.success(),
        "goose sql --format jsonl failed: stderr={}",
        String::from_utf8_lossy(&submit.stderr)
    );
    let stdout = String::from_utf8(submit.stdout).unwrap();
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 2, "expected 2 JSONL lines: {stdout}");
    let r0: Value = serde_json::from_str(lines[0]).unwrap();
    let r1: Value = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(r0["id"], 10);
    assert!(r0["payload"].is_object());
    assert_eq!(r0["payload"]["ok"], true);
    assert_eq!(r1["id"], 20);
    assert_eq!(r1["payload"]["tags"][0], "retry");
}
