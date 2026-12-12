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

use std::process::Command;

use crate::common::CliFixture;
use crate::common::start_server;

#[test]
fn cli_idle_exit_secs_exits_cleanly_zero() {
    let bin = env!("CARGO_BIN_EXE_goose");
    let output = Command::new(bin)
        .env_remove("RUST_LOG")
        .args([
            "serve",
            "--http",
            "127.0.0.1:0",
            "--idle-exit-secs",
            "1",
            "--drain-timeout-secs",
            "5",
        ])
        .output()
        .expect("spawn goose serve --idle-exit-secs 1");
    let startup = String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| event["event"] == "startup")
        .expect("structured startup event");
    assert_eq!(startup["role"], "serve");
    assert_eq!(startup["level"], "INFO");
    for key in ["job_id", "stage", "fragment", "attempt", "worker_id"] {
        assert!(startup.get(key).is_some_and(serde_json::Value::is_null));
    }
    #[cfg(unix)]
    assert!(
        startup["fd_soft_limit"].as_u64().unwrap() <= startup["fd_hard_limit"].as_u64().unwrap()
    );
    assert!(
        output.status.success(),
        "goose serve --idle-exit-secs 1 failed: status={:?}, stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn cli_worker_direct_by_default_honors_goose_idle_exit_secs() {
    let bin = env!("CARGO_BIN_EXE_goose");
    let fixture = CliFixture::new();
    let mut server = Command::new(bin);
    server.env("HOME", &fixture.0);
    let (srv, url) = start_server(server, &[]);

    // Direct TCP worker by default, exiting cleanly via
    // `GOOSE_IDLE_EXIT_SECS=1`.
    let worker_out = Command::new(bin)
        .env_remove("RUST_LOG")
        .env("GOOSE_IDLE_EXIT_SECS", "1")
        .env("POD_IP", "192.0.2.1")
        .args([
            "worker",
            "--join",
            &url,
            "--id",
            "direct-idle-worker",
            "--memory-limit",
            "128MiB",
            "--threads",
            "2",
        ])
        .output()
        .expect("run goose worker direct-by-default");

    drop(srv);

    let startup = String::from_utf8_lossy(&worker_out.stderr)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| event["event"] == "startup")
        .expect("worker startup event");
    assert!(startup.get("scratch_dir").is_none());
    assert!(startup["slot_capacity"].as_u64().unwrap() > 0);
    let root = startup["worker_pool_limit_bytes"]
        .as_u64()
        .unwrap_or(u64::MAX);
    assert_eq!(startup["stage_memory_limit_bytes"], root.min(128 << 20));
    assert!(
        startup["shuffle_pool_limit_bytes"]
            .as_u64()
            .is_some_and(|n| n > 0 && n <= root)
    );

    assert!(
        worker_out.status.success(),
        "goose worker --join (direct by default + GOOSE_IDLE_EXIT_SECS=1) failed: status={:?}, stderr={}",
        worker_out.status,
        String::from_utf8_lossy(&worker_out.stderr)
    );
}

#[test]
fn invalid_worker_config_fails_before_join() {
    for (key, value, diagnostic) in [
        ("GOOSE_THREADS", "0", "threads must be positive"),
        (
            "GOOSE_SHUFFLE_INBOX_LIMIT",
            "1GiB",
            "GOOSE_SHUFFLE_INBOX_LIMIT",
        ),
        ("GOOSE_MEMORY_LIMIT", "0B", "memory_limit must be positive"),
        (
            "GOOSE_SHUFFLE_FORCE_SPILL",
            "typo",
            "GOOSE_SHUFFLE_FORCE_SPILL",
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_goose"))
            .env(key, value)
            .arg("worker")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success());
        assert!(stderr.contains(diagnostic), "{stderr}");
    }
}
