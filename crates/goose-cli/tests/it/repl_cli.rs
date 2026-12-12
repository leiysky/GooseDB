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

use std::path::Path;
use std::process::Command;

use crate::common::CliFixture;
use crate::common::pipe;
use crate::common::start_server;

fn command(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.current_dir(home)
        .env("HOME", home)
        .env("COLUMNS", "120")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_ENDPOINT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_TOKEN_FILE")
        .env_remove("GOOSE_WAREHOUSE")
        .env_remove("GOOSE_SERVER_CONFIG")
        .env_remove("GOOSE_ALLOW_LOCAL_PATHS");
    cmd
}

#[test]
fn embedded_cli_keeps_workspace_temp_tables_and_typed_stdin_in_one_session() {
    let home = CliFixture::new();
    let query =
        "use sample.tpch; CREATE TEMP TABLE t AS SELECT count(*) AS n FROM nation; SELECT n FROM t";
    let output = command(&home.0)
        .args(["sql", "--no-workspace", "--format", "jsonl", "-c", query])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .any(|line| line == r#"{"n":25}"#)
    );
    let data = pipe(
        command(&home.0),
        &[
            "sql",
            "--no-workspace",
            "--format",
            "jsonl",
            "-c",
            "SELECT sum(CAST(n AS BIGINT)) AS total FROM read_csv('-')",
        ],
        "n\n20\n22\n",
    );
    assert_eq!(data.trim(), r#"{"total":42}"#);
    let array = pipe(
        command(&home.0),
        &[
            "sql",
            "--no-workspace",
            "--format",
            "jsonl",
            "-c",
            "SELECT sum(n) AS total FROM '-'",
        ],
        "[\n  {\n   \"n\": 20\n },\n {\"n\": 22}\n]\n",
    );
    assert_eq!(array.trim(), r#"{"total":42}"#);
}

#[test]
fn local_workspace_reset_restores_the_startup_mount_and_warehouse() {
    let home = CliFixture::new();
    let startup = home.0.join("startup.goosefile");
    std::fs::write(&startup, "mount fixture sample \"tpch\"\nuse fixture\n").unwrap();
    let db = home.0.join("test.goose");
    let output = pipe(
        command(&home.0),
        &[
            db.to_str().unwrap(),
            "-w",
            startup.to_str().unwrap(),
            "--format",
            "jsonl",
        ],
        "unmount fixture;\n.workspace reset\n.workspace show\nSELECT count(*) AS n FROM nation;\n",
    );
    assert!(output.contains("mount main goose"), "{output}");
    assert!(output.contains("mount fixture sample"), "{output}");
    assert!(output.contains(r#"{"n":25}"#), "{output}");
}

#[test]
fn positional_sql_runs_samples_with_an_empty_workspace() {
    let home = CliFixture::new();
    for sql in [
        "CALL tpch(6)",
        "EXPLAIN CALL tpch(6)",
        "CALL sample_query('telemetry', 1)",
        "CALL sample_query('market', 1)",
    ] {
        let output = command(&home.0)
            .current_dir(&home.0)
            .arg(sql)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{sql}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!output.stdout.is_empty(), "{sql}");
    }
}

#[test]
fn repl_catalog_commands_accept_aliases_and_qualified_identifiers() {
    let home = CliFixture::new();
    let db = home.0.join("test.goose");
    let db = db.to_str().unwrap();
    let setup = command(&home.0)
        .args([
            db,
            "-c",
            "CREATE TABLE turtles AS SELECT 42 AS age; CREATE TABLE dogs AS SELECT 18 AS age;",
        ])
        .output()
        .unwrap();
    assert!(
        setup.status.success(),
        "{}",
        String::from_utf8_lossy(&setup.stderr)
    );
    let list = pipe(command(&home.0), &[db], ".tables;\n\\q;\n");
    assert!(list.contains("turtles") && list.contains("dogs"), "{list}");
    let filtered = pipe(
        command(&home.0),
        &[db, "--format", "jsonl"],
        "\\dt TURT%;\nexit;\n",
    );
    assert!(
        filtered.contains("turtles") && !filtered.contains("dogs"),
        "{filtered}"
    );
    let details = pipe(
        command(&home.0),
        &[db, "--format", "jsonl"],
        ".schema main.turtles;\n\\d main.turtles;\n.describe main.turtles;\n.summarize main.turtles;\n\\l;\nquit;\n",
    );
    assert_eq!(
        details.matches("\"column_name\":\"age\"").count(),
        4,
        "{details}"
    );
    assert!(details.contains("\"name\":\"main\""), "{details}");
}

#[test]
fn local_and_remote_repls_share_settings_and_output_destinations() {
    let home = CliFixture::new();
    std::fs::write(home.0.join("it's a file.sql"), "SELECT 22 AS from_file;").unwrap();
    std::fs::create_dir(home.0.join("warehouse")).unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &["warehouse"]);
    let input = concat!(
        ".mode;\n.maxrows;\n.width;\n.nullvalue;\n.headers;\n.timer;\n",
        ".profile;\n.explain;\n.echo;\n.output;\n",
        ".format tsv;\n.maxrows 1;\n.headers off;\n.nullvalue 'empty';\n",
        ".output results.tsv;\nSELECT NULL AS n, 11 AS v;\n",
        ".once 'once file.tsv';\n.echo on;\n\\i 'it''s a file.sql';\n.echo off;\n",
        "SELECT v FROM (VALUES (33),(44),(55)) AS t(v) ORDER BY v;\n",
        ".output stdout;\n\\timing on;\nSELECT 66 AS answer;\n\\timing off;\n",
        ".headers on;\n.mode box;\n.width 25;\n.profile    --export 'last profile.html' --no-sql;\n",
        "SELECT sum(v) AS value FROM (VALUES (38),(39)) t(v);\n.profile off;\n.profile on;\nSELECT 88;\n\\q;\n"
    );
    for args in [&["sql"][..], &["sql", "--endpoint", &endpoint][..]] {
        let result = pipe(command(&home.0), args, input);
        let report = home.0.join("last profile.html");
        let html = std::fs::read_to_string(&report).unwrap();
        let (_, data) = html
            .split_once("<script id=\"goose-profile\" type=\"application/json\">")
            .unwrap();
        let profile: serde_json::Value =
            serde_json::from_str(data.split_once("</script>").unwrap().0).unwrap();
        assert!(profile["sql"].is_null());
        assert!(profile["profile"].to_string().contains("Agg"));
        std::fs::remove_file(report).unwrap();
        assert!(
            result.starts_with("table\n0\nauto\nNULL\non\noff\noff\noff\noff\nstdout\n"),
            "{result}"
        );
        assert!(result.contains("66\n"));
        assert!(!result.contains("Time: "));
        assert!(
            result.contains("┌") && result.contains("value") && result.contains("77"),
            "{result}"
        );
        assert_eq!(
            std::fs::read_to_string(home.0.join("results.tsv")).unwrap(),
            "empty\t11\n33\n44\n55\n"
        );
        assert_eq!(
            std::fs::read_to_string(home.0.join("once file.tsv")).unwrap(),
            "SELECT 22 AS from_file\n22\n"
        );
    }
}

#[test]
fn repl_help_lists_sample_discovery_and_queries() {
    let home = CliFixture::new();
    let help = pipe(command(&home.0), &["sql"], ".help\n.quit\n");
    assert!(help.contains("\nSamples\n"), "{help}");
    for example in [
        "SELECT * FROM sample_datasets()",
        "SELECT * FROM sample_queries('telemetry')",
        "CALL tpch(6); SELECT * FROM sample.market.trades LIMIT 5;",
        "CALL dbgen(sf = 0.01)",
    ] {
        assert!(help.contains(example), "Missing {example}:\n{help}");
    }
}

#[test]
fn workspace_scaffolding_refuses_overwrite_and_uses_the_loaded_workspace() {
    let home = CliFixture::new();
    let created = command(&home.0)
        .args(["sql", "--init-workspace"])
        .output()
        .unwrap();
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let path = home.0.join("Goosefile");
    let starter = std::fs::read_to_string(&path).unwrap();
    assert!(
        starter.contains("iceberg_rest") && starter.contains("env(") && starter.contains("file(")
    );
    std::fs::write(&path, "// edited\n").unwrap();
    let second = command(&home.0)
        .args(["sql", "--init-workspace", "Goosefile"])
        .output()
        .unwrap();
    assert!(!second.status.success());
    assert_eq!(std::fs::read_to_string(path).unwrap(), "// edited\n");
    let output = pipe(
        command(&home.0),
        &["sql", "--format", "jsonl"],
        concat!(
            ".workspace init 'example workspace'\n",
            ".workspace load 'example workspace'\n",
            "mount demo sample \"tpch\" {\n  sf = 0.01\n}\nuse demo\n",
            "SELECT count(*) AS countries FROM nation;\nSELECT count(*) AS sample_countries FROM sample.tpch.nation;\n"
        ),
    );
    assert!(
        output.contains(r#"{"countries":25}"#) && output.contains(r#"{"sample_countries":25}"#),
        "{output}"
    );
    assert_eq!(
        std::fs::read_to_string(home.0.join("example workspace")).unwrap(),
        starter
    );
    let removed = command(&home.0)
        .args(["serve", "--state-dir", "."])
        .output()
        .unwrap();
    assert!(!removed.status.success());
    assert!(String::from_utf8_lossy(&removed.stderr).contains("--state-dir"));
}

#[test]
fn connect_switches_local_and_remote_sessions_with_fresh_workspaces() {
    let home = CliFixture::new();
    std::fs::write(home.0.join("test token"), "fixture-token\n").unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &["--token", "fixture-token"]);
    let input = format!(
        "CREATE TEMP TABLE private_rows AS SELECT 1 AS n;\n.connect {endpoint} --token-file 'test token'\nSELECT 42 AS remote_answer;\n.connect 'local file.goose'\nCREATE TABLE persistent AS SELECT 7 AS n;\n.connect :memory:\nSELECT 9 AS memory_answer;\n.connect 'local file.goose'\nSELECT n FROM persistent;\n"
    );
    let output = pipe(
        command(&home.0),
        &["sql", "--no-workspace", "--format", "jsonl"],
        &input,
    );
    for row in [
        r#"{"remote_answer":42}"#,
        r#"{"memory_answer":9}"#,
        r#"{"n":7}"#,
    ] {
        assert!(output.contains(row), "{output}");
    }
    assert!(!output.contains("fixture-token"));
}

#[cfg(unix)]
#[test]
fn real_terminal_switches_backend_continues_blocks_and_erases_progress() {
    let home = CliFixture::new();
    let (_server, endpoint) = start_server(
        command(&home.0),
        &[
            "--allow-local-paths",
            "--scale-out-threshold",
            "1B",
            "--threads",
            "2",
        ],
    );
    let _workers = ["progress-1", "progress-2"].map(|id| {
        crate::common::ServerGuard(
            command(&home.0)
                .args([
                    "worker",
                    "--join",
                    &endpoint,
                    "--id",
                    id,
                    "--threads",
                    "2",
                    "--direct-bind",
                    "127.0.0.1:0",
                ])
                .spawn()
                .unwrap(),
        )
    });
    let result = Command::new("python3")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/it/repl_terminal.py"
        ))
        .args([env!("CARGO_BIN_EXE_goose"), &endpoint])
        .current_dir(&home.0)
        .env("HOME", &home.0)
        .env_remove("GOOSE_ENDPOINT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_TOKEN_FILE")
        .env_remove("GOOSE_SERVER_CONFIG")
        .env_remove("GOOSE_ALLOW_LOCAL_PATHS")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_WAREHOUSE")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn local_and_remote_sql_errors_point_to_the_submitted_source() {
    let home = CliFixture::new();
    std::fs::create_dir(home.0.join("warehouse")).unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &["warehouse"]);
    for remote in [None, Some(endpoint.as_str())] {
        for (script, expected) in [
            (
                "SELECT 1;\nSELECT 2;\nSELECT 3;\r\n\tSELECT '雪', 1 + )",
                &[
                    "bad.sql:4:18",
                    "4 |     SELECT '雪', 1 + )",
                    "|                      ^",
                ][..],
            ),
            (
                "SELECT 1 +",
                &[
                    "bad.sql:1:11",
                    "1 | SELECT 1 +",
                    "|           ^ expected here",
                ],
            ),
            (
                "SELECT 1;\nSELECT '雪',\n  CAST(1 AS NUMERIC)",
                &[
                    "T0107",
                    "bad.sql:3:13",
                    "3 |   CAST(1 AS NUMERIC)",
                    "^^^^^^^",
                ],
            ),
            (
                "SELECT CASE\n WHEN TRUE THEN 1\n ELSE '错' END",
                &[
                    "T0101",
                    "bad.sql:3:7",
                    "- has type Int64",
                    "^^^^ has type Utf8",
                ],
            ),
        ] {
            std::fs::write(home.0.join("bad.sql"), script).unwrap();
            let mut cli = command(&home.0);
            cli.args(["sql", "--no-workspace", "-f", "bad.sql"]);
            if let Some(endpoint) = remote {
                cli.args(["--endpoint", endpoint]);
            }
            let output = cli.output().unwrap();
            assert_eq!(output.status.code(), Some(1));
            let diagnostic = String::from_utf8(output.stderr).unwrap();
            let title = diagnostic.lines().next().unwrap();
            assert!(
                !title.contains(" at Line: ") && !title.contains(" at line "),
                "{diagnostic}"
            );
            for expected in expected {
                assert!(
                    diagnostic.contains(expected),
                    "missing {expected:?}: {diagnostic}"
                );
            }
            assert!(!diagnostic.contains('\x1b'));
        }
    }
}

#[test]
fn errors_omit_source_that_contains_credentials() {
    let home = CliFixture::new();
    let output = command(&home.0)
        .args([
            "sql",
            "--no-workspace",
            "-c",
            "SELECT 'https://example.invalid/?access_token=private-example', )",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    let detail = String::from_utf8(output.stderr).unwrap();
    assert!(detail.contains("SQL:1:"), "{detail}");
    assert!(!detail.contains("private-example"));
}

#[test]
fn piped_read_reports_file_error_once_and_continues() {
    use std::io::Write;
    use std::process::Stdio;
    let home = CliFixture::new();
    std::fs::write(home.0.join("broken.sql"), "SELECT 1;\n SELECT 2 + )").unwrap();
    let mut cli = command(&home.0)
        .args(["sql", "--no-workspace", "--format", "jsonl"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    cli.stdin
        .take()
        .unwrap()
        .write_all(b".read broken.sql\nSELECT 42 AS answer;\n")
        .unwrap();
    let result = cli.wait_with_output().unwrap();
    assert_eq!(result.status.code(), Some(1));
    let diagnostic = String::from_utf8(result.stderr).unwrap();
    assert_eq!(
        diagnostic.matches("broken.sql:2:13").count(),
        1,
        "{diagnostic}"
    );
    assert!(
        String::from_utf8(result.stdout)
            .unwrap()
            .contains(r#"{"answer":42}"#)
    );
}

#[test]
fn settings_keep_credentials_with_the_named_coordinator() {
    let fixture = CliFixture::new();
    let user_dir = fixture.0.join("config/goose");
    std::fs::create_dir_all(&user_dir).unwrap();
    std::fs::write(user_dir.join("config.toml"),
        "[client]\nconnection='private'\n[connection.private]\nendpoint='https://a.invalid'\ntoken_file='a.token'\n[connection.public]\nendpoint='https://b.invalid'").unwrap();
    let project = fixture.0.join("goose.toml");
    let run = |args: &[&str]| {
        command(&fixture.0)
            .env("XDG_CONFIG_HOME", fixture.0.join("config"))
            .env_remove("GOOSE_CONNECTION")
            .env_remove("GOOSE_NO_CONFIG")
            .env_remove("GOOSE_CONFIG")
            .args(args)
            .output()
            .unwrap()
    };
    let report = run(&["config", "show"]);
    assert!(report.status.success());
    let text = String::from_utf8(report.stdout).unwrap();
    assert!(text.contains("a.token") && text.contains("(user)"));
    let report = run(&["config", "show", "--connection", "public"]);
    assert!(report.status.success());
    let text = String::from_utf8(report.stdout).unwrap();
    assert!(text.contains("https://b.invalid") && !text.contains("a.token"));
    for (invalid, reason) in [
        (
            "[client]\nconnection='private'",
            "Select the authenticated connection",
        ),
        (
            "[connection.private]\nendpoint='https://b.invalid'",
            "cannot redefine authenticated connection",
        ),
        (
            "[connection.unknown]\nendpoint='https://b.invalid'\ntoken='forbidden-value'",
            "connection.unknown.token",
        ),
        (
            "[connection]\nprivate=['https://b.invalid','forbidden-value']",
            "connection.private: expected a named connection table",
        ),
    ] {
        std::fs::write(&project, invalid).unwrap();
        let report = run(&["config", "show"]);
        assert!(!report.status.success());
        let error = String::from_utf8(report.stderr).unwrap();
        assert!(error.contains(reason), "{error}");
        assert!(!error.contains("forbidden-value"));
        assert!(run(&["--no-config", "config", "show"]).status.success());
    }
    std::fs::write(&project, "[client]\nconnection='public'").unwrap();
    let report = run(&["sql", "--token", "forbidden-value", "SELECT 1"]);
    let error = String::from_utf8(report.stderr).unwrap();
    assert!(!report.status.success());
    assert!(error.contains("Explicit credentials require"), "{error}");
    assert!(!error.contains("forbidden-value"));
}

#[test]
fn bare_command_and_timing_work_without_a_terminal() {
    let fixture = CliFixture::new();
    let bare = command(&fixture.0).output().unwrap();
    assert!(bare.status.success());
    assert!(
        String::from_utf8(bare.stdout)
            .unwrap()
            .contains("goose sql")
    );
    std::fs::create_dir(fixture.0.join("events")).unwrap();
    let directory = command(&fixture.0).arg("./events").output().unwrap();
    assert!(!directory.status.success());
    assert!(
        String::from_utf8(directory.stderr)
            .unwrap()
            .contains("goose sql <directory>")
    );
    for fmt in [
        "box", "table", "markdown", "json", "jsonl", "csv", "tsv", "line",
    ] {
        let output = command(&fixture.0)
            .args(["sql", "--timing", "--format", fmt, "SELECT 42 AS n"])
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(!String::from_utf8(output.stdout).unwrap().contains("Time:"));
        assert!(String::from_utf8(output.stderr).unwrap().contains("Time:"));
    }
    let off = command(&fixture.0)
        .env("GOOSE_TIMING", "1")
        .args(["sql", "--no-timing", "SELECT 1"])
        .output()
        .unwrap();
    assert!(off.status.success());
    assert!(!String::from_utf8(off.stderr).unwrap().contains("Time:"));
    let invalid = command(&fixture.0)
        .args(["sql", "nonsense"])
        .output()
        .unwrap();
    let error = String::from_utf8(invalid.stderr).unwrap();
    assert!(
        error.contains("command beginning with '.'") && error.contains("nonsense"),
        "{error}"
    );
}

#[test]
fn workspace_tools_format_comments_and_keep_credentials_offline() {
    let home = CliFixture::new();
    let path = home.0.join("Goosefile");
    let source = r#"# scope
secret sales s3 { secret=file("/missing-file-for-offline-test") # stored locally
 key_id="literal-credential-canary" scope="s3://records/" }
mount files directory "s3://records/logs"
mount fixture sample "tpch"
"#;
    std::fs::write(&path, source).unwrap();
    let run = |args: &[&str]| {
        command(&home.0)
            .arg("workspace")
            .args(args)
            .output()
            .unwrap()
    };
    assert!(run(&["check"]).status.success());
    let plan = run(&["plan", "--format", "json"]);
    assert!(
        plan.status.success(),
        "{}",
        String::from_utf8_lossy(&plan.stderr)
    );
    let output = String::from_utf8(plan.stdout).unwrap();
    assert!(!output.contains("credential-canary") && !output.contains("missing-file"));
    let plan: serde_json::Value = serde_json::from_str(&output).unwrap();
    assert_eq!(plan["mounts"][0]["auth"], "secret.sales");
    assert!(
        plan["mounts"][1]["tables"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "nation")
    );
    assert_eq!(
        run(&["check", "--posture", "remote"]).status.code(),
        Some(1)
    );
    assert_eq!(run(&["check", "missing"]).status.code(), Some(2));
    assert_eq!(run(&["fmt", "--check"]).status.code(), Some(1));
    assert!(run(&["fmt", "--write"]).status.success());
    assert!(run(&["fmt", "--check"]).status.success());
    let formatted = std::fs::read_to_string(&path).unwrap();
    assert!(formatted.contains("file(\"/missing-file-for-offline-test\") # stored locally"));
    assert!(formatted.find("  secret =").unwrap() < formatted.find("  key_id =").unwrap());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::fs::symlink;
        std::fs::write(&path, source).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let link = home.0.join("linked");
        symlink(&path, &link).unwrap();
        assert!(run(&["fmt", "linked", "--write"]).status.success());
        assert!(link.is_symlink());
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(std::fs::read_to_string(path).unwrap(), formatted);
    }
}

#[test]
fn workspace_tools_check_and_report_declared_settings() {
    let home = CliFixture::new();
    let path = home.0.join("Goosefile");
    let run = |args: &[&str]| {
        command(&home.0)
            .arg("workspace")
            .args(args)
            .output()
            .unwrap()
    };
    std::fs::write(&path, "# distributed\nset stage_execution_mod = \"batch\"").unwrap();
    let check = run(&["check", "--format", "json"]);
    assert_eq!(check.status.code(), Some(1));
    let error: serde_json::Value = serde_json::from_slice(&check.stdout).unwrap();
    assert_eq!(error["diagnostics"][0]["line"], 2);
    assert!(
        error["diagnostics"][0]["message"]
            .as_str()
            .unwrap()
            .contains("stage_execution_mode")
    );

    std::fs::write(
        &path,
        "set stage_execution_mode = \"batch\"\nset max_inflight_reads = 8",
    )
    .unwrap();
    let plan = run(&["plan", "--format", "json"]);
    let output: serde_json::Value = serde_json::from_slice(&plan.stdout).unwrap();
    assert_eq!(output["settings"]["stage_execution_mode"], "batch");
    assert_eq!(output["settings"]["max_inflight_reads"], 8);
    let text = String::from_utf8(run(&["plan"]).stdout).unwrap();
    assert!(text.contains("set stage_execution_mode = \"batch\""));
}

#[test]
fn temporary_settings_restore_the_loaded_value() {
    let home = CliFixture::new();
    std::fs::write(
        home.0.join("Goosefile"),
        "set stage_execution_mode = \"interactive\"\n",
    )
    .unwrap();
    let result = pipe(
        command(&home.0),
        &["sql"],
        ".settings stage_execution_mode\nset stage_execution_mode = \"batch\";\n.settings stage_execution_mode\nunset stage_execution_mode;\n.settings stage_execution_mode\n",
    );
    assert_eq!(
        result.matches("interactive\" (Goosefile)").count(),
        2,
        "{result}"
    );
    assert!(result.contains("batch\" (session)"), "{result}");
}

#[test]
fn piped_workspace_declaration_and_query_share_a_line() {
    let home = CliFixture::new();
    let output = pipe(
        command(&home.0),
        &["sql", "--no-workspace", "--format", "jsonl"],
        "use sample.tpch; SELECT count(*) AS n FROM nation;\n.SETTINGS stage_execution_mode\n",
    );
    assert!(output.lines().any(|line| line == r#"{"n":25}"#), "{output}");
    assert!(
        output.contains("stage_execution_mode = auto (engine default)"),
        "{output}"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn workspace_check_reports_a_full_stdout_without_panicking() {
    let home = CliFixture::new();
    std::fs::write(home.0.join("Goosefile"), "unknown declaration\n").unwrap();
    for (format, status) in [("json", 2), ("text", 1)] {
        let full = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap();
        let output = command(&home.0)
            .args(["workspace", "check", "--format", format])
            .stdout(full)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(status), "{format}: {stderr}");
        assert!(!stderr.contains("panicked"), "{format}: {stderr}");
    }
}
