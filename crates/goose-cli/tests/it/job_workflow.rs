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

use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::process::Output;
use std::process::Stdio;
use std::time::Duration;

use goose_control::http_post_json;
use goose_control::http_request;
use serde_json::Value;
use serde_json::json;

use crate::common::CliFixture;
use crate::common::ServerGuard;
use crate::common::start_server;

fn command(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.env("HOME", home)
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_ENDPOINT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_WAREHOUSE");
    cmd
}

async fn result_rows(url: &str, job: &Value) -> Value {
    let id = job["job_id"].as_u64().unwrap();
    let result = http_request(
        "GET",
        &format!("{url}/{id}/results"),
        None,
        &[("Accept", "application/json")],
    )
    .await
    .unwrap();
    serde_json::from_slice::<Value>(&result.body).unwrap()["rows"].take()
}

fn checked_output(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn local_scan_samples_reach_sql_and_cli_profiles() {
    let home = CliFixture::new();
    let path = home.0.join("profile.csv");
    std::fs::write(&path, "qty\n1\n2\n3\n").unwrap();
    let sql = format!("SELECT SUM(qty) FROM '{}'", path.display());
    let run = |args: &[&str]| checked_output(command(&home.0).args(args).output().unwrap());
    let exported = home.0.join("operators.html");
    let output = run(&[
        "sql",
        "--no-workspace",
        "--profile",
        "--export",
        exported.to_str().unwrap(),
        "--format",
        "json",
        &sql,
    ]);
    let json: Value = serde_json::from_str(&output).unwrap();
    let report = std::fs::read_to_string(exported).unwrap();
    let (_, data) = report
        .split_once("<script id=\"goose-profile\" type=\"application/json\">")
        .unwrap();
    let exported: Value = serde_json::from_str(data.split_once("</script>").unwrap().0).unwrap();
    assert_eq!(exported["sql"], sql);
    assert_eq!(exported["profile"], json["profile"]);
    assert!(exported.get("rows").is_none());
    fn scan(node: &Value) -> Option<&Value> {
        node["metrics"]
            .get("scan_timing")
            .or_else(|| node["children"].as_array()?.iter().find_map(scan))
    }
    let measurement = scan(&json["profile"]).unwrap();
    assert!(measurement["read_intervals"].as_u64().unwrap() > 0);
    assert!(
        measurement["cpu_samples"].as_u64().unwrap()
            + measurement["unavailable_samples"].as_u64().unwrap()
            > 0
    );
    assert_eq!(
        measurement["sampled_source_cpu_ms"].is_number(),
        measurement["cpu_samples"].as_u64().unwrap() > 0
    );
    let explain = run(&[
        "sql",
        "--no-workspace",
        "--format",
        "json",
        &format!("EXPLAIN ANALYZE {sql}"),
    ]);
    assert!(explain.contains("sampled_source_cpu_ms="));
    assert!(explain.contains("claims="));
}

#[tokio::test]
async fn detached_job_can_be_observed_and_read_from_another_client() {
    let home = CliFixture::new();
    let (_server, endpoint) = start_server(command(&home.0), &[]);
    let run = |args: &[&str]| {
        checked_output(
            command(&home.0)
                .env("GOOSE_ENDPOINT", &endpoint)
                .args(args)
                .output()
                .unwrap(),
        )
    };
    let job_id = run(&["sql", "--detach", "SELECT 42 AS n /* ; */; -- done"]);
    let id = job_id.trim();
    let numeric: u64 = id.parse().unwrap();
    let wait: Value = serde_json::from_str(&run(&["job", "--no-config", "wait", id])).unwrap();
    assert_eq!(wait["state"], "SUCCEEDED");
    assert_eq!(wait["job_id"], numeric);
    let status: Value = serde_json::from_str(&run(&[
        "job",
        "show",
        id,
        "--no-config",
        "--endpoint",
        &endpoint,
    ]))
    .unwrap();
    assert_eq!(status["job_id"], numeric);
    let list: Value = serde_json::from_str(&run(&["job", "ls"])).unwrap();
    assert!(
        list["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|j| j["job_id"] == numeric)
    );
    assert_eq!(
        run(&["job", "result", id, "--format", "jsonl"]).trim(),
        r#"{"n":42}"#
    );
    let pending = run(&[
        "sql",
        "--detach",
        "SELECT SUM(a.i * b.i) FROM range(100000) a(i) CROSS JOIN range(100000) b(i)",
    ]);
    let cancelled: Value = serde_json::from_str(&run(&["job", "cancel", pending.trim()])).unwrap();
    assert_eq!(cancelled["job_id"], pending.trim().parse::<u64>().unwrap());
    let mut waiter = ServerGuard(
        command(&home.0)
            .env("GOOSE_ENDPOINT", &endpoint)
            .args(["job", "wait", pending.trim()])
            .spawn()
            .unwrap(),
    );
    let status = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Some(status) = waiter.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("job wait did not exit within 60 seconds of cancellation");
    assert!(!status.success());
    let terminal: Value = serde_json::from_str(&run(&["job", "show", pending.trim()])).unwrap();
    assert_eq!(terminal["state"], "CANCELLED");
    // A local invocation cannot submit or inspect a remote job.
    for args in [vec!["sql", "--detach", "SELECT 1"], vec!["job", "show", id]] {
        let output = command(&home.0)
            .env("GOOSE_NO_CONFIG", "1")
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8(output.stderr)
                .unwrap()
                .contains("coordinator")
        );
    }
}

#[test]
fn detach_rejects_empty_and_multi_statement_scripts_before_submission() {
    let home = CliFixture::new();
    let path = home.0.join("queries.sql");
    for script in ["-- comment only", "SELECT ';'; SELECT 2"] {
        std::fs::write(&path, script).unwrap();
        for via_stdin in [false, true] {
            let mut cmd = command(&home.0);
            cmd.args([
                "sql",
                "--no-config",
                "--endpoint",
                "http://127.0.0.1:1",
                "--detach",
            ]);
            if via_stdin {
                cmd.stdin(std::fs::File::open(&path).unwrap());
            } else {
                cmd.arg("-f").arg(&path);
            }
            let output = cmd.output().unwrap();
            assert!(!output.status.success());
            assert!(output.stdout.is_empty());
            let err = String::from_utf8(output.stderr).unwrap();
            assert!(
                err.contains("--detach requires exactly one SQL statement"),
                "{err}"
            );
        }
    }
}

#[tokio::test]
async fn job_result_reports_expiry_after_result_file_is_removed() {
    let home = CliFixture::new();
    let (_server, endpoint) = start_server(
        command(&home.0),
        &["--scratch-dir", home.0.to_str().unwrap()],
    );
    let submitted = http_post_json(
        &format!("{endpoint}/api/v1/jobs"),
        &json!({"sql":"SELECT 42", "result_mode":"spill_parquet"}),
    )
    .await
    .unwrap();
    let job: Value = serde_json::from_slice(&submitted.body).unwrap();
    let id = job["job_id"].as_u64().unwrap().to_string();
    let run = |op| {
        command(&home.0)
            .env("GOOSE_ENDPOINT", &endpoint)
            .args(["job", op, &id])
            .output()
            .unwrap()
    };
    let record: Value = serde_json::from_str(&checked_output(run("wait"))).unwrap();
    let file = Path::new(record["result_uri"].as_str().unwrap())
        .canonicalize()
        .unwrap();
    assert!(file.starts_with(home.0.canonicalize().unwrap()));
    std::fs::remove_file(file).unwrap();
    let output = run("result");
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let err = String::from_utf8(output.stderr).unwrap();
    assert!(err.contains("Job results expired"), "{err}");
}

#[tokio::test]
async fn remote_workspace_selects_operator_mount_for_durable_ddl() {
    let home = CliFixture::new();
    let warehouse = home.0.join("warehouse.goose");
    let startup = home.0.join("Goosefile");
    std::fs::write(&startup, "use main").unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &[warehouse.to_str().unwrap()]);
    let output = checked_output(
        command(&home.0)
            .args([
                "sql",
                "--endpoint",
                &endpoint,
                "-w",
                startup.to_str().unwrap(),
                "-c",
                "CREATE TABLE seeded AS SELECT 7 AS n; SELECT n FROM seeded; SELECT n FROM seeded;",
                "--format",
                "jsonl",
            ])
            .output()
            .unwrap(),
    );
    let rows = output
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(&rows[1..], &[json!({"n":7}), json!({"n":7})]);
}

#[tokio::test]
async fn remote_sql_sends_workspace_with_each_job() {
    let home = CliFixture::new();
    let data = home.0.join("warehouse");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(data.join("items.csv"), "id\n42\n").unwrap();
    let startup = home.0.join("client.sql");
    std::fs::write(
        &startup,
        r#"secret client_demo bearer {token="sample-value"}"#,
    )
    .unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &[data.to_str().unwrap()]);

    let mut cli = ServerGuard(
        command(&home.0)
            .args([
                "--endpoint",
                &endpoint,
                "sql",
                "--format",
                "jsonl",
                "--workspace",
                startup.to_str().unwrap(),
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let sql = "mount example sample \"sample://tpch\"\nuse main\nSELECT * FROM items;\nSHOW DATABASES;\n.quit\n";
    let mut input = cli.0.stdin.take().unwrap();
    input.write_all(sql.as_bytes()).unwrap();
    drop(input);
    let mut output = String::new();
    std::io::Read::read_to_string(&mut cli.0.stdout.take().unwrap(), &mut output).unwrap();
    assert!(cli.0.wait().unwrap().success());
    let rows: Vec<Value> = output
        .lines()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect();
    assert!(rows.iter().any(|row| row == &json!({"id":42})), "{output}");
    assert!(rows.iter().any(|row| row["name"] == "example"), "{output}");
    assert!(!output.contains("sample-value"));
    let global = http_post_json(
        &format!("{endpoint}/api/v1/jobs"),
        &json!({"sql":"SHOW DATABASES"}),
    )
    .await
    .unwrap();
    assert!(
        !result_rows(
            &format!("{endpoint}/api/v1/jobs"),
            &serde_json::from_slice(&global.body).unwrap()
        )
        .await
        .to_string()
        .contains("example")
    );
    let local = checked_output(
        command(&home.0)
            .env("GOOSE_WORKSPACE", &startup)
            .args(["sql", "-c", ".workspace show"])
            .output()
            .unwrap(),
    );
    assert!(local.contains("client_demo") && !local.contains("sample-value"));
}

#[cfg(unix)]
fn signal(child: &ServerGuard, signal: &str) {
    assert!(
        Command::new("kill")
            .args([signal, &child.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn server_reloads_workspace_atomically_and_allows_a_fresh_confined_database() {
    let home = CliFixture::new();
    let data = home.0.join("fresh.goose");
    let init = home.0.join("initial.sql");
    let bootstrap = |name| {
        format!(
            r#"mount db goose "{}"; use db; mount {name} sample "sample://market""#,
            data.display()
        )
    };
    std::fs::write(&init, bootstrap("original")).unwrap();
    let (server, endpoint) = start_server(command(&home.0), &["-w", init.to_str().unwrap()]);
    let query = format!("{endpoint}/api/v1/jobs");
    let response = http_post_json(
        &query,
        &json!({"sql":"CREATE TABLE items AS SELECT 42 AS id"}),
    )
    .await
    .unwrap();
    assert_eq!(
        response.status,
        200,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    let response = http_post_json(&query, &json!({"sql":"SELECT id FROM items"}))
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(result_rows(&query, &body).await[0][0], 42);
    std::fs::write(&init, "use missing").unwrap();
    signal(&server, "-HUP");
    let response = http_post_json(&query, &json!({"sql":"SELECT id FROM items"}))
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    std::fs::write(&init, bootstrap("reloaded")).unwrap();
    signal(&server, "-HUP");
    for _ in 0..100 {
        let response = http_post_json(&query, &json!({"sql":"SHOW DATABASES"}))
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        let page = result_rows(&query, &body).await;
        if page.as_array().unwrap().iter().any(|r| r[0] == "reloaded") {
            return;
        }
        assert!(page.as_array().unwrap().iter().any(|r| r[0] == "original"));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("Reload did not publish the new startup context");
}

#[cfg(unix)]
#[tokio::test]
async fn control_c_cancels_remote_sql_job() {
    let home = CliFixture::new();
    let data = home.0.join("warehouse");
    std::fs::create_dir(&data).unwrap();
    let csv = "n\n".to_owned() + &(1..=700).map(|i| format!("{i}\n")).collect::<String>();
    std::fs::write(data.join("numbers.csv"), csv).unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &[data.to_str().unwrap()]);
    let sql =
        "SELECT SUM(a.n * b.n * c.n) FROM numbers a CROSS JOIN numbers b CROSS JOIN numbers c";
    let mut cli = ServerGuard(
        command(&home.0)
            .args(["sql", "--endpoint", &endpoint, "-c", sql])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut id = None;
    for _ in 0..100 {
        let jobs = http_request(
            "GET",
            &format!("{endpoint}/api/v1/jobs?state=running"),
            None,
            &[],
        )
        .await
        .unwrap();
        let jobs: Value = serde_json::from_slice(&jobs.body).unwrap();
        id = jobs["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|job| job["sql"] == sql)
            .and_then(|job| job["job_id"].as_u64());
        if id.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let id = id.expect("Remote execution never entered running state");
    signal(&cli, "-INT");
    assert_eq!(cli.0.wait().unwrap().code(), Some(130));
    let result = http_request(
        "GET",
        &format!("{endpoint}/api/v1/jobs/{id}?wait_ms=2000"),
        None,
        &[],
    )
    .await
    .unwrap();
    let result: Value = serde_json::from_slice(&result.body).unwrap();
    assert_eq!(result["state"], "CANCELLED");
}

#[tokio::test]
async fn remote_temp_mutations_fail_and_local_temp_tables_work() {
    let fixture = CliFixture::new();
    let (_server, endpoint) = start_server(command(&fixture.0), &[]);
    for sql in [
        "CREATE TEMP TABLE t AS SELECT 1",
        "CREATE OR REPLACE TEMPORARY TABLE t (n BIGINT)",
        "DROP TEMP TABLE IF EXISTS t",
        "CALL dbgen()",
        "EXPLAIN ANALYZE CREATE TEMP TABLE t AS SELECT 1",
        "CALL dbgen(sf=0,temp=true)",
        "CALL load_sample('telemetry',sf=0,format='memory')",
    ] {
        let output = command(&fixture.0)
            .args(["sql", "--endpoint", &endpoint, "-c", sql])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{sql}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("Stateless"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let local = checked_output(
        command(&fixture.0)
            .args([
                "sql",
                "-c",
                "CREATE TEMP TABLE t AS SELECT 1 AS n; SELECT n FROM t",
                "--format",
                "jsonl",
            ])
            .output()
            .unwrap(),
    );
    assert!(local.contains(r#""n":1"#));
}

#[test]
fn remote_sql_loads_only_an_explicit_workspace() {
    let home = CliFixture::new();
    std::fs::write(
        home.0.join("Goosefile"),
        r#"mount work goose "./app.goose""#,
    )
    .unwrap();
    let mut server = command(&home.0);
    server.current_dir(&home.0);
    let (_server, endpoint) = start_server(server, &[]);
    for via_env in [false, true] {
        let mut remote = command(&home.0);
        remote.current_dir(&home.0);
        if via_env {
            remote.env("GOOSE_ENDPOINT", &endpoint);
        } else {
            remote.args(["--endpoint", &endpoint]);
        }
        checked_output(remote.arg("SHOW DATABASES").output().unwrap());
    }
    for via_env in [false, true] {
        let mut remote = command(&home.0);
        remote.current_dir(&home.0).args(["--endpoint", &endpoint]);
        if via_env {
            remote.env("GOOSE_WORKSPACE", "./Goosefile");
        } else {
            remote.args(["-w", "./Goosefile"]);
        }
        let output = remote.arg("SHOW DATABASES").output().unwrap();
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.to_lowercase().contains("local"), "{error}");
    }
    let banner = command(&home.0)
        .current_dir(&home.0)
        .args(["serve", "--listen", "127.0.0.1:0", "--idle-exit-secs", "1"])
        .output()
        .unwrap();
    assert!(banner.status.success());
    assert!(
        String::from_utf8_lossy(&banner.stderr)
            .contains("Workspace Hint     : ./Goosefile detected (pass -w Goosefile to load it)")
    );
}

#[tokio::test]
async fn serve_writes_to_shared_targets_with_a_worker_in_a_different_directory() {
    let project = CliFixture::new();
    let coordinator = project.0.join("coordinator");
    let config = coordinator.join("config");
    let worker = project.0.join("worker");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::create_dir(&worker).unwrap();
    std::fs::write(
        config.join("Goosefile"),
        "mount db goose \"./store.goose\"\nuse db",
    )
    .unwrap();
    let input = project.0.join("input.jsonl");
    std::fs::write(&input, "{\"id\":7}\n{\"id\":9}\n").unwrap();

    let mut serve = command(&project.0);
    serve.current_dir(&coordinator);
    let (_server, endpoint) = start_server(
        serve,
        &[
            "-w",
            "config/Goosefile",
            "--scale-out-threshold",
            "1",
            "--allow-local-paths",
            "--threads",
            "2",
        ],
    );
    let _worker = ServerGuard(
        command(&project.0)
            .current_dir(&worker)
            .args([
                "worker",
                "--join",
                &endpoint,
                "--id",
                "project-worker",
                "--threads",
                "2",
            ])
            .spawn()
            .unwrap(),
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = http_request("GET", &format!("{endpoint}/api/v1/cluster"), None, &[])
                .await
                .unwrap();
            let cluster: Value = serde_json::from_slice(&reply.body).unwrap();
            if cluster["autoscaler"]["healthy_workers"] == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("worker did not join");

    let optimize_target = coordinator.join("relative.goose");
    checked_output(
        command(&project.0)
            .current_dir(&coordinator)
            .args([
                "relative.goose",
                "CREATE TABLE preserved AS SELECT 42 AS id",
            ])
            .output()
            .unwrap(),
    );
    let original = std::fs::read(&optimize_target).unwrap();
    let jobs = format!("{endpoint}/api/v1/jobs");
    for sql in [
        "COPY (SELECT 1 AS n) TO 'memory://out.parquet' (FORMAT PARQUET)",
        "CALL dbgen(sf = 0.01, table = 'region', location = './dbgen.goose')",
        "CALL load_sample('telemetry', sf = 0.01, table = 'users', location = './sample.goose')",
        "OPTIMIZE TABLE './relative.goose'",
        "COPY (SELECT 1 AS id) TO './new-rel.goose' (FORMAT GOOSE)",
        "CREATE TABLE new_rel (id BIGINT) LOCATION './schema-rel.goose'",
    ] {
        let response = http_post_json(&jobs, &json!({"sql":sql, "wait_ms":0}))
            .await
            .unwrap();
        let error: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response.status, 400, "{error}");
        assert_eq!(error["error_code"], "invalid_sql");
        assert!(
            error["error"]
                .as_str()
                .unwrap()
                .contains("absolute shared path"),
            "{error}"
        );
    }

    let response = http_request("GET", &jobs, None, &[]).await.unwrap();
    assert_eq!(response.status, 200);
    let queue: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(queue["total_count"], 0, "{queue}");
    assert_eq!(std::fs::read(&optimize_target).unwrap(), original);

    let query = |sql: &str| {
        let out = command(&project.0)
            .args(["--endpoint", &endpoint, "--format", "json", sql])
            .output()
            .unwrap();
        serde_json::from_str::<Value>(&checked_output(out)).unwrap()
    };
    let source = format!("SELECT id FROM read_json('{}')", input.display());
    let shared = coordinator.join("shared.goose");
    let copied = query(&format!(
        "COPY ({source}) TO '{}' (FORMAT GOOSE)",
        shared.display()
    ));
    assert_eq!(copied["routing_mode"], "DistributedCluster", "{copied}");
    assert_eq!(copied["sink_summary"]["rows_written"], 2);
    assert_eq!(
        query(&format!(
            "SELECT id FROM '{}' ORDER BY id",
            shared.display()
        ))["rows"],
        json!([[7], [9]])
    );
    let created = query(&format!("CREATE TABLE events AS {source}"));
    assert_eq!(created["routing_mode"], "DistributedCluster", "{created}");
    assert_eq!(
        query("SELECT id FROM events ORDER BY id")["rows"],
        json!([[7], [9]])
    );
    assert!(config.join("store.goose").is_file());
    for dir in [&coordinator, &worker] {
        for name in [
            "new-rel.goose",
            "schema-rel.goose",
            "store.goose",
            "dbgen.goose",
            "sample.goose",
            "memory:",
        ] {
            assert!(
                !dir.join(name).exists(),
                "unexpected target in {dir:?}: {name}"
            );
        }
    }
}

#[tokio::test]
async fn authenticated_jobs_use_worker_memory_unless_a_caller_or_job_ceiling_applies() {
    let fixture = CliFixture::new();
    let input = fixture.0.join("stage-input.jsonl");
    std::fs::write(&input, "{\"id\":7}\n{\"id\":9}\n").unwrap();
    let key = fixture.0.join("cluster-key");
    std::fs::write(&key, "stage-rpc-fixture").unwrap();
    let config = fixture.0.join("server.toml");
    std::fs::write(
        &config,
        r#"
[[auth.tokens]]
subject = "reader"
tenant = "team"
token = "stage-reader-fixture"
scopes = ["query:read","cluster:admin"]
quota = { max_concurrency = 2 }
[[auth.tokens]]
subject = "limited-reader"
tenant = "team"
token = "limited-reader-fixture"
scopes = ["query:read"]
quota = { max_memory_bytes = 671088640 }
"#,
    )
    .unwrap();
    let (_server, endpoint) = start_server(
        command(&fixture.0),
        &[
            "--config",
            config.to_str().unwrap(),
            "--cluster-token-file",
            key.to_str().unwrap(),
            "--memory-limit",
            "128MiB",
            "--scale-out-threshold",
            "1B",
            "--allow-local-paths",
            "--threads",
            "1",
        ],
    );
    let worker_log = fixture.0.join("worker.log");
    let _worker = ServerGuard(
        command(&fixture.0)
            .env_remove("RUST_LOG")
            .stderr(std::fs::File::create(&worker_log).unwrap())
            .args([
                "worker",
                "--join",
                &endpoint,
                "--cluster-token-file",
                key.to_str().unwrap(),
                "--threads",
                "1",
                "--id",
                "budget-worker",
                "--memory-limit",
                "1280MiB",
            ])
            .spawn()
            .unwrap(),
    );
    let jobs = format!("{endpoint}/api/v1/jobs");
    let cluster = format!("{endpoint}/api/v1/cluster");
    let reader = ("Authorization", "Bearer stage-reader-fixture");
    let limited = ("Authorization", "Bearer limited-reader-fixture");
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let reply = http_request("GET", &cluster, None, &[reader])
                .await
                .unwrap();
            assert_eq!(reply.status, 200);
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            if body["autoscaler"]["healthy_workers"] == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("worker did not join");
    let sql = format!(
        "SELECT id FROM read_json('{}') ORDER BY id",
        input.display()
    );
    const MIB: u64 = 1024 * 1024;
    for (caller, limit, dispatched, effective) in [
        (reader, None, None, 1280),
        (limited, None, Some(640), 640),
        (reader, Some(384), Some(384), 384),
        (reader, Some(1536), Some(1536), 1280),
    ] {
        let mut body = json!({"sql":sql, "wait_ms":10000});
        if let Some(mib) = limit {
            body["limits"] = json!({"memory_limit": mib * MIB});
        }
        let bytes = serde_json::to_vec(&body).unwrap();
        let response = http_request(
            "POST",
            &jobs,
            Some(&bytes),
            &[caller, ("Content-Type", "application/json")],
        )
        .await
        .unwrap();
        let record: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response.status, 200, "{record}");
        assert_eq!(record["routing_mode"], "DistributedCluster", "{record}");
        let stages = record["profile"]["stage_memory"].as_array().unwrap();
        assert!(!stages.is_empty());
        for stage in stages {
            assert_eq!(
                stage["dispatched_bytes"],
                json!(dispatched.map(|n| n * MIB))
            );
            assert_eq!(stage["effective_bytes"], json!([effective * MIB]));
        }
        let log = std::fs::read_to_string(&worker_log).unwrap();
        let events: Vec<_> = log
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|event| {
                event["event"] == "fragment_finished"
                    && event["execution_id"] == record["progress"]["distributed_execution_id"]
            })
            .collect();
        assert!(!events.is_empty());
        for event in events {
            assert!(event["attempt"].is_u64());
            let ctx = &event["context"];
            assert_eq!(ctx["dispatched_bytes"], json!(dispatched.map(|n| n * MIB)));
            assert_eq!(ctx["effective_bytes"], json!(effective * MIB));
            assert_eq!(
                ctx["limit_source"],
                if dispatched == Some(effective) {
                    "dispatch"
                } else {
                    "worker_limit"
                }
            );
            assert!(ctx["slot_capacity"].as_u64().unwrap() > 0);
            assert!(!event.to_string().contains("stage-input"));
            assert!(!event.to_string().contains("fixture"));
        }
        let id = record["job_id"].as_u64().unwrap();
        let result = http_request(
            "GET",
            &format!("{jobs}/{id}/results"),
            None,
            &[caller, ("Accept", "application/json")],
        )
        .await
        .unwrap();
        let data: Value = serde_json::from_slice(&result.body).unwrap();
        assert_eq!(data["rows"], json!([[7], [9]]));
    }
}
