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
use std::process::Output;

use serde_json::Value;
use serde_json::json;

use crate::common::CliFixture;

fn goose() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.env_remove("GOOSE_ENDPOINT")
        .env_remove("GOOSE_WAREHOUSE")
        .env_remove("GOOSE_SERVER_CONFIG")
        .env_remove("GOOSE_ALLOW_LOCAL_PATHS");
    cmd
}

fn stdout(out: Output) -> String {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn run(args: &[&str]) -> String {
    stdout(goose().args(args).output().unwrap())
}

fn pipe(args: &[&str], input: &str) -> String {
    crate::common::pipe(goose(), args, input)
}

#[test]
fn database_repl_commands_scripts_and_compaction_share_the_same_file() {
    let fixture = CliFixture::new();
    let path = fixture.0.join("app.goose");
    let path = path.to_str().unwrap();
    let transcript = pipe(
        &[path, "--format", "jsonl"],
        "CREATE TABLE t(id BIGINT ENCODING 'for') WITH (compression = 'lz4', stripe_rows = 2);\nINSERT INTO t VALUES (7);\n.quit\n",
    );
    assert!(transcript.contains("Created table"));
    let script = fixture.0.join("append.sql");
    std::fs::write(&script, "INSERT INTO t VALUES (40 + 2);").unwrap();
    run(&[path, "-f", script.to_str().unwrap()]);
    let result = run(&[path, "SELECT SUM(id) AS total FROM t", "--format", "jsonl"]);
    assert_eq!(
        serde_json::from_str::<Value>(&result).unwrap(),
        json!({"total":49})
    );
    run(&[
        path,
        "-c",
        "CREATE TABLE discarded AS SELECT id FROM t; DROP TABLE discarded",
    ]);
    let dry = run(&[
        path,
        "OPTIMIZE DATABASE main (DRY_RUN true)",
        "--format",
        "jsonl",
    ]);
    let dry: Value = serde_json::from_str(&dry).unwrap();
    assert_eq!(dry["dry_run"], true);
    assert_eq!(dry["kind"], "goose");
    assert!(dry["bytes_after"].as_u64().unwrap() <= dry["bytes_before"].as_u64().unwrap());
    run(&[path, "OPTIMIZE DATABASE main"]);
    let db = goose_io::GooseDb::inspect_location(path, Default::default()).unwrap();
    let table = db.open_table("t", Some("t")).unwrap();
    assert_eq!(table.write_options().stripe_rows, Some(2));
    assert_eq!(
        table.write_options().column_options["id"]
            .encoding
            .as_deref(),
        Some("for")
    );
    assert_eq!(table.write_options().compression.as_deref(), Some("lz4"));
    let result = stdout(
        goose()
            .env("GOOSE_WAREHOUSE", path)
            .args([
                "sql",
                "-c",
                "SELECT COUNT(*) AS n FROM t",
                "--format",
                "jsonl",
            ])
            .output()
            .unwrap(),
    );
    assert_eq!(
        serde_json::from_str::<Value>(&result).unwrap(),
        json!({"n":2})
    );
}

#[test]
fn directory_warehouse_and_startup_sql_are_available_to_local_queries() {
    let fixture = CliFixture::new();
    let warehouse = fixture.0.join("directory");
    std::fs::create_dir(&warehouse).unwrap();
    std::fs::write(warehouse.join("events.csv"), "id\n42\n").unwrap();
    let out = run(&[
        warehouse.to_str().unwrap(),
        "-c",
        "SELECT id FROM events",
        "--format",
        "jsonl",
    ]);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap(),
        json!({"id":42})
    );

    let setup = fixture.0.join("Goosefile");
    std::fs::write(
        &setup,
        format!(
            "mount data directory {}; use data",
            serde_json::to_string(&warehouse).unwrap()
        ),
    )
    .unwrap();
    let out = run(&[
        "sql",
        "--workspace",
        setup.to_str().unwrap(),
        "-c",
        "SELECT id FROM events",
        "--format",
        "jsonl",
    ]);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap(),
        json!({"id":42})
    );
}

#[test]
fn named_iceberg_writes_survive_independent_cli_processes() {
    let fixture = CliFixture::new();
    let workspace = fixture.0.join("Goosefile");
    let root = fixture.0.join("lake");
    std::fs::write(
        &workspace,
        format!(
            "mount lake iceberg {}; use lake.sales",
            serde_json::to_string(&root).unwrap()
        ),
    )
    .unwrap();
    let query = |sql: &str| {
        goose()
            .args([
                "sql",
                "--workspace",
                workspace.to_str().unwrap(),
                "-c",
                sql,
                "--format",
                "jsonl",
            ])
            .output()
            .unwrap()
    };
    stdout(query("CREATE TABLE events (id BIGINT)"));
    stdout(query("INSERT INTO events VALUES (41)"));
    stdout(query("INSERT INTO lake.sales.events VALUES (1)"));
    let copy = root.join("imports/archive");
    stdout(query(&format!(
        "CREATE TABLE archive LOCATION '{}' AS SELECT SUM(id) AS total FROM events",
        copy.display()
    )));
    assert_eq!(
        serde_json::from_str::<Value>(&stdout(query("SELECT total FROM archive"))).unwrap(),
        json!({"total":42})
    );
    assert_eq!(
        serde_json::from_str::<Value>(&stdout(query("SELECT COUNT(*) AS n FROM events"))).unwrap(),
        json!({"n":2})
    );
    let outside = fixture.0.join("outside");
    assert!(
        !query(&format!(
            "CREATE TABLE invalid(id BIGINT) LOCATION '{}'",
            outside.display()
        ))
        .status
        .success()
    );
    assert!(!outside.exists());
    assert!(
        !query(&format!(
            "CREATE TABLE overlap(id BIGINT) LOCATION '{}/child'",
            copy.display()
        ))
        .status
        .success()
    );
    assert!(!copy.join("child").exists());
}

#[test]
fn wildcard_with_filename_matches_cli_output_across_sources() {
    let fixture = CliFixture::new();
    let csv = fixture.0.join("events.csv");
    let parquet = fixture.0.join("events.parquet");
    let hive = fixture.0.join("hive").join("region=west");
    std::fs::create_dir_all(&hive).unwrap();
    let hive_file = hive.join("events.parquet");
    std::fs::write(&csv, "id\n2\n1\n").unwrap();
    run(&[
        "-c",
        &format!(
            "COPY (SELECT 2 AS id UNION ALL SELECT 1) TO '{}'",
            parquet.display()
        ),
    ]);
    std::fs::copy(&parquet, &hive_file).unwrap();
    let hive_uri = format!("{}/region=*/*.parquet", fixture.0.join("hive").display());
    for (source, uri, expected_file) in [
        ("read_parquet", parquet.to_str().unwrap(), &parquet),
        ("read_parquet", hive_uri.as_str(), &hive_file),
        ("read_csv", csv.to_str().unwrap(), &csv),
    ] {
        for option in ["", ", filename=false", ", filename=true"] {
            let table = format!("{source}('{uri}'{option})");
            let sql = format!("SELECT *, filename FROM {table} ORDER BY id");
            let output = run(&["-c", &sql, "--format", "jsonl"]);
            let rows: Vec<Value> = output
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0]["id"], 1);
            assert_eq!(rows[1]["id"], 2);
            assert!(
                rows.iter()
                    .all(|row| row["filename"].as_str() == expected_file.to_str()),
                "{rows:?}"
            );
            let table = run(&["-c", &sql]);
            assert!(
                table.contains("filename") && table.contains(expected_file.to_str().unwrap()),
                "{table}"
            );
        }
    }
}

#[test]
fn explicit_sql_accepts_the_positional_warehouse_after_options() {
    let fixture = CliFixture::new();
    let warehouse = fixture.0.join("warehouse");
    std::fs::create_dir(&warehouse).unwrap();
    std::fs::write(warehouse.join("items.csv"), "id\n42\n").unwrap();
    let path = warehouse.to_str().unwrap();
    let statement = "SELECT id FROM items";
    let expected = run(&[path, statement, "--format", "jsonl"]);
    assert_eq!(expected, run(&["--format", "jsonl", path, statement]));
    assert_eq!(
        expected,
        run(&["sql", "--format", "jsonl", path, statement])
    );
    assert_eq!(
        expected,
        run(&["sql", "--format=jsonl", "--", path, statement])
    );
}

#[test]
fn sample_warehouse_and_dbgen_support_positional_query_calls() {
    let sample_uri = "sample://tpch?sf=0.01";
    let mounted = run(&[sample_uri, "CALL tpch(6)", "--format", "jsonl"]);
    let mounted: Value = serde_json::from_str(&mounted).unwrap();
    assert!(mounted["revenue"].is_number() || mounted["revenue"].is_string());

    let fixture = CliFixture::new();
    let path = fixture.0.join("demo.goose");
    let database = path.to_str().unwrap();
    let loaded = run(&[database, "-c", "CALL dbgen(sf = 0.01)", "--format", "jsonl"]);
    assert_eq!(loaded.lines().count(), 8, "{loaded}");
    let reopened = run(&[database, "CALL tpch(6)", "--format", "jsonl"]);
    assert_eq!(serde_json::from_str::<Value>(&reopened).unwrap(), mounted);

    let builtin = run(&["CALL tpch(6)", "--format", "jsonl"]);
    assert_eq!(serde_json::from_str::<Value>(&builtin).unwrap(), mounted);
}

#[test]
fn modern_sample_metadata_lists_four_executable_queries_per_dataset() {
    use std::fmt::Write as _;

    for dataset in ["telemetry", "market"] {
        let warehouse = format!("sample://{dataset}?sf=0.01");
        let mut sql =
            format!("SELECT query_nr FROM sample_queries('{dataset}') ORDER BY query_nr;");
        for query_nr in 1..=4 {
            write!(sql, "CALL sample_query('{dataset}', {query_nr});").unwrap();
        }
        let output = run(&[&warehouse, &sql, "--format", "json"]);
        let reports = serde_json::Deserializer::from_str(&output)
            .into_iter::<Value>()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(reports.len(), 5, "{dataset}");
        assert_eq!(reports[0]["rows"], json!([[1], [2], [3], [4]]), "{dataset}");
        for (index, report) in reports[1..].iter().enumerate() {
            assert!(
                report["total_rows"].as_u64().unwrap() > 0,
                "{dataset} query {} returned no rows",
                index + 1
            );
        }
    }
}

#[test]
fn regular_file_shorthand_explains_how_to_query_it() {
    let fixture = CliFixture::new();
    let file = fixture.0.join("regular.csv");
    std::fs::write(&file, "id\n1\n").unwrap();
    let output = goose().arg(file).output().unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("is a regular file"), "{error}");
    assert!(error.contains("SELECT * FROM"), "{error}");
}

#[test]
fn project_files_catalog_and_workspace_resolve_independently() {
    let project = CliFixture::new();
    for dir in ["events", "logs", "config", "parquet", "stdin", "events[1]"] {
        std::fs::create_dir(project.0.join(dir)).unwrap();
    }
    std::fs::write(project.0.join("logs/app.jsonl"), "{\"id\":7}\n").unwrap();
    std::fs::write(project.0.join("config/secret.txt"), "fixture-token").unwrap();
    std::fs::write(
        project.0.join("config/Goosefile"),
        "secret api bearer {token=file(\"./secret.txt\")}\nmount db goose \"./store.goose\"\nuse db",
    )
    .unwrap();

    let execute = |args: &[&str]| {
        goose()
            .env_remove("GOOSE_WORKSPACE")
            .env("HOME", &project.0)
            .current_dir(&project.0)
            .args(["--format", "jsonl"])
            .args(args)
            .output()
            .unwrap()
    };
    let rows = |args: &[&str]| {
        stdout(execute(args))
            .lines()
            .map(|row| serde_json::from_str::<Value>(row).unwrap())
            .collect::<Vec<_>>()
    };
    let error = |args: &[&str]| {
        let output = execute(args);
        assert!(!output.status.success(), "{args:?}");
        String::from_utf8(output.stderr).unwrap()
    };
    for (database, count) in [("store.goose", 1), ("config/store.goose", 1000)] {
        rows(&[
            database,
            &format!("CREATE TABLE sequence_ids AS SELECT i FROM range({count}) AS r(i)"),
        ]);
    }
    rows(&[
        "COPY (SELECT * FROM sample.telemetry.events WHERE event_id < 0) TO './events/part.parquet'",
    ]);
    let sample = "CALL sample_query('telemetry', 1)";
    assert_eq!(rows(&[sample]).len(), 24);
    assert!(error(&["SELECT * FROM events"]).contains("Table 'events' not found"));

    rows(&["COPY (SELECT i AS local_id FROM range(4) AS r(i)) TO './events/part.parquet'"]);
    assert_eq!(rows(&[sample]).len(), 24);
    rows(&["new.goose", "CREATE TABLE events AS SELECT 88 AS id"]);
    assert!(
        rows(&["new.goose", "SHOW TABLES"])
            .iter()
            .any(|row| row["table_name"] == "events")
    );
    assert_eq!(
        rows(&["new.goose", "SELECT id FROM events"]),
        [json!({"id":88})]
    );
    for path in ["events", "./events/*.parquet"] {
        assert_eq!(
            rows(&["new.goose", &format!("SELECT COUNT(*) AS n FROM '{path}'")]),
            [json!({"n":4})]
        );
    }
    assert_eq!(
        rows(&["new.goose", "DESCRIBE 'events'"])[0]["column_name"],
        "local_id"
    );
    assert_eq!(
        rows(&["SELECT id FROM './logs/app.jsonl'"]),
        [json!({"id":7})]
    );
    assert_eq!(
        rows(&[
            "-w",
            "config/Goosefile",
            "SELECT COUNT(*) AS n FROM sequence_ids"
        ]),
        [json!({"n":1000})]
    );
    for name in ["parquet", "stdin", "events[1]"] {
        std::fs::copy(
            project.0.join("events/part.parquet"),
            project.0.join(name).join("part.parquet"),
        )
        .unwrap();
        if name == "parquet" {
            assert!(error(&["SELECT * FROM parquet"]).contains("Table 'parquet' not found"));
        }
        rows(&[
            "new.goose",
            &format!(r#"CREATE TABLE "{name}" AS SELECT 88 AS id"#),
        ]);
        assert_eq!(
            rows(&["new.goose", &format!(r#"SELECT id FROM "{name}""#)]),
            [json!({"id":88})]
        );
        assert_eq!(
            rows(&["new.goose", &format!("SELECT COUNT(*) AS n FROM '{name}'")]),
            [json!({"n":4})]
        );
        assert_eq!(
            rows(&["new.goose", &format!("DESCRIBE '{name}'")])[0]["column_name"],
            "local_id"
        );
    }
    for sql in ["SELECT * FROM '   '", "DESCRIBE '   '"] {
        let message = error(&[sql]);
        assert!(
            message.contains("empty") || message.contains("blank"),
            "{sql}: {message}"
        );
    }
    let message = error(&["SELECT * FROM read_parqet('./events/*.parquet')"]);
    assert!(
        message.contains("Did you mean 'read_parquet'?"),
        "{message}"
    );
    std::fs::write(
        project.0.join("config/invalid"),
        "mount db iceberg-rest \"./store.goose\"",
    )
    .unwrap();
    let message = error(&["-w", "config/invalid", "SHOW TABLES"]);
    assert!(
        message.contains("'goose', 'directory', 'iceberg', 'iceberg_rest', or 'sample'"),
        "{message}"
    );
}
