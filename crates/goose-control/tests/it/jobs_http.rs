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
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_control::BearerToken;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::http_request;
use goose_io::MemoryTableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde_json::Value;
use serde_json::json;

use crate::common::counting_source::PacedCountingSource;
use crate::parquet_fixture::rows_from_columns;
use crate::worker_fixture::local_worker;

fn plane(dir: &Path) -> (ControlPlane, Arc<PacedCountingSource>) {
    std::fs::create_dir_all(dir).unwrap();
    let opts = JobOptions {
        scratch_dir: Some(dir.to_path_buf()),
        auth: Some(BearerToken::new("test-only".into()).unwrap()),
        ..Default::default()
    };
    let c = ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: 1,
        allowed_local_roots: vec![dir.to_owned()],
        ..Default::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(200)), opts)
    .unwrap();
    let source = register_paced_source(&c);
    (c, source)
}

pub(super) fn register_paced_source(c: &ControlPlane) -> Arc<PacedCountingSource> {
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let b = rows_from_columns(&schema, &[&[ScalarValue::Int64(7)]]);
    let source = Arc::new(PacedCountingSource {
        before_read: Box::new(|| std::thread::sleep(Duration::from_millis(10))),
        estimated_bytes: Some(1 << 20),
        table: MemoryTableSource::new("paced", schema, vec![b; 512]),
        reads: 0.into(),
    });
    c.catalog.register_custom_table("paced", source.clone());
    source
}
async fn call(base: &str, method: &str, path: &str, v: Option<Value>) -> (u16, Value) {
    let bytes = v.map(|b| serde_json::to_vec(&b).unwrap());
    let r = http_request(
        method,
        &format!("{base}{path}"),
        bytes.as_deref(),
        &[
            ("Authorization", "Bearer test-only"),
            ("Accept", "application/json"),
        ],
    )
    .await
    .unwrap();
    (r.status, serde_json::from_slice(&r.body).unwrap())
}
async fn terminal(base: &str, id: u64) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (_, r) = call(base, "GET", &format!("/api/v1/jobs/{id}"), None).await;
            if ["SUCCEEDED", "FAILED", "CANCELLED"].contains(&r["state"].as_str().unwrap()) {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(5)).await
        }
    })
    .await
    .unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobs_http_restart_auth_guards_and_cancellation() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let mut previous = None;
    for restart in [false, true] {
        let results = dir.join("results");
        std::fs::create_dir_all(results.join("old")).unwrap();
        std::fs::write(results.join("old/job.parquet"), b"stale").unwrap();
        std::fs::write(dir.join("keep"), b"other scratch user").unwrap();
        let (control, source) = plane(&dir);
        assert!(!results.join("old").exists());
        assert!(dir.join("keep").is_file());
        let http_server = crate::common::TestHttpServer::start(control.clone()).await;
        let base = http_server.url();
        let mut coordinator = None;
        for path in ["/", "/healthz", "/api/v1/jobs", "/api/v1/cluster"] {
            let r = http_request("GET", &format!("{base}{path}"), None, &[])
                .await
                .unwrap();
            if path == "/api/v1/jobs" {
                coordinator = r.headers.get("x-goose-coordinator-id").cloned();
                assert!(coordinator.is_some());
            }
            assert_eq!(r.status, if path.starts_with("/api") { 401 } else { 200 });
        }
        if let Some((id, _)) = &previous {
            assert_eq!(
                call(&base, "GET", &format!("/api/v1/jobs/{id}"), None)
                    .await
                    .0,
                404
            );
        }
        let query = json!({"sql":"select $n as n union all select 13","params":{"n":12},"idempotency_key":"shared","result_mode":"spill_parquet"});
        let post = || call(&base, "POST", "/api/v1/jobs", Some(query.clone()));
        let ((code, a), (_, b)) = tokio::join!(post(), post());
        assert_eq!(code, 200, "{a}");
        assert_eq!(a["job_id"], b["job_id"]);
        assert_eq!(a["stage_execution_mode"], "auto");
        assert_eq!(a["coordinator_id"].as_str(), coordinator.as_deref());
        let id = a["job_id"].as_u64().unwrap();
        assert!(a.get("rows").is_none());
        assert_eq!(a["result"]["total_rows"], 2);
        let (_, page) = call(
            &base,
            "GET",
            &format!("/api/v1/jobs/{id}/results?chunk=0&limit=1"),
            None,
        )
        .await;
        assert_eq!(page["rows"], json!([[12]]));
        assert_eq!(page["row_count"], 1);
        assert_eq!(page["chunk_count"], 1);
        for (query, status, rows) in [
            ("offset=1&limit=1", 200, json!([[13]])),
            ("offset=3", 200, json!([])),
            ("offset=invalid", 400, Value::Null),
            ("chunk=0&offset=0", 400, Value::Null),
        ] {
            let (code, page) = call(
                &base,
                "GET",
                &format!("/api/v1/jobs/{id}/results?{query}"),
                None,
            )
            .await;
            assert_eq!(code, status);
            assert_eq!(page["rows"], rows);
        }
        assert!(
            control
                .prometheus_metrics()
                .contains("goose_queries_total 1\n")
        );
        assert_eq!(
            call(
                &base,
                "GET",
                &format!("/api/v1/jobs/{id}/results?chunk=1"),
                None
            )
            .await
            .0,
            404
        );
        let (conflict, error) = call(
            &base,
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":"select 13","idempotency_key":"shared"})),
        )
        .await;
        assert_eq!(conflict, 409);
        assert_eq!(error["error_code"], "cas_conflict");
        let mut changed_mode = query.clone();
        changed_mode["stage_execution_mode"] = json!("batch");
        assert_eq!(
            call(&base, "POST", "/api/v1/jobs", Some(changed_mode.clone()))
                .await
                .0,
            409
        );
        changed_mode["idempotency_key"] = json!("job-override");
        changed_mode["workspace"] = json!(r#"set stage_execution_mode = "interactive""#);
        let (code, batch) = call(&base, "POST", "/api/v1/jobs", Some(changed_mode.clone())).await;
        assert_eq!(code, 200, "{batch}");
        assert_eq!(batch["stage_execution_mode"], "batch");
        changed_mode["idempotency_key"] = json!("workspace-mode");
        changed_mode
            .as_object_mut()
            .unwrap()
            .remove("stage_execution_mode");
        let (code, inherited) =
            call(&base, "POST", "/api/v1/jobs", Some(changed_mode.clone())).await;
        assert_eq!(code, 200, "{inherited}");
        assert_eq!(inherited["stage_execution_mode"], "interactive");
        changed_mode["stage_execution_mode"] = json!("invalid");
        assert_eq!(
            call(&base, "POST", "/api/v1/jobs", Some(changed_mode))
                .await
                .0,
            400
        );
        if let Some((_, prev)) = previous {
            assert_ne!(a["coordinator_id"], prev)
        }
        previous = Some((id, a["coordinator_id"].clone()));
        let (status, small) = call(
            &base,
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":"select 9","idempotency_key":"durable-inline"})),
        )
        .await;
        assert_eq!(status, 200);
        assert!(small.get("rows").is_none());
        assert_eq!(small["result"]["total_rows"], 1);
        if !restart {
            let (_, bad) = call(
                &base,
                "POST",
                "/api/v1/jobs",
                Some(json!({"sql":"select n from paced","max_scan_bytes":1})),
            )
            .await;
            assert_eq!(bad["state"], "FAILED", "{bad}");
            assert!(bad["error"].as_str().unwrap().contains("max_scan_bytes"));
            assert_eq!(source.reads.load(Ordering::Relaxed), 0);
            for cancel in [true, false] {
                let before = source.reads.load(Ordering::Relaxed);
                let timeout_ms = if cancel { 10_000 } else { 300 };
                let (status, created) = call(
                    &base,
                    "POST",
                    "/api/v1/jobs",
                    Some(json!({
                        "sql":"select n from paced", "timeout_ms":timeout_ms, "wait_ms":0
                    })),
                )
                .await;
                if cancel {
                    assert_eq!(status, 202);
                } else {
                    assert!(matches!(status, 200 | 202));
                }
                let id = created["job_id"].as_u64().unwrap();
                if cancel {
                    tokio::time::timeout(Duration::from_secs(2), async {
                        loop {
                            let (_, job) =
                                call(&base, "GET", &format!("/api/v1/jobs/{id}"), None).await;
                            let progress = &job["progress"];
                            if progress["rows_scanned"].as_u64().unwrap() > 0 {
                                assert_eq!(job["state"], "RUNNING");
                                assert!(progress["current_stage"].as_u64().unwrap() > 0);
                                assert!(progress["bytes_scanned"].as_u64().unwrap() > 0);
                                assert!(progress["splits_total"].as_u64().unwrap() > 0);
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                    })
                    .await
                    .unwrap();
                    assert_eq!(
                        call(&base, "DELETE", &format!("/api/v1/jobs/{id}"), None)
                            .await
                            .0,
                        200
                    );
                }
                let r = terminal(&base, id).await;
                assert_eq!(r["state"], if cancel { "CANCELLED" } else { "FAILED" });
                assert_eq!(
                    r["error"],
                    if cancel {
                        "Job cancelled"
                    } else {
                        "Job timed out"
                    }
                );
                assert!(source.reads.load(Ordering::Relaxed) - before < 256);
            }
            let (status, query) = call(
                &base,
                "POST",
                "/api/v1/jobs",
                Some(json!({"sql":"select 77"})),
            )
            .await;
            assert_eq!(status, 200);
            assert_eq!(query["result"]["total_rows"], 1);
            let (_, jobs) = call(&base, "GET", "/api/v1/jobs?state=SUCCEEDED&limit=10", None).await;
            let (_, limited) =
                call(&base, "GET", "/api/v1/jobs?state=SUCCEEDED&limit=1", None).await;
            assert_eq!(limited["returned_count"], 1);
            assert_eq!(limited["total_count"], jobs["total_count"]);
            assert!(limited["total_count"].as_u64().unwrap() > 1);
            assert_eq!(limited["truncated"], true);
            assert!(
                jobs["jobs"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["sql"] == "select 77")
            );
        }
        http_server.stop().await;
        drop(control);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submitted_job_survives_disconnect_and_pipeline_is_preserved() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;

    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let (control, source) = plane(&dir);
    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let address = http_server.addr;
    let base = format!("http://{address}");
    let mut peer = TcpStream::connect(address).await.unwrap();
    let body = r#"{"sql":"SELECT n FROM paced","timeout_ms":10000,"wait_ms":0}"#;
    peer.write_all(
        format!("POST /api/v1/jobs HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-only\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes(),
    ).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while source.reads.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    let (_, jobs) = call(&base, "GET", "/api/v1/jobs", None).await;
    let active = jobs["jobs"][0]["job_id"].as_u64().unwrap();
    drop(peer);
    let (code, state) = call(&base, "GET", &format!("/api/v1/jobs/{active}"), None).await;
    assert_eq!(code, 200);
    assert_ne!(state["state"], "CANCELLED");
    assert_eq!(
        call(
            &base,
            "GET",
            &format!("/api/v1/jobs/{active}/results"),
            None
        )
        .await
        .0,
        409
    );
    let live = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let (_, state) = call(&base, "GET", &format!("/api/v1/jobs/{active}"), None).await;
            if state["progress"]["rows_scanned"].as_u64().unwrap() > 0 {
                break state;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(live["state"], "RUNNING");
    assert!(live["progress"]["bytes_scanned"].as_u64().unwrap() > 0);
    assert_eq!(
        call(&base, "DELETE", &format!("/api/v1/jobs/{active}"), None)
            .await
            .0,
        200
    );
    assert_eq!(terminal(&base, active).await["state"], "CANCELLED");

    let mut peer = TcpStream::connect(address).await.unwrap();
    let body = r#"{"sql":"SELECT 42"}"#;
    peer.write_all(format!(
        "POST /api/v1/jobs HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-only\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        body.len()
    ).as_bytes()).await.unwrap();
    let mut replies = String::new();
    tokio::time::timeout(Duration::from_secs(2), peer.read_to_string(&mut replies))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replies.matches("HTTP/1.1 200").count(), 2);
    assert!(replies.contains("\"state\":\"SUCCEEDED\""));
    assert!(replies.contains("\"status\":\"ok\""));

    let result = control
        .execute_sql_with_cancel("SELECT 1", None, Arc::new(false.into()))
        .unwrap();
    assert_eq!(result.total_rows, 1);

    http_server.stop().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn result_formats_and_workspace_bound_retries() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let (control, _) = plane(&dir);
    let http_server = crate::common::TestHttpServer::start(control).await;
    let base = http_server.url();
    for (body, key) in [
        (json!({"stage_execution_mod":"auto"}), "stage_execution_mod"),
        (json!({"max_rows":10}), "max_rows"),
        (
            json!({"limits":{"memory_limit_bytes":123}}),
            "memory_limit_bytes",
        ),
        (json!({"memory_limit":0}), "memory_limit"),
        (json!({"limits":{"memory_limit":0}}), "memory_limit"),
        (
            json!({"memory_limit":10,"limits":{"memory_limit":20}}),
            "memory_limit",
        ),
        (
            json!({"timeout_ms":10,"limits":{"timeout_ms":20}}),
            "timeout_ms",
        ),
        (
            json!({"max_scan_bytes":10,"limits":{"max_scan_bytes":20}}),
            "max_scan_bytes",
        ),
    ] {
        let mut request = body;
        request["sql"] = json!("SELECT 'not-in-errors'");
        let (status, error) = call(&base, "POST", "/api/v1/jobs", Some(request)).await;
        assert_eq!(status, 400, "{error}");
        assert!(error.to_string().contains(key), "{error}");
        assert!(!error.to_string().contains("not-in-errors"));
    }
    let (status, record) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT 1", "timeout_ms":5000, "limits":{"timeout_ms":5000}})),
    )
    .await;
    assert_eq!(status, 200, "{record}");
    for sql in ["", "select 1; seleTC fixture"] {
        let (status, error) = call(&base, "POST", "/api/v1/jobs", Some(json!({"sql": sql}))).await;
        assert_eq!(status, 400);
        assert_eq!(error["error_code"], "invalid_sql");
    }
    let (status, error) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELETC 'secret-token-value'", "wait_ms":0})),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(
        error,
        json!({
            "error": "Invalid SQL statement at Line: 1, Column: 1",
            "error_code": "invalid_sql",
            "error_detail": {
                "category": "user",
                "retryable": false,
                "truncated": false
            },
            "sql_location": {"primary": {"start": 0, "end": 6}}
        })
    );
    let marker = dir.join("script-preflight");
    let query = format!(
        "COPY (SELECT 1 AS id) TO '{}' (FORMAT PARQUET); SELECT * FROM missing_preflight_input",
        marker.with_extension("parquet").display()
    );
    let (_, rejected) = call(&base, "POST", "/api/v1/jobs", Some(json!({"sql":query}))).await;
    assert!(rejected.get("job_id").is_none(), "{rejected}");
    assert!(!marker.with_extension("parquet").exists());
    let output = marker.with_extension("goose");
    let sql = format!(
        "COPY (SELECT 1 AS id) TO '{}' (FORMAT GOOSE); CREATE TEMP TABLE scratch AS SELECT 1 AS id",
        output.display()
    );
    let (_, rejected) = call(&base, "POST", "/api/v1/jobs", Some(json!({"sql":sql}))).await;
    assert!(
        !output.exists(),
        "the first statement wrote a durable file: {rejected}"
    );
    assert!(
        rejected["error"]
            .as_str()
            .unwrap()
            .contains("Stateless HTTP"),
        "{rejected}"
    );
    assert!(rejected.get("job_id").is_none(), "{rejected}");
    let (_, rejected) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"select 1","workspace":"unrecognized statement"})),
    )
    .await;
    assert!(
        rejected["error"]
            .as_str()
            .unwrap()
            .contains("Workspace line 1, column"),
        "{rejected}"
    );
    let (_, job) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"select 1; select $value as last_value","params":{"value":u64::MAX}})),
    )
    .await;
    assert_eq!(job["state"], "SUCCEEDED", "{job}");
    assert_eq!(job["schema"][0]["name"], "last_value");
    let job_id = job["job_id"].as_u64().unwrap();
    let bytes = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{job_id}/results"),
        None,
        &[("Authorization", "Bearer test-only")],
    )
    .await
    .unwrap();
    let (script_schema, _) =
        goose_io::arrow_ipc::decode_batches_from_arrow_ipc(&bytes.body[..]).unwrap();
    assert_eq!(script_schema.fields[0].data_type, DataType::UInt64);
    let (_, failed) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"select * from nonexistent_relation; select 1"})),
    )
    .await;
    assert_eq!(failed["state"], "FAILED");
    let (status, e) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"CALL 'private-fixture'("})),
    )
    .await;
    assert_eq!(status, 400);
    assert!(e["error"].as_str().unwrap().contains("CALL"));
    assert!(!e.to_string().contains("private-fixture"));
    let (status, validated) = call(
        &base,
        "POST",
        "/api/v1/jobs/validate-workspace",
        Some(json!("")),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(validated["declarations"], 0);
    assert_eq!(
        call(
            &base,
            "POST",
            "/api/v1/jobs/validate-workspace",
            Some(json!("unrecognized syntax"))
        )
        .await
        .0,
        400
    );
    for (key, value) in [
        ("threads", json!(8)),
        ("max_inflight_reads", json!(0)),
        ("stage_execution_mode", json!("invalid")),
        ("stage_execution_mod", json!("batch")),
    ] {
        let dsl = json!(format!("set {key} = {value}"));
        let envelope = json!({"settings":{(key):value}});
        for workspace in [dsl, envelope] {
            for (path, body) in [
                ("/api/v1/jobs/validate-workspace", workspace.clone()),
                (
                    "/api/v1/jobs",
                    json!({"sql":"SELECT 1","workspace":workspace}),
                ),
            ] {
                let (status, error) = call(&base, "POST", path, Some(body)).await;
                assert_eq!(status, 400, "{error}");
                assert!(error["error"].as_str().unwrap().contains(key), "{error}");
            }
        }
    }
    let sql = "select ';,' as label, cast('9007199254740992' as bigint) as n, cast('18446744073709551615' as uint64) as u, cast(12.34 as decimal(8,2)) as d, unhex('00AB') as b, parse_json('[1]') as v";
    let mut payload = json!({"sql":sql, "result_mode": "spill_parquet", "idempotency_key":"workspace-retry","workspace":{"secrets":{"demo":{"kind":"bearer","token":"fixture-only-first"}}}});
    let (status, job) = call(&base, "POST", "/api/v1/jobs", Some(payload.clone())).await;
    assert_eq!(status, 200, "{job}");
    assert_eq!(job["state"], "SUCCEEDED", "{job}");
    let id = job["job_id"].as_u64().unwrap();
    assert!(job.get("rows").is_none() && job.get("payload_hash").is_none());
    assert_eq!(job["schema"].as_array().unwrap().len(), 6);
    assert_eq!(job["result"]["preferred_chunk_rows"], 65536);
    assert_eq!(job["result"]["binary_encoding"], "hex");
    assert_eq!(job["progress"]["phase"], "succeeded");
    let (_, retry) = call(&base, "POST", "/api/v1/jobs", Some(payload.clone())).await;
    assert_eq!(retry["job_id"], id);
    payload["workspace"]["secrets"]["demo"]["token"] = json!("fixture-only-second");
    assert_eq!(
        call(&base, "POST", "/api/v1/jobs", Some(payload)).await.0,
        409
    );
    let url = format!("{base}/api/v1/jobs/{id}/results");
    let auth = ("Authorization", "Bearer test-only");
    let arrow = http_request("GET", &url, None, &[auth]).await.unwrap();
    assert_eq!(
        arrow.headers["x-goose-coordinator-id"],
        job["coordinator_id"].as_str().unwrap()
    );
    assert_eq!(
        arrow.headers["content-type"],
        "application/vnd.apache.arrow.stream"
    );
    let (schema, batches) =
        goose_io::arrow_ipc::decode_batches_from_arrow_ipc(&arrow.body[..]).unwrap();
    assert_eq!(schema.fields[5].data_type, DataType::Variant);
    assert_eq!(batches[0].get_row(0)[2], ScalarValue::UInt64(u64::MAX));
    let expected = json!([
        ";,",
        "9007199254740992",
        "18446744073709551615",
        "12.34",
        "00ab",
        [1]
    ]);
    for mime in [
        "application/json",
        "application/x-ndjson",
        "text/csv",
        "text/tab-separated-values",
        "image/png",
    ] {
        let response = http_request("GET", &url, None, &[auth, ("Accept", mime)])
            .await
            .unwrap();
        if mime == "image/png" {
            assert_eq!(response.status, 406);
            continue;
        }
        assert_eq!(response.status, 200);
        match mime {
            "application/json" => assert_eq!(
                serde_json::from_slice::<Value>(&response.body).unwrap()["rows"][0],
                expected
            ),
            "application/x-ndjson" => {
                let row: Value = serde_json::from_slice(&response.body).unwrap();
                for (i, k) in ["label", "n", "u", "d", "b", "v"].iter().enumerate() {
                    assert_eq!(row[k], expected[i]);
                }
            }
            "text/csv" => assert_eq!(
                String::from_utf8(response.body).unwrap(),
                "label,n,u,d,b,v\r\n\";,\",9007199254740992,18446744073709551615,12.34,00ab,[1]\r\n"
            ),
            _ => assert_eq!(
                String::from_utf8(response.body).unwrap(),
                "label\tn\tu\td\tb\tv\r\n;,\t9007199254740992\t18446744073709551615\t12.34\t00ab\t[1]\r\n"
            ),
        }
    }
    let duplicates = json!({"sql": "select 1 as a, 2 as a, 3 as a_2, 4 as a, 5 as a_2"});
    let (status, job_with_duplicates) = call(&base, "POST", "/api/v1/jobs", Some(duplicates)).await;
    assert_eq!(status, 200, "{job_with_duplicates}");
    let duplicate_id = job_with_duplicates["job_id"].as_u64().unwrap();
    let duplicate_url = format!("{base}/api/v1/jobs/{duplicate_id}/results");
    let response = http_request(
        "GET",
        &duplicate_url,
        None,
        &[auth, ("Accept", "application/x-ndjson")],
    )
    .await
    .unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(
        serde_json::from_slice::<Value>(&response.body).unwrap(),
        json!({"a": 1, "a_3": 2, "a_2": 3, "a_4": 4, "a_2_2": 5})
    );
    assert!(
        std::fs::read_dir(&dir)
            .unwrap()
            .all(|p| p.unwrap().file_name() == "results")
    );
    let (_, history) = call(&base, "GET", "/api/v1/queries", None).await;
    assert!(!history.to_string().contains("fixture-only"));
    std::fs::remove_file(job["result_uri"].as_str().unwrap()).unwrap();
    assert_eq!(
        http_request("GET", &url, None, &[auth])
            .await
            .unwrap()
            .status,
        410
    );
    http_server.stop().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn bounded_cluster_job_uses_one_scan_ledger_for_both_statements() {
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        scale_out_threshold_bytes: 1,
        num_threads: 2,
        ..Default::default()
    });
    let mut workers = Vec::new();
    for id in 0..2 {
        let worker = local_worker(goose_exec::ExecutionConfig::default());
        control
            .register_worker(format!("budget-{id}"), worker.addr(), None, 1)
            .unwrap();
        workers.push(worker);
    }
    let dir = crate::common::test_dir::TestDir::new("scan-budget");
    let data = "{\"v\":1,\"s\":\"abcdefghijklmnopqr\"}\n".repeat(6000);
    for id in 0..4 {
        std::fs::write(dir.path().join(format!("{id}.jsonl")), &data).unwrap();
    }
    let query = format!(
        "SELECT SUM(v) FROM read_json('{}/*.jsonl')",
        dir.path().display()
    );
    let run = async |sql: String, max_scan_bytes| {
        let record = control
            .jobs
            .submit(
                control.clone(),
                goose_control::JobRequest {
                    sql,
                    max_scan_bytes,
                    ..Default::default()
                },
            )
            .unwrap();
        control
            .jobs
            .wait(record.job_id, std::time::Duration::from_secs(20))
            .await
            .unwrap()
    };
    let unlimited = run(query.clone(), None).await;
    assert_eq!(
        unlimited.state,
        goose_control::JobState::Succeeded,
        "{:?}",
        unlimited.error
    );
    assert_eq!(
        unlimited.routing_mode,
        Some(goose_control::RoutingMode::DistributedCluster)
    );
    assert_eq!(unlimited.progress.charged_scan_bytes, None);
    let total = 4 * data.len() as u64;
    assert_eq!(unlimited.progress.planned_scan_bytes, Some(total));
    assert_eq!(unlimited.progress.completed_scan_bytes, total);

    // Three separately aggregated inputs feed a distributed join. Sample the same job
    // snapshots that the remote terminal uses and follow its denominator through completion.
    let input = dir.path().display();
    let branch =
        |id| format!("(SELECT v, COUNT(*) AS n FROM read_json('{input}/{id}.jsonl') GROUP BY v)");
    let sql = format!(
        "SELECT SUM(a.n + b.n + c.n) FROM {} a JOIN {} b ON a.v = b.v JOIN {} c ON c.v = b.v",
        branch(0),
        branch(1),
        branch(2)
    );
    let job = control
        .jobs
        .submit(
            control.clone(),
            goose_control::JobRequest {
                sql,
                ..Default::default()
            },
        )
        .unwrap();
    let total = 3 * data.len() as u64;
    let mut running_total = false;
    let mut previous = 0;
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let sample = control
                .jobs
                .wait(job.job_id, std::time::Duration::from_millis(1))
                .await
                .unwrap();
            if sample.progress.planned_scan_bytes.is_some() || running_total {
                assert_eq!(sample.progress.planned_scan_bytes, Some(total));
                assert!(sample.progress.completed_scan_bytes >= previous);
                previous = sample.progress.completed_scan_bytes;
                running_total |= !sample.state.terminal();
            }
            if sample.state.terminal() {
                assert_eq!(
                    sample.state,
                    goose_control::JobState::Succeeded,
                    "{:?}",
                    sample.error
                );
                assert_eq!(
                    sample.routing_mode,
                    Some(goose_control::RoutingMode::DistributedCluster)
                );
                assert!(
                    sample
                        .physical_plan
                        .as_deref()
                        .unwrap()
                        .matches("ShuffleExchangeExec")
                        .count()
                        >= 3
                );
                assert!(running_total, "missing a running percentage");
                assert_eq!(previous, total);
                break;
            }
        }
    })
    .await
    .unwrap();

    let cap = (data.len() * 6) as u64;
    let one = run(query.clone(), Some(cap)).await;
    assert_eq!(
        one.state,
        goose_control::JobState::Succeeded,
        "{:?}",
        one.error
    );
    assert_eq!(
        one.routing_mode,
        Some(goose_control::RoutingMode::DistributedCluster)
    );
    let accepted = one.progress.charged_scan_bytes.unwrap();
    assert!((data.len() as u64 * 4..=cap).contains(&accepted));
    let twice = run(format!("{query}; {query}"), Some(cap)).await;
    assert_eq!(twice.state, goose_control::JobState::Failed);
    assert!(twice.error.unwrap().contains("max_scan_bytes"));
    assert_eq!(twice.progress.planned_scan_bytes, None);
    assert!((accepted..=cap).contains(&twice.progress.charged_scan_bytes.unwrap()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_cursor_delivers_rows_while_running_and_cancels_on_disconnect() {
    use tokio::io::AsyncBufReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::io::BufReader;
    use tokio::net::TcpStream;

    let dir = crate::common::test_dir::TestDir::new("live-results");
    let (control, source) = plane(dir.path());
    let server = crate::common::TestHttpServer::start(control).await;
    let base = server.url();
    let (status, job) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT n FROM paced","result_mode":"stream_arrow","wait_ms":0})),
    )
    .await;
    assert_eq!(status, 202, "{job}");
    let id = job["job_id"].as_u64().unwrap();
    let path = format!("/api/v1/jobs/{id}/results?wait_ms=1000");
    let mut peer = BufReader::new(TcpStream::connect(server.addr).await.unwrap());
    peer.get_mut().write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-only\r\nAccept: application/x-ndjson\r\n\r\n").as_bytes()).await.unwrap();
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert_ne!(peer.read_line(&mut headers).await.unwrap(), 0);
    }
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    let mut size = String::new();
    peer.read_line(&mut size).await.unwrap();
    assert!(usize::from_str_radix(size.trim(), 16).unwrap() > 0);
    let mut first = String::new();
    peer.read_line(&mut first).await.unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&first).unwrap(),
        json!({"n":7})
    );
    assert!(source.reads.load(Ordering::Relaxed) < 512);
    assert_eq!(
        call(&base, "GET", &format!("/api/v1/jobs/{id}"), None)
            .await
            .1["state"],
        "RUNNING"
    );
    let other = http_request(
        "GET",
        &format!("{base}{path}"),
        None,
        &[
            ("Authorization", "Bearer test-only"),
            ("Accept", "text/csv"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(other.status, 409);
    drop(peer);
    let state = terminal(&base, id).await;
    assert_eq!(state["state"], "CANCELLED", "{state}");
    assert_eq!(state["error_code"], "cancelled");
    assert!(source.reads.load(Ordering::Relaxed) < 512);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_cursor_formats_empty_results_and_preflight_errors() {
    let dir = crate::common::test_dir::TestDir::new("live-formats");
    let (control, _) = plane(dir.path());
    let server = crate::common::TestHttpServer::start(control).await;
    let base = server.url();
    for (accept, expected) in [
        ("text/csv", "v\r\n7\r\n"),
        ("text/tab-separated-values", "v\r\n7\r\n"),
        ("application/x-ndjson", "{\"v\":7}\n"),
    ] {
        let (_, job) = call(
            &base,
            "POST",
            "/api/v1/jobs",
            Some(json!({"sql":"SELECT 7 AS v","result_mode":"stream_arrow"})),
        )
        .await;
        let id = job["job_id"].as_u64().unwrap();
        let url = format!("{base}/api/v1/jobs/{id}/results?wait_ms=2000");
        let denied = http_request("GET", &url, None, &[]).await.unwrap();
        assert_eq!(denied.status, 401);
        let out = http_request(
            "GET",
            &url,
            None,
            &[("Authorization", "Bearer test-only"), ("Accept", accept)],
        )
        .await
        .unwrap();
        assert_eq!(out.status, 200);
        assert_eq!(out.body, expected.as_bytes());
        assert_eq!(terminal(&base, id).await["total_rows"], 1);
        assert_eq!(
            call(&base, "GET", &format!("/api/v1/queries/{id}"), None)
                .await
                .1["rows_out"],
            1
        );
        assert_eq!(
            http_request("GET", &url, None, &[("Authorization", "Bearer test-only")])
                .await
                .unwrap()
                .status,
            410
        );
    }
    let (_,job)=call(&base,"POST","/api/v1/jobs",Some(json!({"sql":"SELECT CAST(NULL AS INTEGER) AS v WHERE false","result_mode":"stream_arrow"}))).await;
    let id = job["job_id"].as_u64().unwrap();
    let empty = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{id}/results?wait_ms=2000"),
        None,
        &[("Authorization", "Bearer test-only")],
    )
    .await
    .unwrap();
    assert_eq!(empty.status, 200);
    let ipc = goose_io::arrow_ipc::ArrowIpcStreamReader::new(empty.body.as_slice()).unwrap();
    assert_eq!(ipc.schema().fields[0].name, "v");
    assert_eq!(terminal(&base, id).await["total_rows"], 0);
    let (status, err) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"select 1;select 2","result_mode":"stream_arrow"})),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(
        err["error"],
        "stream_arrow requires a single read-only statement"
    );
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_cursor_preserves_errors_before_and_after_first_rows() {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpStream;

    let dir = crate::common::test_dir::TestDir::new("live-errors");
    let (control, _) = plane(dir.path());
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let values =
        ["7", "bad"].map(|s| rows_from_columns(&schema, &[&[ScalarValue::Utf8(s.into())]]));
    control.catalog.register_custom_table(
        "text_rows",
        Arc::new(MemoryTableSource::new("text_rows", schema, values.to_vec())),
    );
    let server = crate::common::TestHttpServer::start(control).await;
    let base = server.url();
    let (_, job) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(json!({"sql":"SELECT CAST('bad' AS INT) AS n","result_mode":"stream_arrow"})),
    )
    .await;
    let id = job["job_id"].as_u64().unwrap();
    let response = http_request(
        "GET",
        &format!("{base}/api/v1/jobs/{id}/results?wait_ms=2000"),
        None,
        &[("Authorization", "Bearer test-only")],
    )
    .await
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&response.body).unwrap()["error_code"],
        "type_mismatch"
    );

    let (_, job) = call(
        &base,
        "POST",
        "/api/v1/jobs",
        Some(
            json!({"sql":"SELECT CAST(s AS INT) AS n FROM text_rows","result_mode":"stream_arrow"}),
        ),
    )
    .await;
    let id = job["job_id"].as_u64().unwrap();
    let mut peer = TcpStream::connect(server.addr).await.unwrap();
    peer.write_all(format!("GET /api/v1/jobs/{id}/results?wait_ms=2000 HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-only\r\nAccept: application/x-ndjson\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
    let mut reply = String::new();
    tokio::time::timeout(Duration::from_secs(3), peer.read_to_string(&mut reply))
        .await
        .unwrap()
        .unwrap();
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    assert!(reply.contains("{\"n\":7}"), "{reply}");
    assert!(!reply.ends_with("0\r\n\r\n"), "{reply}");
    let failed = terminal(&base, id).await;
    assert_eq!(failed["state"], "FAILED");
    assert_eq!(failed["error_code"], "type_mismatch");
    server.stop().await;
}
