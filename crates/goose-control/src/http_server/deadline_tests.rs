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

async fn test_request(mut req: ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
    req.headers.insert("host".into(), "localhost".into());
    req.headers
        .insert("content-type".into(), "application/json".into());
    route_request(req, ([127, 0, 0, 1], 80).into(), control).await
}

#[tokio::test]
async fn authenticated_requests_check_origin_and_json_media_type() {
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(crate::MemoryJobStore::new(4)),
            crate::JobOptions {
                auth: Some(crate::BearerToken::new("fixture".into()).unwrap()),
                cluster_auth: Some(crate::BearerToken::new("worker-fixture".into()).unwrap()),
                ..Default::default()
            },
        )
        .unwrap();
    for (method, path, credential, extra, status) in [
        ("POST", "/api/v1/jobs", "fixture", None, 415),
        (
            "DELETE",
            "/api/v1/jobs/1",
            "fixture",
            Some(("origin", "https://ui.invalid")),
            403,
        ),
        (
            "POST",
            "/api/v1/internal/worker/test/drain",
            "worker-fixture",
            Some(("content-type", "text/plain")),
            415,
        ),
        (
            "POST",
            "/api/v1/internal/worker/test/drain",
            "fixture",
            None,
            401,
        ),
    ] {
        let mut headers = HashMap::from([
            ("host".into(), "localhost".into()),
            ("authorization".into(), format!("Bearer {credential}")),
        ]);
        if let Some((key, value)) = extra {
            headers.insert(key.into(), value.into());
        }
        let req = ParsedHttpRequest {
            method: method.into(),
            path: path.into(),
            query: Default::default(),
            headers,
            body: Vec::new(),
            keep_alive: false,
            http_11: true,
        };
        assert_eq!(
            route_request(req, ([127, 0, 0, 1], 80).into(), &control)
                .await
                .status,
            status
        );
    }
}

#[tokio::test]
async fn api_validates_numeric_values() {
    let control = ControlPlane::new(Default::default());
    let request = |method: &str, path: &str, query, headers| ParsedHttpRequest {
        method: method.into(),
        path: path.into(),
        query,
        headers,
        body: Vec::new(),
        keep_alive: false,
        http_11: true,
    };
    let reply = test_request(
        request(
            "POST",
            "/api/v1/jobs",
            HashMap::new(),
            HashMap::from([("x-goose-timeout-ms".into(), "invalid".into())]),
        ),
        &control,
    )
    .await;
    assert_eq!(reply.status, 400);
    let error: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(error["error_code"], "invalid_sql");
    assert_eq!(error["error_detail"]["category"], "user");
    assert_eq!(error["error_detail"]["retryable"], false);
}

#[tokio::test]
async fn http_error_and_failed_job_emit_redacted_error_detail() {
    let secret_err = ControlError::transport(
        "failed reading s3://user:supersecret@bucket/path?X-Amz-Signature=deadbeef",
    )
    .with_report(
        goose_ir::ErrorReport::new(
            goose_ir::ErrorCode::Transport,
            "failed reading s3://user:supersecret@bucket/path?X-Amz-Signature=deadbeef",
        )
        .with_context(goose_ir::ErrorContext {
            query_id: Some("q-7".into()),
            stage_id: Some(2),
            attempt: Some(1),
            worker_id: Some("worker-1".into()),
            operator: Some("ParquetScan".into()),
        }),
    );
    let out = HttpOut::error(&secret_err);
    assert_eq!(out.status, 500);
    let body: serde_json::Value = serde_json::from_slice(&out.body).unwrap();
    assert_eq!(body["error_code"], "transport");
    assert_eq!(body["error_detail"]["category"], "transient");
    assert_eq!(body["error_detail"]["retryable"], true);
    assert_eq!(body["error_detail"]["context"]["worker_id"], "worker-1");
    let serialized = body.to_string();
    assert!(
        !serialized.contains("supersecret") && !serialized.contains("deadbeef"),
        "credentials must be redacted from HTTP error payload: {serialized}"
    );

    let control = ControlPlane::new(Default::default());
    // Async /api/v1/jobs persists error_detail with query_id on the failed JobRecord.
    let submit = ParsedHttpRequest {
        method: "POST".into(),
        path: "/api/v1/jobs".into(),
        query: HashMap::new(),
        headers: HashMap::new(),
        body: serde_json::to_vec(&json!({ "sql": "SELECT 1 / 0" })).unwrap(),
        keep_alive: false,
        http_11: true,
    };
    let reply = test_request(submit, &control).await;
    assert_eq!(reply.status, 200);
    let submitted: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
    let job_id = submitted["job_id"].as_u64().expect("job_id");
    let poll = ParsedHttpRequest {
        method: "GET".into(),
        path: format!("/api/v1/jobs/{job_id}"),
        query: HashMap::from([("wait_ms".into(), "2000".into())]),
        headers: HashMap::new(),
        body: Vec::new(),
        keep_alive: false,
        http_11: true,
    };
    let polled = test_request(poll, &control).await;
    assert_eq!(polled.status, 200);
    let record: serde_json::Value = serde_json::from_slice(&polled.body).unwrap();
    assert_eq!(record["state"], "FAILED");
    assert_eq!(record["error_code"], "division_by_zero");
    assert_eq!(record["error_detail"]["category"], "user");
    assert_eq!(record["error_detail"]["retryable"], false);
    assert_eq!(
        record["error_detail"]["context"]["query_id"],
        job_id.to_string()
    );
}

use super::*;

#[tokio::test]
async fn trusted_headers_bind_job_records_and_live_telemetry() {
    let plain = ControlPlane::new(Default::default());
    let secured = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(crate::MemoryJobStore::new(64)),
            crate::JobOptions {
                auth: Some(crate::BearerToken::new("fixture".into()).unwrap()),
                ..Default::default()
            },
        )
        .unwrap();
    let request = |path: &str, id: &str, weight: &str, body: serde_json::Value| ParsedHttpRequest {
        method: "POST".into(),
        path: path.into(),
        query: Default::default(),
        headers: HashMap::from([
            ("authorization".into(), "Bearer fixture".into()),
            ("x-goose-tenant".into(), id.into()),
            ("x-goose-tenant-weight".into(), weight.into()),
        ]),
        body: serde_json::to_vec(&body).unwrap(),
        keep_alive: false,
        http_11: true,
    };
    let mut tables = request("/api/v1/tables", "acme", "300", json!(null));
    tables.method = "GET".into();
    tables
        .headers
        .insert("x-goose-timeout-ms".into(), "0".into());
    let response = test_request(tables, &secured).await;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["error_code"],
        "cancelled"
    );
    let sql = json!({"sql":"SELECT 1"});
    assert_eq!(
        test_request(request("/api/v1/jobs", "acme", "300", sql.clone()), &plain)
            .await
            .status,
        200
    );
    for (id, w) in [("acme", "0"), ("bad name", "300"), ("acme", "1.0")] {
        assert_eq!(
            test_request(request("/api/v1/jobs", id, w, sql.clone()), &secured)
                .await
                .status,
            400
        );
    }
    let resp = test_request(request("/api/v1/jobs", "acme", "300", sql), &secured).await;
    assert_eq!(resp.status, 200);
    let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
    assert_eq!(body["tenant_id"], "acme");
    assert_eq!(body["tenant_weight"], 300);
    let rec = &secured.history.list(1)[0];
    assert_eq!((&*rec.tenant_id, rec.tenant_weight), ("acme", 300));
    let metrics = secured.prometheus_metrics();
    assert!(metrics.contains(r#"goose_tenant_queries_total{tenant="acme"} 1"#));
    assert!(metrics.contains(r#"goose_tenant_active_queries{tenant="acme"} 0"#));
    for id in ["acme", "second"] {
        let body = json!({"sql":"SELECT 19","tenant":{"id":"forged","weight":9900},"tenant_id":"forged","idempotency_key":"same"});
        let resp = test_request(request("/api/v1/jobs", id, "300", body), &secured).await;
        assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));
    }
    for id in ["acme", "second"] {
        let record = secured.jobs.store.find_for_tenant(id, "same").unwrap();
        assert_eq!((record.tenant_id.as_str(), record.tenant_weight), (id, 300));
    }
    let job = secured
        .jobs
        .store
        .find_for_tenant("acme", "same")
        .unwrap()
        .job_id;
    let qid = secured.history.list_for_tenant(1, Some("acme"))[0].query_id;
    for (method, path) in [
        ("GET", format!("/api/v1/jobs/{job}")),
        ("GET", format!("/api/v1/jobs/{job}/results")),
        ("DELETE", format!("/api/v1/jobs/{job}")),
        ("GET", format!("/api/v1/queries/{qid}")),
    ] {
        let mut get = request(&path, "second", "300", json!({}));
        get.method = method.into();
        assert_eq!(test_request(get, &secured).await.status, 404);
    }
    for key in ["queries", "jobs"] {
        let mut get = request(&format!("/api/v1/{key}"), "second", "300", json!({}));
        get.method = "GET".into();
        let response = test_request(get, &secured).await;
        assert_eq!(response.status, 200);
        let page: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        let rows = page[key].as_array().unwrap();
        assert!(!rows.is_empty());
        assert!(rows.iter().all(|r| r["tenant_id"] == "second"));
    }
}

#[tokio::test]
async fn duplicate_tenant_headers_are_bad_requests() {
    use tokio::io::AsyncWriteExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    for name in ["X-Goose-Tenant", "X-Goose-Tenant-Weight"] {
        let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut socket, _) = listener.accept().await.unwrap();
        client
            .write_all(
                format!("GET /api/v1/queries HTTP/1.1\r\n{name}: 100\r\n{name}: 100\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let error = read_http_request(&mut socket, &mut Vec::new(), |_, _| false)
            .await
            .err()
            .unwrap();
        assert_eq!(error.http_status(), 400);
    }
}

#[test]
fn utilization_is_live_and_releases_refs_on_errors_and_cancellation() {
    let host = goose_ir::GlobalContext::isolated().build();
    host.set_extension(Arc::new(
        goose_exec::ExecGlobalContext::with_morsel_threads(1),
    ));
    let control = ControlPlane::new(Default::default()).with_global_context(host.clone());
    let _host = host.enter();
    let a = goose_ir::TenantTag::new("a", 100).unwrap();
    let b = goose_ir::TenantTag::new("b", 300).unwrap();
    let hold = |tag: &goose_ir::TenantTag| {
        let _t = tag.enter();
        control.cluster.begin_query()
    };
    let active = (hold(&a), hold(&b));
    let rows = crate::metrics::tenant_utilizations(&control.cluster);
    assert_eq!(
        rows.iter()
            .map(|r| r.effective_share_pct)
            .collect::<Vec<_>>(),
        [25.0, 75.0]
    );
    drop(active);
    let ctrl = control.with_tenant(a.clone());
    assert!(ctrl.execute_sql("SELECT missing_column", None).is_err());
    assert_eq!(
        ctrl.execute_sql_with_cancel(
            "SELECT SUM(generate_series) FROM generate_series(1, 16)",
            None,
            Arc::new(std::sync::atomic::AtomicBool::new(true))
        )
        .unwrap_err()
        .code,
        goose_ir::ErrorCode::Cancelled
    );
    assert!(
        crate::metrics::tenant_utilizations(&ctrl.cluster)
            .iter()
            .all(|r| r.active_queries == 0)
    );
    let _ambient = b.enter();
    let default = ctrl.with_tenant(goose_ir::TenantTag::default());
    default.execute_sql("SELECT 1", None).unwrap();
    assert_eq!(default.history.list(1)[0].tenant_id, "default");
}

#[tokio::test]
async fn cors_is_opt_in_and_health_exposes_only_probe_fields() {
    let make_request = |method: &str, origin: &str| ParsedHttpRequest {
        method: method.into(),

        path: "/healthz".into(),

        query: Default::default(),
        headers: HashMap::from([("origin".into(), origin.into())]),
        body: vec![],
        keep_alive: false,
        http_11: true,
    };
    let default = ControlPlane::new(Default::default());
    let response = test_request(make_request("OPTIONS", "https://ui.example"), &default).await;
    assert_eq!(response.status, 403);
    assert!(response.extra_headers.is_empty());
    let configured = ControlPlane::new(crate::ControlPlaneConfig {
        cors_allow_origins: vec!["https://ui.example".into()],
        ..Default::default()
    });
    let response = test_request(
        make_request("OPTIONS", "https://other.example"),
        &configured,
    )
    .await;
    assert_eq!(response.status, 403);
    assert!(response.extra_headers.is_empty());
    let response = test_request(make_request("OPTIONS", "https://ui.example"), &configured).await;
    assert_eq!(response.status, 204);
    assert!(
        response
            .extra_headers
            .contains(&("Vary".into(), "Origin".into()))
    );
    assert!(response.extra_headers.contains(&(
        "Access-Control-Expose-Headers".into(),
        "X-Goose-Coordinator-Id".into()
    )));
    assert!(response.extra_headers.contains(&(
        "Access-Control-Allow-Origin".into(),
        "https://ui.example".into()
    )));
    let response = test_request(make_request("GET", "https://other.example"), &configured).await;
    let health: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(health, json!({"status":"ok", "draining":false}));
    assert!(response.extra_headers.is_empty());
}

#[tokio::test]
async fn server_ingress_enforces_local_and_http_location_policy() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let csv = dir.join("data.csv");
    std::fs::write(&csv, "x\n1\n").unwrap();
    let path = csv.to_str().unwrap();
    let default = ControlPlane::new(Default::default());
    assert!(default.inspect_source(path).is_err());
    let control = ControlPlane::new(crate::ControlPlaneConfig {
        allowed_local_roots: vec![csv.clone()],
        ..Default::default()
    });
    assert!(control.inspect_source(path).is_ok());
    assert!(
        control
            .execute_sql(&format!("SELECT * FROM read_csv('{path}')"), None)
            .is_ok()
    );
    let req = |sql: &str| ParsedHttpRequest {
        method: "POST".into(),
        path: "/api/v1/jobs".into(),
        query: Default::default(),
        headers: Default::default(),
        body: serde_json::to_vec(&json!({"sql": sql})).unwrap(),
        keep_alive: false,
        http_11: true,
    };
    let allowed = test_request(req(&format!("SELECT * FROM read_csv('{path}')")), &control).await;
    assert_eq!(allowed.status, 200);
    for sql in [
        format!("ATTACH '{}' AS parent", dir.display()),
        "ATTACH 'http://localhost' AS outside".to_owned(),
    ] {
        assert_eq!(test_request(req(&sql), &control).await.status, 400);
    }
    let output = dir.join("out.csv");
    assert!(
        control
            .execute_sql(&format!("COPY (SELECT 1) TO '{}'", output.display()), None)
            .is_err()
    );
    assert!(!output.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn job_rejects_retired_workspace_sql_before_reservation() {
    let control = ControlPlane::new(Default::default());
    for sql in [
        "ATTACH 'example' AS a",
        "DETACH a",
        "CREATE SECRET s (TYPE bearer)",
        "DROP SECRET s",
        "SHOW SECRETS",
        "USE main",
        "SET nested=true",
    ] {
        let request = ParsedHttpRequest {
            method: "POST".into(),
            path: "/api/v1/jobs".into(),
            query: Default::default(),
            headers: Default::default(),
            body: serde_json::to_vec(&json!({"sql":sql})).unwrap(),
            keep_alive: false,
            http_11: true,
        };
        let response = test_request(request, &control).await;
        assert_eq!(response.status, 400, "{sql}");
    }
    assert!(control.jobs.store.list(None, 100).is_empty());
}

#[test]
fn header_and_body_share_the_shortest_request_timeout() {
    let req = ParsedHttpRequest {
        method: "POST".into(),

        path: String::new(),

        query: Default::default(),
        headers: HashMap::from([("x-goose-timeout-ms".into(), "7".into())]),
        body: vec![],
        keep_alive: false,
        http_11: true,
    };
    assert_eq!(request_timeout_ms(&req, Some(2500)), Some(7));
    assert_eq!(request_timeout_ms(&req, Some(2)), Some(2));
}

#[tokio::test]
async fn provisioning_plan_requires_an_active_pool_and_its_original_coordinator() {
    let control = ControlPlane::new(Default::default());
    let request = |id: Option<&str>| ParsedHttpRequest {
        method: "GET".into(),
        path: "/api/v1/autoscaler/plan".into(),
        query: Default::default(),
        headers: id
            .into_iter()
            .map(|value| ("x-goose-coordinator-id".into(), value.into()))
            .collect(),
        body: vec![],
        keep_alive: false,
        http_11: true,
    };
    assert_eq!(test_request(request(None), &control).await.status, 409);
    let pool = control
        .cluster
        .start_pool(
            crate::PoolConfig {
                min_workers: 1,
                max_workers: 2,
                ..Default::default()
            },
            "local".into(),
            Box::new(crate::ManualProvisioner),
        )
        .unwrap();
    assert_eq!(
        test_request(request(Some("other")), &control).await.status,
        409
    );
    let id = &control.jobs.coordinator_id;
    let response = test_request(request(Some(id)), &control).await;
    assert_eq!(response.status, 200);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&response.body).unwrap(),
        json!({"coordinator_id": id, "min_workers":1, "max_workers":2, "desired_workers":1, "workers":[]})
    );
    drop(pool);
    assert_eq!(test_request(request(Some(id)), &control).await.status, 409);
}

#[tokio::test]
async fn coordinator_affinity_is_checked_before_accessing_job_ids() {
    let control = ControlPlane::new(Default::default());
    for (method, path, body) in [
        ("GET", "/api/v1/jobs/1/results", vec![]),
        ("DELETE", "/api/v1/jobs/1", vec![]),
        (
            "POST",
            "/api/v1/jobs",
            br#"{"sql":"select * from prior","inputs":{"prior":1}}"#.to_vec(),
        ),
    ] {
        let req = ParsedHttpRequest {
            method: method.into(),
            path: path.into(),
            query: Default::default(),
            headers: HashMap::from([("x-goose-coordinator-id".into(), "other".into())]),
            body,
            keep_alive: false,
            http_11: true,
        };
        assert_eq!(test_request(req, &control).await.status, 409);
    }
}
