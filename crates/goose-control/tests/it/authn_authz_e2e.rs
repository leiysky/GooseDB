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

use std::sync::Arc;
use std::time::Duration;
use std::time::UNIX_EPOCH;

use goose_control::ControlPlane;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::http_request;
use goose_control::jobs::Authenticator;
use goose_io::auth::JwtClaimsPolicy;
use goose_io::auth::JwtVerifier;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;

async fn request(
    base: &str,
    method: &str,
    path: &str,
    token: &str,
    tenant: Option<&str>,
    body: Option<Value>,
) -> (u16, Value) {
    let auth = format!("Bearer {token}");
    let mut headers = vec![("Accept", "application/json")];
    if !token.is_empty() {
        headers.push(("Authorization", &auth));
    }
    if let Some(t) = tenant {
        headers.push(("X-Goose-Tenant", t));
    }
    let data = body.map(|b| b.to_string());
    let response = http_request(
        method,
        &format!("{base}{path}"),
        data.as_deref().map(str::as_bytes),
        &headers,
    )
    .await
    .unwrap();
    if response.status == 401 {
        assert_eq!(response.headers["www-authenticate"], "Bearer");
    }
    if response.status == 429 {
        assert_eq!(response.headers["retry-after"], "1");
        assert_eq!(
            serde_json::from_slice::<Value>(&response.body).unwrap()["error_code"],
            "quota_exceeded"
        );
    }
    if response.status >= 400 && !token.is_empty() {
        assert!(!String::from_utf8_lossy(&response.body).contains(token));
    }
    (
        response.status,
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}
fn control(auth: Authenticator) -> ControlPlane {
    let global = goose_ir::GlobalContext::isolated()
        .fixed_time(UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        .build();
    ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: 1,
        ..Default::default()
    })
    .with_global_context(global)
    .with_job_store(
        Arc::new(MemoryJobStore::new(100)),
        JobOptions {
            authenticator: Some(auth),
            ..Default::default()
        },
    )
    .unwrap()
}
fn policy() -> JwtClaimsPolicy {
    JwtClaimsPolicy {
        // The pre-signed test vectors carry this issuer and audience.
        issuer: "urn:goose:test".into(),
        audience: "goose".into(),
        tenant_claim: "tenant".into(),
    }
}

#[tokio::test]
async fn jobs_bind_scopes_ownership_cache_and_quota_at_the_http_boundary() {
    let mut table = StaticTokens::default();
    for (user, tenant) in [
        ("first", "blue"),
        ("second", "blue"),
        ("third", "green"),
        ("operator", "default"),
    ] {
        let mut p = Principal::operator();
        p.subject = user.into();
        p.tenant = tenant.into();
        if user != "operator" {
            p.scopes = ["query:read".to_string()].into();
        }
        table.add(user, p).unwrap();
    }
    let mut restricted = Principal::operator();
    restricted.subject = "first".into();
    restricted.tenant = "blue".into();
    restricted.scopes.clear();
    table.add("inactive-fixture", restricted.clone()).unwrap();
    restricted.scopes.insert("query:write".into());
    table.add("writer-fixture", restricted.clone()).unwrap();
    restricted.subject = "analyst".into();
    restricted.scopes.insert("query:read".into());
    table.add("analyst-fixture", restricted).unwrap();
    let plane = control(Authenticator::Static(table));
    let http_server = crate::common::TestHttpServer::start(plane).await;
    let base = http_server.url();
    for path in ["/", "/healthz", "/readyz"] {
        assert_eq!(request(&base, "GET", path, "", None, None).await.0, 200);
    }
    for path in ["/metrics", "/api/v1/jobs", "/api/v1/autoscaler/plan"] {
        for token in ["", "unknown"] {
            assert_eq!(request(&base, "GET", path, token, None, None).await.0, 401);
        }
    }
    for path in ["/metrics", "/api/v1/queries", "/api/v1/autoscaler/plan"] {
        assert_eq!(
            request(&base, "GET", path, "first", None, None).await.0,
            403
        );
    }
    let maintenance = "/api/v1/tables/missing/maintenance";
    for (method, token, status) in [
        ("GET", "first", 404),
        ("POST", "first", 403),
        ("GET", "writer-fixture", 403),
    ] {
        assert_eq!(
            request(&base, method, maintenance, token, None, None)
                .await
                .0,
            status
        );
    }
    let jobs = "/api/v1/jobs";
    for sql in [
        "SELECT 1; DROP TABLE IF EXISTS absent_fixture",
        "DROP TABLE IF EXISTS absent_fixture; SELECT 1",
    ] {
        assert_eq!(
            request(
                &base,
                "POST",
                jobs,
                "first",
                None,
                Some(json!({"sql": sql}))
            )
            .await
            .0,
            403
        );
    }
    let analyst_job = request(
        &base,
        "POST",
        jobs,
        "analyst-fixture",
        Some("blue"),
        Some(json!({"sql":"DROP TABLE IF EXISTS absent_fixture"})),
    )
    .await;
    assert_eq!(analyst_job.0, 200);
    assert_eq!(analyst_job.1["state"], "SUCCEEDED");
    assert_eq!(analyst_job.1["tenant_id"], "blue");
    assert_eq!(
        request(&base, "GET", "/metrics", "analyst-fixture", None, None)
            .await
            .0,
        403
    );
    let admin_job = request(
        &base,
        "POST",
        jobs,
        "operator",
        Some("green"),
        Some(json!({"sql":"SELECT 1"})),
    )
    .await;
    assert_eq!(admin_job.0, 200);
    assert_eq!(admin_job.1["tenant_id"], "green");
    let weight = http_request(
        "GET",
        &format!("{base}{jobs}"),
        None,
        &[
            ("Authorization", "Bearer first"),
            ("X-Goose-Tenant-Weight", "2"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(weight.status, 403);
    assert_eq!(
        request(
            &base,
            "POST",
            jobs,
            "first",
            None,
            Some(json!({"sql":"SELECT 1","workspace":{"settings":{"timezone":"UTC"}}}))
        )
        .await
        .0,
        403
    );
    let query = json!({"sql":"SELECT 19", "idempotency_key":"shared"});
    assert_eq!(
        request(
            &base,
            "POST",
            jobs,
            "first",
            Some("green"),
            Some(query.clone())
        )
        .await
        .0,
        403
    );
    let mut ids = Vec::new();
    for user in ["first", "second", "third"] {
        let (status, record) = request(&base, "POST", jobs, user, None, Some(query.clone())).await;
        assert_eq!(status, 200, "{record}");
        assert_eq!(record["owner_subject"], user);
        assert_eq!(
            record["tenant_id"],
            if user == "third" { "green" } else { "blue" }
        );
        let id = record["job_id"].as_u64().unwrap();
        assert!(!ids.contains(&id));
        ids.push(id);
        assert_eq!(
            request(&base, "POST", jobs, user, None, Some(query.clone()))
                .await
                .1["job_id"],
            id
        );
        assert_eq!(
            request(
                &base,
                "POST",
                jobs,
                user,
                None,
                Some(json!({"sql":"SELECT 19"}))
            )
            .await
            .0,
            200
        );
    }
    assert_eq!(
        request(&base, "GET", jobs, "second", None, None).await.1["total_count"],
        2
    );
    let owned = format!("{jobs}/{}", ids[0]);
    for (method, path) in [
        ("GET", jobs.to_owned()),
        ("GET", owned.clone()),
        ("GET", format!("{owned}/results")),
        ("GET", format!("{owned}/events")),
        ("DELETE", owned.clone()),
        ("POST", format!("{owned}/cancel")),
    ] {
        assert_eq!(
            request(&base, method, &path, "inactive-fixture", None, None)
                .await
                .0,
            403
        );
    }
    for sql in [
        "SELECT 1",
        "CREATE TABLE hidden_source AS SELECT (SELECT max(o_orderkey) FROM sample.tpch.orders) AS k",
        "CREATE TABLE copied AS SELECT * FROM sample.tpch.orders",
        "COPY (SELECT * FROM sample.tpch.orders) TO '/tmp/fixture-export.parquet'",
    ] {
        assert_eq!(
            request(
                &base,
                "POST",
                jobs,
                "writer-fixture",
                None,
                Some(json!({"sql":sql}))
            )
            .await
            .0,
            403,
            "{sql}"
        );
    }

    for (method, op) in [
        ("GET", ""),
        ("GET", "/events"),
        ("GET", "/results"),
        ("DELETE", ""),
        ("POST", "/cancel"),
    ] {
        assert_eq!(
            request(&base, method, &format!("{owned}{op}"), "second", None, None)
                .await
                .0,
            404
        );
    }
    assert_eq!(
        request(&base, "GET", &owned, "operator", None, None)
            .await
            .0,
        200
    );
    assert_eq!(
        request(&base, "GET", &owned, "operator", Some("green"), None)
            .await
            .0,
        404
    );
    for sql in [
        "DROP TABLE sample.tpch.orders",
        "EXPLAIN ANALYZE INSERT INTO sample.tpch.orders VALUES (1)",
        "CALL dbgen(0.01)",
        "OPTIMIZE TABLE sample.tpch.orders",
    ] {
        assert_eq!(
            request(&base, "POST", jobs, "first", None, Some(json!({"sql":sql})))
                .await
                .0,
            403,
            "{sql}"
        );
    }
    http_server.stop().await;
}

#[tokio::test]
async fn signed_hmac_claims_and_rotating_public_jwks() {
    let vectors: Value = serde_json::from_str(include_str!("auth_vectors.json")).unwrap();
    let tokens = &vectors["tokens"];
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}/keys", listener.local_addr().unwrap());
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = reads.clone();
    let keys = vectors["keys"].as_array().unwrap().clone();
    let jwks = tokio::spawn(async move {
        loop {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut request = tokio::io::BufReader::new(&mut tcp).lines();
            assert_eq!(
                request.next_line().await.unwrap().as_deref(),
                Some("GET /keys HTTP/1.1")
            );
            while let Some(header) = request.next_line().await.unwrap() {
                if header.is_empty() {
                    break;
                }
            }
            let idx = counter
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                .min(1);
            let body = json!({"keys":[keys[idx]]}).to_string();
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            tcp.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    for mode in ["HS256", "RS256"] {
        let verifier = if mode == "HS256" {
            JwtVerifier::hmac(policy(), &[23; 32]).unwrap()
        } else {
            JwtVerifier::oidc(policy(), &uri).unwrap()
        };
        let plane = control(Authenticator::Jwt(verifier));
        super::jobs_http::register_paced_source(&plane);
        let http_server = crate::common::TestHttpServer::start(plane).await;
        let base = http_server.url();
        let check = |key: &str| {
            request(
                &base,
                "GET",
                "/api/v1/jobs",
                tokens[key].as_str().unwrap(),
                None,
                None,
            )
        };
        assert_eq!(check(mode).await.0, 200);
        let signed = tokens[mode].as_str().unwrap();
        let (status, job) = request(
            &base,
            "POST",
            "/api/v1/jobs",
            signed,
            None,
            Some(json!({"sql":"SELECT n FROM paced","wait_ms":5000})),
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(job["owner_subject"], "federated");
        assert_eq!(job["tenant_id"], "acme");
        assert!(job["error"].as_str().unwrap().contains("max_scan_bytes"));
        assert_eq!(
            request(&base, "GET", "/metrics", signed, None, None)
                .await
                .0,
            403
        );
        assert_eq!(
            request(
                &base,
                "GET",
                "/api/v1/internal/worker/bootstrap",
                signed,
                None,
                None
            )
            .await
            .0,
            401
        );
        let (frame, tag) = signed.rsplit_once('.').unwrap();
        let tampered = format!(
            "{frame}.{}{}",
            if tag.starts_with('A') { "B" } else { "A" },
            &tag[1..]
        );
        for invalid in ["eyJhbGciOiJub25lIn0.e30.", &tampered] {
            assert_eq!(
                request(&base, "GET", "/api/v1/jobs", invalid, None, None)
                    .await
                    .0,
                401
            );
        }
        if mode == "HS256" {
            for name in ["expired", "early", "iss", "aud", "RS256"] {
                assert_eq!(check(name).await.0, 401);
            }
        } else {
            for name in ["HS256", "rsa_expired", "rsa_early", "rsa_iss", "rsa_aud"] {
                assert_eq!(check(name).await.0, 401);
            }
            for _ in 0..3 {
                assert_eq!(check("ES256").await.0, 401);
            }
            assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 1);
            tokio::time::sleep(Duration::from_millis(5100)).await;
            assert_eq!(check("ES256").await.0, 200);
            assert_eq!(check("RS256").await.0, 401);
            assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 2);
        }
        http_server.stop().await;
    }
    jwks.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn job_quotas_reach_execution_and_release_concurrency_on_cancel() {
    let mut tokens = StaticTokens::default();
    for name in ["slow", "peer", "scan", "deadline", "memory"] {
        let mut principal = Principal::operator();
        principal.subject = name.into();
        principal.tenant = "team".into();
        principal.scopes = ["query:read".to_owned()].into();
        match name {
            "scan" => principal.quota.max_scan_bytes = Some(1),
            "deadline" => principal.quota.max_timeout_ms = Some(1),
            "memory" => principal.quota.max_memory_bytes = Some(1),
            _ => principal.quota.max_concurrency = Some(1),
        }
        tokens.add(name, principal).unwrap();
    }
    let control = control(Authenticator::Static(tokens));
    super::jobs_http::register_paced_source(&control);
    let http_server = crate::common::TestHttpServer::start(control).await;
    let base = http_server.url();
    let jobs = "/api/v1/jobs";
    let body = json!({"sql":"SELECT n FROM paced","wait_ms":0,"idempotency_key":"slow"});
    let (status, record) = request(&base, "POST", jobs, "slow", None, Some(body.clone())).await;
    assert_eq!(status, 202);
    let id = record["job_id"].as_u64().unwrap();
    assert_eq!(
        request(&base, "POST", jobs, "slow", None, Some(body))
            .await
            .1["job_id"],
        id
    );
    assert_eq!(
        request(
            &base,
            "POST",
            jobs,
            "slow",
            None,
            Some(json!({"sql":"SELECT 1"}))
        )
        .await
        .0,
        429
    );
    assert_eq!(
        request(
            &base,
            "POST",
            jobs,
            "peer",
            None,
            Some(json!({"sql":"SELECT 1"}))
        )
        .await
        .0,
        200
    );
    assert_eq!(
        request(&base, "DELETE", &format!("{jobs}/{id}"), "slow", None, None)
            .await
            .0,
        200
    );
    let terminal = request(
        &base,
        "GET",
        &format!("{jobs}/{id}?wait_ms=5000"),
        "slow",
        None,
        None,
    )
    .await
    .1;
    assert_eq!(terminal["state"], "CANCELLED");
    assert_eq!(
        request(
            &base,
            "POST",
            jobs,
            "slow",
            None,
            Some(json!({"sql":"SELECT 1"}))
        )
        .await
        .0,
        200
    );
    for (token, sql, code) in [
        ("scan", "SELECT n FROM paced", None),
        ("deadline", "SELECT n FROM paced", Some("cancelled")),
        (
            "memory",
            "SELECT n FROM paced ORDER BY n",
            Some("memory_limit_exceeded"),
        ),
    ] {
        let (status,r)=request(&base,"POST",jobs,token,None,Some(json!({"sql":sql,"limits":{"memory_limit":100000000,"timeout_ms":60000,"max_scan_bytes":100000000},"wait_ms":5000}))).await;
        assert_eq!(status, 200);
        assert_eq!(r["state"], "FAILED", "{token} {r}");
        if let Some(expected) = code {
            assert_eq!(r["error_code"], expected, "{r}");
        } else {
            assert!(r["error"].as_str().unwrap().contains("max_scan_bytes"));
        }
    }
    http_server.stop().await;
}

/// The same signed identity that enters an HTTP job drives the coordinator's
/// catalog and STS exchanges. Only storage grants survive the worker encoding.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verified_oidc_delegates_catalog_and_storage_access() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_io::workspace::WorkspacePosture;
    use goose_io::workspace::WorkspaceSpec;
    use tokio::io::AsyncReadExt;

    let vectors: Value = serde_json::from_str(include_str!("auth_vectors.json")).unwrap();
    let jwt = vectors["tokens"]["RS256"].as_str().unwrap().to_owned();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let exchanges = Arc::new(AtomicUsize::new(0));
    let assumes = Arc::new(AtomicUsize::new(0));
    let (count_exchange, count_sts) = (exchanges.clone(), assumes.clone());
    let incoming = jwt.clone();
    let mock = tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = tokio::io::BufReader::new(socket);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let path = line.split_whitespace().nth(1).unwrap().to_owned();
            let mut headers = std::collections::BTreeMap::new();
            loop {
                line.clear();
                reader.read_line(&mut line).await.unwrap();
                if line.trim().is_empty() {
                    break;
                }
                let (k, v) = line.split_once(':').unwrap();
                headers.insert(k.to_ascii_lowercase(), v.trim().to_owned());
            }
            let size = headers
                .get("content-length")
                .map_or(0, |n| n.parse().unwrap());
            let mut body = vec![0; size];
            reader.read_exact(&mut body).await.unwrap();
            let form = std::str::from_utf8(&body).unwrap();
            let reply = match path.as_str() {
                "/keys" => json!({"keys": vectors["keys"]}).to_string(),
                "/exchange" => {
                    assert!(form.contains(
                        "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange"
                    ));
                    assert!(form.contains(&format!("subject_token={incoming}")));
                    assert!(form.contains("audience=catalog") && form.contains("scope=read"));
                    count_exchange.fetch_add(1, Ordering::SeqCst);
                    json!({"access_token":"catalog-fixture","token_type":"Bearer","expires_in":300})
                        .to_string()
                }
                "/wrong-token-type" => {
                    assert!(form.contains(&format!("subject_token={incoming}")));
                    json!({"access_token":"test-value","token_type":"Basic"}).to_string()
                }
                "/sts-error" | "/sts-expired" => {
                    assert!(form.contains("Action=AssumeRoleWithWebIdentity"));
                    assert!(form.contains(&format!("WebIdentityToken={incoming}")));
                    if path == "/sts-error" {
                        "<ErrorResponse><Error><Code>AccessDenied</Code></Error></ErrorResponse>"
                            .into()
                    } else {
                        "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>test</AccessKeyId><SecretAccessKey>test</SecretAccessKey><SessionToken>test</SessionToken><Expiration>2000-01-01T00:00:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>".into()
                    }
                }
                "/sts" => {
                    assert!(
                        form.contains("Action=AssumeRoleWithWebIdentity")
                            && form.contains("RoleSessionName=federated")
                    );
                    assert!(
                        form.contains(&format!("WebIdentityToken={incoming}"))
                            && form.contains("Policy=")
                    );
                    count_sts.fetch_add(1, Ordering::SeqCst);
                    "<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>fixture-key</AccessKeyId><SecretAccessKey>fixture-secret</SecretAccessKey><SessionToken>fixture-grant</SessionToken><Expiration>2023-11-14T22:19:00Z</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>".into()
                }
                "/v1/config" => "{}".into(),
                "/v1/namespaces/default/tables" => {
                    assert!(
                        headers
                            .get("authorization")
                            .is_some_and(|s| s.strip_prefix("Bearer ") == Some(incoming.as_str()))
                    );
                    json!({"identifiers":[{"name":"events","namespace":["default"]}]}).to_string()
                }
                "/v1/namespaces/default/tables/events" => {
                    assert!(
                        headers
                            .get("authorization")
                            .is_some_and(|s| s == "Bearer catalog-fixture")
                    );
                    assert_eq!(headers["x-iceberg-access-delegation"], "vended-credentials");
                    json!({"metadata-location":"s3://bucket/events/metadata/v1.json","metadata":{"location":"s3://bucket/events"},
                        "storage-credentials":[{"prefix":"s3://bucket","config":{"s3.access-key-id":"table-fixture","s3.secret-access-key":"storage-fixture"}}]}).to_string()
                }
                _ => panic!("Unexpected test request path"),
            };
            let status = if path == "/sts-error" {
                "403 Forbidden"
            } else {
                "200 OK"
            };
            let wire = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                reply.len(),
                reply
            );
            reader.get_mut().write_all(wire.as_bytes()).await.unwrap();
        }
    });
    let spec: WorkspaceSpec = serde_json::from_value(json!({"mounts":{
        "direct":{"kind":"iceberg_rest","uri":endpoint,"auth":{"mode":"passthrough"}},
        "exchanged":{"kind":"iceberg_rest","uri":endpoint,"auth":{"mode":"passthrough"},
            "token_exchange_uri":format!("{endpoint}/exchange"),"scope":"read","audience":"catalog"},
        "cloud":{"kind":"directory","uri":"s3://bucket/events","auth":{"mode":"oidc_sts"},
            "sts_endpoint":format!("{endpoint}/sts"),"role_arn":"arn:aws:iam::123456789012:role/reader",
            "session_policy":"{\"Version\":\"2012-10-17\"}"}
    }})).unwrap();
    let keys = format!("{endpoint}/keys");
    let plane = control(Authenticator::Jwt(
        JwtVerifier::oidc(policy(), &keys).unwrap(),
    ));
    plane.reload_workspace(None, Some(&spec)).unwrap();
    let global = plane.global_context().clone();
    let http_server = crate::common::TestHttpServer::start(plane).await;
    let base = http_server.url();
    let (status, job) = request(
        &base,
        "POST",
        "/api/v1/jobs",
        &jwt,
        None,
        Some(json!({
            "sql":"SHOW TABLES FROM direct.default","wait_ms":5000
        })),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(job["state"], "SUCCEEDED", "{}", job["error"]);
    assert!(!job.to_string().contains(&jwt));

    global
        .scope(async {
            let verifier = JwtVerifier::oidc(policy(), &keys).unwrap();
            let (_, identity) = verifier.verify_caller(&jwt).await.unwrap();
            assert!(!format!("{identity:?}").contains(&jwt));
            let mount = |name: &str| {
                spec.mounts[name]
                    .compile(name, WorkspacePosture::TrustedHost, &Default::default())
                    .unwrap()
            };
            let rest = mount("exchanged");
            let cloud = mount("cloud");
            for _ in 0..2 {
                let client = rest
                    .rest_client_for(&Default::default(), Some(&identity))
                    .unwrap();
                let (location, table) =
                    client.load_registration("default", "events").await.unwrap();
                let aws = cloud.delegated_storage(Some(&identity), &location).unwrap();
                for grant in [table, aws] {
                    let wire = grant.to_wire_entries();
                    assert_eq!(wire[0].0, "s3://bucket/events");
                    assert!(wire[0].2.is_some());
                    assert!(!serde_json::to_string(&wire).unwrap().contains(&jwt));
                    let worker =
                        goose_io::credentials::StorageCredentials::from_wire_entries(wire).unwrap();
                    assert!(worker.lookup_location_now(&location).unwrap().is_some());
                    assert!(worker.lookup_location_now("s3://bucket/other").is_err());
                }
            }
            assert_eq!(exchanges.load(Ordering::SeqCst), 1);
            assert_eq!(assumes.load(Ordering::SeqCst), 1);
            let mut invalid_exchange = spec.mounts["exchanged"].clone();
            invalid_exchange.options.insert(
                "token_exchange_uri".into(),
                json!(format!("{endpoint}/wrong-token-type")),
            );
            let invalid_exchange = invalid_exchange
                .compile(
                    "exchanged",
                    WorkspacePosture::TrustedHost,
                    &Default::default(),
                )
                .unwrap();
            let error = invalid_exchange
                .rest_client_for(&Default::default(), Some(&identity))
                .expect_err("invalid token type rejected");
            assert_eq!(error.code, goose_ir::ErrorCode::AuthRequired);
            for (path, message) in [
                ("sts-error", "Credential exchange rejected"),
                ("sts-expired", "Invalid or expired STS credentials"),
            ] {
                let mut cloud = spec.mounts["cloud"].clone();
                cloud
                    .options
                    .insert("sts_endpoint".into(), json!(format!("{endpoint}/{path}")));
                let cloud = cloud
                    .compile("cloud", WorkspacePosture::TrustedHost, &Default::default())
                    .unwrap();
                let error = cloud
                    .delegated_storage(Some(&identity), "s3://bucket/events/data")
                    .unwrap_err();
                assert_eq!(error.code, goose_ir::ErrorCode::AuthRequired);
                assert_eq!(error.message, message);
            }
            let mut second_role = spec.mounts["cloud"].clone();
            second_role.options.insert(
                "role_arn".into(),
                json!("arn:aws:iam::123456789012:role/SecondReader"),
            );
            let second = second_role
                .compile("cloud", WorkspacePosture::TrustedHost, &Default::default())
                .unwrap();
            second
                .delegated_storage(Some(&identity), "s3://bucket/events/data")
                .unwrap();
            assert_eq!(assumes.load(Ordering::SeqCst), 2);
            second_role
                .options
                .insert("session_policy".into(), json!("{\"Statement\":[]}"));
            second_role
                .compile("cloud", WorkspacePosture::TrustedHost, &Default::default())
                .unwrap()
                .delegated_storage(Some(&identity), "s3://bucket/events/data")
                .unwrap();
            assert_eq!(assumes.load(Ordering::SeqCst), 3);

            assert!(
                spec.mounts["cloud"]
                    .compile(
                        "cloud",
                        WorkspacePosture::RemoteUntrusted,
                        &Default::default()
                    )
                    .is_err()
            );
        })
        .await;
    http_server.stop().await;
    mock.abort();
}
