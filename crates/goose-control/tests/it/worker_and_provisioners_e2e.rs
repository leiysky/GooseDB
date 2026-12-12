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

//! TCP workers, distributed shuffle, diskless execution, and worker provisioning.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;

use asyncband::shutdown as async_shutdown;
use goose_control::BearerToken;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::DesiredPoolState;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::RoutingMode;
use goose_control::WebhookProvisioner;
use goose_control::WorkerProvisioner;
use goose_exec::ShuffleMode;
use goose_io::StreamingParquetWriter;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use crate::common;
use crate::common::mock_s3::MockS3Server;
use crate::common::sales::encode_sales_parquet;
use crate::parquet_fixture::rows_from_columns;

const BUCKET: &str = "worker-bucket";
const AK: &str = "reverse-ak";
const SK: &str = "reverse-sk";

fn s3_creds(endpoint: SocketAddr) -> StorageCredentials {
    let mut m = HashMap::new();
    m.insert("s3.endpoint".into(), format!("http://{endpoint}"));
    m.insert("s3.region".into(), "us-east-1".into());
    m.insert("s3.access-key-id".into(), AK.into());
    m.insert("s3.secret-access-key".into(), SK.into());
    m.insert("s3.path-style-access".into(), "true".into());
    StorageCredentials::from_properties(format!("s3://{BUCKET}"), m).unwrap()
}

fn encode_customers_parquet(ids: &[i64], tiers: &[&str]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tier", DataType::Utf8, false),
    ]));
    let id_scalars: Vec<ScalarValue> = ids.iter().copied().map(ScalarValue::Int64).collect();
    let tier_scalars: Vec<ScalarValue> = tiers
        .iter()
        .map(|s| ScalarValue::Utf8((*s).to_owned()))
        .collect();
    let batch = rows_from_columns(&schema, &[&id_scalars, &tier_scalars]);
    let mut w = StreamingParquetWriter::new_in_memory(&schema, 1024).unwrap();
    w.write_batch(&batch).unwrap();
    w.finish_to_bytes().unwrap()
}

fn snapshot_goose_temp_entries() -> BTreeSet<String> {
    let Ok(rd) = std::fs::read_dir(std::env::temp_dir()) else {
        return BTreeSet::new();
    };
    rd.flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|name| {
            name.starts_with("goose-remote-staging")
                || name.starts_with("goose-remote-compaction")
                || name.starts_with("goose-empty-")
                || name.starts_with("goose-results-")
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distributed_ctas_and_full_outer_join_use_object_store_shuffle() {
    // 1. Seed mock S3 with multi-file Parquet datasets (no local files!).
    let mut initial_objects = HashMap::new();
    // Sales keys: 1..=6 (keys 1..=4 overlap with customers; 5,6 are left-only)
    initial_objects.insert(
        "datasets/sales/part_0.parquet".into(),
        encode_sales_parquet(&[1, 2, 3], &[100, 200, 300]),
    );
    initial_objects.insert(
        "datasets/sales/part_1.parquet".into(),
        encode_sales_parquet(&[4, 5, 6], &[400, 500, 600]),
    );
    // Customer keys: 1..=4 + 7,8 (7,8 are right-only)
    initial_objects.insert(
        "datasets/customers/part_0.parquet".into(),
        encode_customers_parquet(&[1, 2, 7], &["gold", "silver", "bronze"]),
    );
    initial_objects.insert(
        "datasets/customers/part_1.parquet".into(),
        encode_customers_parquet(&[3, 4, 8], &["gold", "platinum", "silver"]),
    );

    let s3_state = Arc::new(MockS3Server::new(initial_objects));
    let (s3_addr, s3_shutdown, s3_handle) =
        common::mock_s3::start(Arc::clone(&s3_state), BUCKET, None).await;
    let creds = s3_creds(s3_addr);

    let token_str = "test-cluster-token";
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        max_history: 64,
        warehouse_dir: None,
        warehouse_location: Some(format!("s3://{BUCKET}/warehouse")),
        default_storage_credentials: creds.clone(),
        memory_limit_bytes: None,
        shuffle_mode: ShuffleMode::ObjectStore,
        shuffle_uri: Some(format!("s3://{BUCKET}/_goose_shuffle")),
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(64)),
        JobOptions {
            cluster_auth: Some(BearerToken::new(token_str.into()).unwrap()),
            ..Default::default()
        },
    )
    .unwrap();
    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let http_addr = http_server.addr;

    // 3. Verify `/healthz` bypasses auth for L4/L7 probes while `/api/v1/internal/worker/bootstrap`
    //    enforces bearer authentication.
    let bootstrap = format!("http://{http_addr}/api/v1/internal/worker/bootstrap");
    assert_eq!(
        goose_control::http_request("GET", &format!("http://{http_addr}/healthz"), None, &[])
            .await
            .unwrap()
            .status,
        200
    );
    assert_eq!(
        goose_control::http_request("GET", &bootstrap, None, &[])
            .await
            .unwrap()
            .status,
        401
    );
    let response = goose_control::http_request(
        "GET",
        &bootstrap,
        None,
        &[("Authorization", &format!("Bearer {token_str}"))],
    )
    .await
    .unwrap();
    assert_eq!(response.status, 200);
    let _w1 = common::registered_worker(&control, "worker-1", Some(token_str));
    let _w2 = common::registered_worker(&control, "worker-2", Some(token_str));

    // Register S3 tables on coordinator only (workers remain catalog-free!).
    control
        .catalog
        .register_parquet_locations(
            "sales",
            vec![
                format!("s3://{BUCKET}/datasets/sales/part_0.parquet"),
                format!("s3://{BUCKET}/datasets/sales/part_1.parquet"),
            ],
            creds.clone(),
        )
        .unwrap();
    control
        .catalog
        .register_parquet_locations(
            "customers",
            vec![
                format!("s3://{BUCKET}/datasets/customers/part_0.parquet"),
                format!("s3://{BUCKET}/datasets/customers/part_1.parquet"),
            ],
            creds.clone(),
        )
        .unwrap();

    // 6a. Elastic scan + GROUP BY + ORDER BY across workers.
    let agg_ctrl = control.clone();
    let agg_res = tokio::task::spawn_blocking(move || {
        agg_ctrl.execute_sql(
            "SELECT id % 2 AS parity, COUNT(*) AS cnt, SUM(amount) AS total \
             FROM sales GROUP BY id % 2 ORDER BY parity",
            Some(100),
        )
    })
    .await
    .unwrap()
    .expect("distributed aggregate over TCP workers");
    assert_eq!(agg_res.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(
        agg_res.rows,
        vec![
            vec![json!(0), json!(3), json!(1200)],
            vec![json!(1), json!(3), json!(900)],
        ]
    );

    // 6b. Remote S3 Iceberg CTAS across workers.
    let ctas_ctrl = control.clone();
    let ctas_res = tokio::task::spawn_blocking(move || {
        ctas_ctrl.execute_sql(
            "CREATE TABLE rev_ctas USING ICEBERG AS \
             SELECT id, amount * 2 AS doubled FROM sales WHERE amount >= 200",
            Some(100),
        )
    })
    .await
    .unwrap()
    .expect("distributed remote S3 Iceberg CTAS over TCP workers");
    assert_eq!(ctas_res.routing_mode, RoutingMode::DistributedCluster);
    assert!(
        !s3_state.keys_with_prefix("warehouse/rev_ctas/").is_empty(),
        "remote S3 Iceberg CTAS must write files under warehouse/rev_ctas/"
    );
    let readback_ctrl = control.clone();
    let readback = tokio::task::spawn_blocking(move || {
        readback_ctrl.execute_sql("SELECT id, doubled FROM rev_ctas ORDER BY id", Some(100))
    })
    .await
    .unwrap()
    .expect("query back S3 Iceberg CTAS table");
    assert_eq!(
        readback.rows,
        vec![
            vec![json!(2), json!(400)],
            vec![json!(3), json!(600)],
            vec![json!(4), json!(800)],
            vec![json!(5), json!(1000)],
            vec![json!(6), json!(1200)],
        ]
    );

    // 6c. Multi-stage FULL OUTER JOIN over 2 workers using ObjectStore S3 shuffle
    //     + assert RAII cleanup leaves ZERO objects under `_goose_shuffle/`.
    let full_outer_sql = "\
        SELECT COALESCE(s.id, c.id) AS k, s.amount, c.tier \
        FROM sales s \
        FULL OUTER JOIN customers c ON s.id = c.id \
        ORDER BY k";
    let expected_join_rows = vec![
        vec![json!(1), json!(100), json!("gold")],
        vec![json!(2), json!(200), json!("silver")],
        vec![json!(3), json!(300), json!("gold")],
        vec![json!(4), json!(400), json!("platinum")],
        vec![json!(5), json!(500), Value::Null],
        vec![json!(6), json!(600), Value::Null],
        vec![json!(7), Value::Null, json!("bronze")],
        vec![json!(8), Value::Null, json!("silver")],
    ];

    s3_state.clear_counts();
    let join_ctrl = control.clone();
    let join_res =
        tokio::task::spawn_blocking(move || join_ctrl.execute_sql(full_outer_sql, Some(100)))
            .await
            .unwrap()
            .expect("distributed FULL OUTER JOIN via ObjectStore S3 shuffle");
    assert_eq!(join_res.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(join_res.rows, expected_join_rows);
    let shuffle_puts = s3_state.count_puts_with_prefix("_goose_shuffle/job_");
    assert!(
        shuffle_puts > 0,
        "expected ObjectStore shuffle PUTs under _goose_shuffle/job_, observed {shuffle_puts}"
    );
    let remaining_shuffle = s3_state.keys_with_prefix("_goose_shuffle/");
    assert!(
        remaining_shuffle.is_empty(),
        "RAII ShuffleJobCleanupGuard must remove all shuffle objects after query, left: {remaining_shuffle:?}"
    );

    http_server.stop().await;
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_local_disk_read_only_root_remote_ctas_compact_and_async_spill_e2e() {
    let before_tmp = snapshot_goose_temp_entries();

    let mut initial_objects = HashMap::new();
    initial_objects.insert(
        "ro/input/p0.parquet".into(),
        encode_sales_parquet(&[1, 2, 3, 4], &[10, 20, 30, 40]),
    );
    initial_objects.insert(
        "ro/input/p1.parquet".into(),
        encode_sales_parquet(&[5, 6, 7, 8], &[50, 60, 70, 80]),
    );
    let s3_state = Arc::new(MockS3Server::new(initial_objects));
    let (s3_addr, s3_shutdown, s3_handle) =
        common::mock_s3::start(Arc::clone(&s3_state), BUCKET, None).await;
    let creds = s3_creds(s3_addr);

    // Zero local disk paths configured: scratch_dir = None, warehouse_dir = None,
    // small max_inline_result_bytes = 64 to force spill to `memory://job_<id>.parquet`.
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        scale_out_threshold_bytes: 0,
        num_threads: 2,
        max_history: 32,
        warehouse_dir: None,
        warehouse_location: Some(format!("s3://{BUCKET}/ro-warehouse")),
        default_storage_credentials: creds.clone(),
        memory_limit_bytes: None,
        shuffle_mode: ShuffleMode::Auto,
        shuffle_uri: None,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(32)),
        JobOptions {
            scratch_dir: None,
            max_inline_result_bytes: 64,
            ..Default::default()
        },
    )
    .unwrap();
    let http_server = crate::common::TestHttpServer::start(control.clone()).await;
    let http_addr = http_server.addr;

    let mut w1 = common::registered_worker(&control, "ro-w1", None);
    let mut w2 = common::registered_worker(&control, "ro-w2", None);

    control
        .catalog
        .register_parquet_locations(
            "ro_input",
            vec![
                format!("s3://{BUCKET}/ro/input/p0.parquet"),
                format!("s3://{BUCKET}/ro/input/p1.parquet"),
            ],
            creds.clone(),
        )
        .unwrap();

    // 1. Remote S3 Iceberg CTAS + second INSERT to create multiple small data files.
    let c1 = control.clone();
    tokio::task::spawn_blocking(move || {
        c1.execute_sql(
            "CREATE TABLE ro_lake USING ICEBERG AS SELECT id, amount FROM ro_input WHERE id <= 4",
            None,
        )
    })
    .await
    .unwrap()
    .expect("remote CTAS in zero-disk mode");

    let c2 = control.clone();
    tokio::task::spawn_blocking(move || {
        c2.execute_sql(
            "INSERT INTO ro_lake SELECT id, amount FROM ro_input WHERE id > 4",
            None,
        )
    })
    .await
    .unwrap()
    .expect("remote INSERT in zero-disk mode");

    // 2. Remote S3 Iceberg COMPACT (distributed across workers, 100% in-memory).
    let c3 = control.clone();
    let compact_report = tokio::task::spawn_blocking(move || {
        c3.execute_sql(
            "OPTIMIZE TABLE ro_lake (MIN_FILE_SIZE_MB 1, TARGET_FILE_SIZE_MB 4)",
            Some(1),
        )
    })
    .await
    .unwrap()
    .expect("remote Iceberg compaction in zero-disk mode");
    assert_eq!(
        compact_report.routing_mode,
        goose_control::RoutingMode::DistributedCluster
    );
    assert!(compact_report.rows[0][2].as_u64().unwrap() >= 2);
    assert!(
        compact_report.rows[0][3].as_u64().unwrap() < compact_report.rows[0][2].as_u64().unwrap()
    );

    // 3. Async `POST /api/v1/jobs` with `result_mode: "spill_parquet"` spills to `memory://job_*`
    //    and paginates cleanly over HTTP with zero local disk touches.
    let response = goose_control::http_post_json(
        &format!("http://{http_addr}/api/v1/jobs"),
        &json!({
                "sql": "SELECT id, amount FROM ro_lake ORDER BY id",
                "result_mode": "spill_parquet",
                "wait_ms": 5000
        }),
    )
    .await
    .unwrap();
    let job_resp: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(job_resp["state"], "SUCCEEDED", "job resp: {job_resp}");
    let result_uri = job_resp["result_uri"]
        .as_str()
        .expect("result_uri must be present on spilled job");
    assert!(
        result_uri.starts_with("memory://job_"),
        "zero-disk spill must use memory://job_<id>.parquet, got {result_uri}"
    );
    let job_id = job_resp["job_id"].as_u64().unwrap();
    assert_eq!(job_resp["total_rows"].as_u64(), Some(8));
    assert!(job_resp.get("rows").is_none());
    let url = format!("http://{http_addr}/api/v1/jobs/{job_id}/results?chunk=0&limit=3");
    let response =
        goose_control::http_request("GET", &url, None, &[("Accept", "application/json")])
            .await
            .unwrap();
    let preview: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(preview["rows"], json!([[1, 10], [2, 20], [3, 30]]));
    let rows =
        crate::common::job_rows(&format!("http://{http_addr}/api/v1/jobs"), job_id, &[]).await;
    assert_eq!(rows.as_array().unwrap().len(), 8);
    assert_eq!(rows[7], json!([8, 80]));

    // 4. Verify ZERO staging/compaction/result files were created in std::env::temp_dir().
    let after_tmp = snapshot_goose_temp_entries();
    let created_tmp: Vec<_> = after_tmp.difference(&before_tmp).cloned().collect();
    assert!(
        created_tmp.is_empty(),
        "zero-local-disk mode must not create any staging/compaction/results files in temp_dir, found: {created_tmp:?}"
    );

    w1.stop();
    w2.stop();
    http_server.stop().await;
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}
#[derive(Debug, Clone)]
struct CapturedHttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Value,
}

async fn start_capture_http_server(
    captured: Arc<Mutex<Vec<CapturedHttpRequest>>>,
) -> (
    SocketAddr,
    async_shutdown::Shutdown,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown, guard) = async_shutdown::new();
    let rx = guard.watch();

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = rx.shutdown_requested() => break,
                Ok((mut sock, _)) = listener.accept() => {
                    let cap = Arc::clone(&captured);
                    tokio::spawn(async move {
                        let mut buf = Vec::with_capacity(4096);
                        let mut tmp = [0u8; 4096];
                        let header_end = loop {
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                break pos;
                            }
                            match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        };
                        let hdr = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                        let mut lines = hdr.split("\r\n");
                        let req_line = lines.next().unwrap_or("");
                        let mut parts = req_line.split_whitespace();
                        let method = parts.next().unwrap_or("").to_owned();
                        let path = parts.next().unwrap_or("/").to_owned();
                        let mut headers = HashMap::new();
                        for line in lines {
                            if let Some((k, v)) = line.split_once(':') {
                                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
                            }
                        }
                        let len = headers
                            .get("content-length")
                            .and_then(|v| v.parse::<usize>().ok())
                            .unwrap_or(0);
                        let body_start = header_end + 4;
                        while buf.len() < body_start + len {
                            match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        }
                        let body: Value = serde_json::from_slice(&buf[body_start..body_start + len])
                            .unwrap_or(Value::Null);
                        cap.lock().unwrap().push(CapturedHttpRequest {
                            method,
                            path,
                            headers,
                            body,
                        });
                        let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
                        let _ = sock.write_all(resp.as_bytes()).await;
                    });
                }
            }
        }
    });
    (addr, shutdown, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_and_authenticated_webhook_provisioners() {
    let desired = DesiredPoolState {
        desired_workers: 2,
        min_workers: 0,
        max_workers: 8,
        drain_worker_ids: vec!["goose-worker-7c9f-abc".into()],
        coordinator_http_url: "http://goose-coordinator:8080".into(),
        shuffle_uri: Some("s3://worker-bucket/_goose_shuffle".into()),
    };

    goose_control::ManualProvisioner
        .reconcile(&desired)
        .await
        .unwrap();
    let wh_reqs = Arc::new(Mutex::new(Vec::new()));
    let (wh_addr, wh_shutdown, wh_handle) = start_capture_http_server(Arc::clone(&wh_reqs)).await;
    let webhook = WebhookProvisioner::with_token(
        format!("http://{wh_addr}/reconcile"),
        Some("webhook-secret-42".into()),
    );
    assert_eq!(webhook.name(), "webhook");
    webhook
        .reconcile(&desired)
        .await
        .expect("webhook reconcile");

    let wh_recorded = wh_reqs.lock().unwrap().clone();
    assert_eq!(wh_recorded.len(), 1);
    assert_eq!(wh_recorded[0].method, "POST");
    assert_eq!(wh_recorded[0].path, "/reconcile");
    assert_eq!(
        wh_recorded[0]
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("Bearer webhook-secret-42")
    );
    assert_eq!(wh_recorded[0].body["desired_workers"], json!(2));
    assert_eq!(
        wh_recorded[0].body["drain_worker_ids"],
        json!(["goose-worker-7c9f-abc"])
    );
    assert_eq!(
        wh_recorded[0].body["coordinator_http_url"],
        json!("http://goose-coordinator:8080")
    );
    assert_eq!(
        wh_recorded[0].body["shuffle_uri"],
        json!("s3://worker-bucket/_goose_shuffle")
    );

    wh_shutdown.request_shutdown();
    let _ = wh_handle.await;
}
