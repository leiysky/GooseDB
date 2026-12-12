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

//! Worker pool admission, warm routing, provisioning and local fallback.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::shutdown as async_shutdown;
use fastant::Instant;
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::DesiredPoolState;
use goose_control::JobRequest;
use goose_control::JobState;
use goose_control::ManualProvisioner;
use goose_control::PoolConfig;
use goose_control::RoutingMode;
use goose_control::WorkerLifecycleState;
use goose_control::WorkerProvisioner;
use goose_io::BoxFuture;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde_json::json;

use crate::common;
use crate::common::mock_s3::MockS3Server;
use crate::common::test_dir::TestDir;
use crate::parquet_fixture::rows_from_columns;

const BUCKET: &str = "elastic-bucket";
const AK: &str = "elastic-ak";
const SK: &str = "elastic-sk";

struct RecordingProvisioner {
    observed: Arc<Mutex<Vec<DesiredPoolState>>>,
}

impl WorkerProvisioner for RecordingProvisioner {
    fn name(&self) -> &'static str {
        "recording"
    }

    fn reconcile<'a>(
        &'a self,
        desired: &'a DesiredPoolState,
    ) -> BoxFuture<'a, exn::Result<(), ControlError>> {
        let observed = Arc::clone(&self.observed);
        let snap = desired.clone();
        Box::pin(async move {
            observed.lock().unwrap().push(snap);
            Ok(())
        })
    }
}

async fn start_paced_s3(
    state: Arc<MockS3Server>,
) -> (
    SocketAddr,
    async_shutdown::Shutdown,
    tokio::task::JoinHandle<()>,
) {
    common::mock_s3::start(state, BUCKET, None).await
}

fn s3_creds(endpoint: &str) -> StorageCredentials {
    StorageCredentials::from_properties(
        format!("s3://{BUCKET}"),
        HashMap::from([
            ("s3.access-key-id".into(), AK.into()),
            ("s3.secret-access-key".into(), SK.into()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.endpoint".into(), endpoint.to_owned()),
            ("s3.path-style-access".into(), "true".into()),
        ]),
    )
    .unwrap()
}

#[test]
fn cold_local_query_without_prewarm_never_requests_a_worker() {
    let control = ControlPlane::new(Default::default());
    let cfg = PoolConfig {
        prewarm_enabled: false,
        scale_out_threshold_bytes: 1024,
        cold_scale_out_threshold_bytes: 1 << 20,
        max_workers: 2,
        ..Default::default()
    };
    let sql = "SELECT SUM(x) FROM range(0, 10000) t(x)";
    assert_eq!(control.estimate_needed_workers(sql, &cfg).unwrap(), 0);
    let large = "SELECT SUM(x) FROM range(0, 1000000) t(x)";
    assert_eq!(control.estimate_needed_workers(large, &cfg).unwrap(), 1);
    let _pool = control
        .cluster
        .start_pool(cfg, "local".into(), Box::new(ManualProvisioner))
        .unwrap();
    assert_eq!(
        control.explain_sql(sql).unwrap().recommended_routing,
        RoutingMode::LocalScaleUp
    );
    assert_eq!(
        control.execute_sql(sql, None).unwrap().routing_mode,
        RoutingMode::LocalScaleUp
    );
    assert_eq!(control.cluster.autoscaler_metrics().desired_workers, 0);
}

#[test]
fn retained_inputs_use_a_worker_lease_under_a_local_scan_limit() {
    let control = ControlPlane::new(ControlPlaneConfig {
        num_threads: 4,
        ..Default::default()
    });
    let cfg = PoolConfig {
        max_local_scan_bytes: Some(1024),
        max_workers: 2,
        target_bytes_per_worker: 1024,
        provision_timeout_secs: 0,
        ..Default::default()
    };
    let _pool = control
        .cluster
        .start_pool(cfg, "local".into(), Box::new(ManualProvisioner))
        .unwrap();
    let small = control
        .jobs
        .execute(
            &control,
            "SELECT k FROM (VALUES (1), (1), (2), (CAST(NULL AS INT))) t(k)",
            None,
        )
        .unwrap();
    assert_eq!(small.routing_mode, RoutingMode::LocalScaleUp);
    let scan = "SELECT SUM(x) FROM range(0, 10000) t(x)";
    assert_eq!(
        control.explain_sql(scan).unwrap().recommended_routing,
        RoutingMode::DistributedCluster
    );
    assert_eq!(control.cluster.autoscaler_metrics().desired_workers, 0);
    let error = control.execute_sql(scan, None).unwrap_err();
    assert_eq!(error.code, ErrorCode::Transport);
    assert!(error.message.contains("Worker provisioning timed out"));

    let mut workers = [common::start_local_worker(1), common::start_local_worker(1)];
    for (i, worker) in workers.iter().enumerate() {
        control
            .register_worker(format!("w{i}"), worker.addr(), None, 1)
            .unwrap();
    }
    let run = |sql: &str| {
        let mut req = JobRequest::sql(sql);
        req.inputs.insert("prior".into(), small.query_id);
        let job = control.jobs.submit(control.clone(), req).unwrap();
        goose_io::io_runtime()
            .block_on(control.jobs.wait(job.job_id, Duration::from_secs(10)))
            .unwrap()
    };
    for (sql, expected) in [
        (
            "SELECT SUM(x) FROM range(0, 10000) t(x) JOIN prior p ON x % 100 = p.k",
            1_485_400,
        ),
        (
            "SELECT COUNT(*) FROM range(0, 10000) t(x) JOIN prior a ON x % 100 = a.k JOIN prior b ON a.k = b.k",
            500,
        ),
    ] {
        let record = run(sql);
        assert_eq!(record.state, JobState::Succeeded, "{:?}", record.error);
        assert_eq!(record.routing_mode, Some(RoutingMode::DistributedCluster));
        assert_eq!(
            record.progress.routing_reason.as_deref(),
            Some("warm_lease")
        );
        assert_eq!(record.needed_workers, 2);
        assert_eq!(
            control.jobs.page(&record, 0, 1).unwrap(),
            vec![vec![json!(expected)]]
        );
    }
    for worker in &mut workers {
        worker.stop();
    }
}

#[test]
fn disabled_workers_respect_local_scan_limit_but_allow_explain() {
    let control = ControlPlane::new(Default::default());
    let cfg = PoolConfig {
        max_workers: 0,
        max_local_scan_bytes: Some(1024),
        ..Default::default()
    };
    let _pool = control
        .cluster
        .start_pool(cfg, "local".into(), Box::new(ManualProvisioner))
        .unwrap();
    let sql = "SELECT SUM(x) FROM range(0, 10000) t(x)";
    control
        .execute_sql(&format!("EXPLAIN {sql}"), None)
        .unwrap();
    let err = control.execute_sql(sql, None).unwrap_err();
    assert_eq!(err.code, ErrorCode::QuotaExceeded);
    assert!(err.message.contains("max_local_scan"));
    control
        .execute_sql("SELECT SUM(x) FROM range(0, 128) t(x)", None)
        .unwrap();
}

#[test]
fn cancelling_cold_admission_releases_demand_and_records_wait() {
    let control = ControlPlane::new(Default::default());
    let cfg = PoolConfig {
        max_local_scan_bytes: Some(1024),
        ..Default::default()
    };
    let _pool = control
        .cluster
        .start_pool(cfg, "local".into(), Box::new(ManualProvisioner))
        .unwrap();
    let req = JobRequest::sql("SELECT SUM(x) FROM range(0, 10000) t(x)");
    let id = control.jobs.submit(control.clone(), req).unwrap().job_id;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let record = goose_io::io_runtime()
            .block_on(control.jobs.wait(id, Duration::from_millis(10)))
            .unwrap();
        if record.state == JobState::Provisioning && record.progress.provisioning_ms > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "{:?}", record.state);
    }
    assert_eq!(control.cluster.autoscaler_metrics().desired_workers, 1);
    let cancelled = control.jobs.cancel_job(id).unwrap();
    let record = goose_io::io_runtime()
        .block_on(control.jobs.wait(id, Duration::from_secs(5)))
        .unwrap();
    assert_eq!(record.state, JobState::Cancelled);
    assert_eq!(
        record.progress.pool_wait_ms,
        cancelled.progress.pool_wait_ms
    );
    assert!(record.progress.pool_wait_ms >= record.progress.provisioning_ms);
    assert!(record.progress.provisioning_ms > 0);
    assert_eq!(control.cluster.autoscaler_metrics().desired_workers, 0);
}

#[test]
fn warm_aware_dual_threshold_and_async_prewarm_e2e() {
    let dir = TestDir::new("warm_dual_threshold");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]);
    // ~8,000 rows (~60-120 KiB Parquet): between warm threshold (1 KiB) and cold threshold (64
    // MiB).
    let n = 8_000i64;
    let ids: Vec<_> = (0..n).map(ScalarValue::Int64).collect();
    let regions: Vec<_> = (0..n)
        .map(|i| {
            let r = match i % 4 {
                0 => "us",
                1 => "eu",
                2 => "ap",
                _ => "sa",
            };
            ScalarValue::Utf8(r.to_owned())
        })
        .collect();
    let amounts: Vec<_> = (0..n).map(|i| ScalarValue::Int64((i % 100) + 1)).collect();
    let batch = rows_from_columns(&schema, &[&ids, &regions, &amounts]);
    let pq_path = dir.join("sales.parquet");
    write_parquet_file(&pq_path, &schema, &[batch], 2000).unwrap();

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 1024,
        num_threads: 2,
        ..Default::default()
    });
    control
        .catalog
        .register_parquet("sales", vec![pq_path])
        .unwrap();

    let observed = Arc::new(Mutex::new(Vec::new()));
    let pool_cfg = PoolConfig {
        min_workers: 0,
        max_workers: 4,
        scale_out_threshold_bytes: 1024,
        cold_scale_out_threshold_bytes: 64 << 20,
        provision_timeout_secs: 60,
        ..Default::default()
    };
    let _pool_guard = control
        .cluster
        .start_pool(
            pool_cfg,
            "http://127.0.0.1:0".into(),
            Box::new(RecordingProvisioner {
                observed: Arc::clone(&observed),
            }),
        )
        .unwrap();

    let sql = "SELECT region, COUNT(*), SUM(amount) FROM sales GROUP BY region ORDER BY region";

    // 1. With 0 warm workers, medium scan (< 64 MiB cold threshold) runs immediately locally at 0ms
    //    wait AND emits async pre-warm demand (`desired_workers >= 1`).
    let t0 = Instant::now();
    let cold_resp = control.execute_sql(sql, Some(10)).unwrap();
    let cold_elapsed = t0.elapsed();
    assert_eq!(cold_resp.routing_mode, RoutingMode::LocalScaleUp);
    assert!(
        cold_elapsed < Duration::from_secs(2),
        "Medium cold query must not stall waiting for worker provisioning; took {cold_elapsed:?}"
    );
    assert!(
        control.cluster.autoscaler_metrics().desired_workers >= 1,
        "Cold medium query must record async pre-warm demand >= 1"
    );
    // Confirm the background reconciler actually pushed desired_workers >= 1 to the provisioner.
    let deadline = Instant::now() + Duration::from_secs(3);
    while !observed
        .lock()
        .unwrap()
        .iter()
        .any(|d| d.desired_workers >= 1)
    {
        assert!(
            Instant::now() < deadline,
            "Reconciler did not emit async pre-warm demand to provisioner"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    // 2. Once a warm worker registers, the exact same query routes via DistributedCluster!
    let mut worker = crate::common::start_local_worker(2);
    control
        .register_worker("warm-w1".into(), worker.addr(), None, 2)
        .unwrap();

    let warm_resp = control.execute_sql(sql, Some(10)).unwrap();
    assert_eq!(warm_resp.routing_mode, RoutingMode::DistributedCluster);
    assert_eq!(warm_resp.rows, cold_resp.rows);

    worker.stop();
}

#[test]
fn warm_scan_plans_and_runs_with_the_granted_worker_count() {
    let dir = TestDir::new("warm_scan_width");
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let values = (0..4096).map(ScalarValue::Int64).collect::<Vec<_>>();
    let batch = rows_from_columns(&schema, &[&values]);
    let mut workers = (0..4)
        .map(|_| common::start_local_worker(2))
        .collect::<Vec<_>>();
    let fixtures = [("small", 512usize), ("big", 1024)];
    for (table, batches) in fixtures {
        write_parquet_file(
            &dir.join(format!("{table}.parquet")),
            &schema,
            &vec![batch.clone(); batches],
            32_768,
        )
        .unwrap();
    }
    for local_threads in [4, 8] {
        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: true,
            num_threads: local_threads,
            scale_out_threshold_bytes: 8 << 20,
            ..Default::default()
        });
        let cfg = PoolConfig {
            max_workers: 4,
            scale_out_threshold_bytes: 8 << 20,
            ..Default::default()
        };
        let _pool = control
            .cluster
            .start_pool(cfg.clone(), "local".into(), Box::new(ManualProvisioner))
            .unwrap();
        for (id, worker) in workers.iter().enumerate() {
            control
                .register_worker(format!("w{id}"), worker.addr(), None, 2)
                .unwrap();
        }
        for (table, batches) in fixtures {
            control
                .catalog
                .register_parquet(table, vec![dir.join(format!("{table}.parquet"))])
                .unwrap();
            let sql = format!("SELECT SUM(v) FROM {table}");
            assert_eq!(control.estimate_needed_workers(&sql, &cfg).unwrap(), 1);
            let explain = control.explain_sql(&sql).unwrap();
            assert_eq!(explain.estimated_scan_bytes, (batches * 4096 * 8) as u64);
            // Each worker has two cores and receives at least 8 MiB of input.
            let width = batches / 256;
            let distribute = width * 2 >= local_threads;
            assert_eq!(
                explain.physical_plan.contains("ShuffleExchangeExec"),
                distribute
            );
            let result = control.execute_sql(&sql, Some(1)).unwrap();
            assert_eq!(
                result.rows,
                vec![vec![json!(4095_i64 * 4096 / 2 * batches as i64)]]
            );
            assert_eq!(result.routing_mode, explain.recommended_routing);
        }
    }
    for worker in &mut workers {
        worker.stop();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn slot_multiplexed_warm_pool_concurrent_queries_and_lifo_drain_e2e() {
    let dir = TestDir::new("slot_multiplex");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]);
    let batch = rows_from_columns(
        &schema,
        &[
            &(1..=100i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            &(1..=100i64)
                .map(|v| ScalarValue::Int64(v * 10))
                .collect::<Vec<_>>(),
        ],
    );
    let local_pq = dir.join("m.parquet");
    write_parquet_file(&local_pq, &schema, &[batch], 1024).unwrap();
    let mut s3_objects = HashMap::new();
    s3_objects.insert("mux/m.parquet".into(), std::fs::read(&local_pq).unwrap());

    // Delay each S3 GET by 200ms so all 4 concurrent queries genuinely overlap on the single
    // warm worker!
    let s3_state = Arc::new(MockS3Server::new(s3_objects));
    let (s3_addr, s3_shutdown, s3_handle) = start_paced_s3(Arc::clone(&s3_state)).await;
    let endpoint = format!("http://{s3_addr}");
    let creds = s3_creds(&endpoint);

    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 1,
        num_threads: 2,
        default_storage_credentials: creds.clone(),
        ..Default::default()
    });

    let ctrl_reg = control.clone();
    let uri = format!("s3://{BUCKET}/mux/m.parquet");
    tokio::task::spawn_blocking(move || {
        ctrl_reg
            .catalog
            .register_parquet_locations("mux_t", vec![uri], creds)
            .unwrap();
    })
    .await
    .unwrap();

    let _pool_guard = control
        .cluster
        .start_pool(
            PoolConfig {
                min_workers: 0,
                max_workers: 4,
                slots_per_worker: 4,
                idle_ttl_secs: 60,
                scale_out_threshold_bytes: 1,
                cold_scale_out_threshold_bytes: 1,
                target_bytes_per_worker: 256 << 20, // need = 1 worker per query
                provision_timeout_secs: 5,
                ..Default::default()
            },
            "http://127.0.0.1:0".into(),
            Box::new(ManualProvisioner),
        )
        .unwrap();

    let mut w1 = crate::common::start_local_worker(2);
    let ctrl_j = control.clone();
    let a1 = w1.addr();
    tokio::task::spawn_blocking(move || {
        ctrl_j.register_worker("w1".into(), a1, None, 2).unwrap();
    })
    .await
    .unwrap();

    // 1. Submit 4 concurrent queries (need = 1 each) sharing 1 warm worker (slots_per_worker = 4).
    s3_state.set_data_get_delay(Duration::from_millis(200));
    let barrier = Arc::new(Barrier::new(4));
    let max_desired_during_4 = Arc::new(AtomicUsize::new(0));
    let max_queued_during_4 = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let ctrl = control.clone();
        let b = Arc::clone(&barrier);
        let max_d = Arc::clone(&max_desired_during_4);
        let max_q = Arc::clone(&max_queued_during_4);
        handles.push(tokio::task::spawn_blocking(move || {
            b.wait();
            let resp = ctrl
                .execute_sql("SELECT COUNT(*), SUM(val) FROM mux_t", Some(10))
                .unwrap();
            let m = ctrl.cluster.autoscaler_metrics();
            max_d.fetch_max(m.desired_workers, Ordering::SeqCst);
            max_q.fetch_max(m.queued_jobs, Ordering::SeqCst);
            resp
        }));
    }
    for h in handles {
        let resp = h.await.unwrap();
        assert_eq!(resp.routing_mode, RoutingMode::DistributedCluster);
        assert_eq!(resp.rows, vec![vec![json!(100), json!(50500)]]);
    }
    assert_eq!(
        max_desired_during_4.load(Ordering::SeqCst),
        1,
        "4 concurrent queries on slots_per_worker=4 must share 1 warm worker"
    );
    assert_eq!(
        max_queued_during_4.load(Ordering::SeqCst),
        0,
        "4 concurrent queries on slots_per_worker=4 must experience 0 queuing"
    );

    // 2. Submit 5 concurrent queries while 1 warm worker is registered -> 5th query pushes
    //    `desired_workers` to 2 (`ceil(5 / 4) = 2`), and completes cleanly once a slot frees!
    s3_state.set_data_get_delay(Duration::from_millis(300));
    let barrier5 = Arc::new(Barrier::new(5));
    let saw_desired_2 = Arc::new(AtomicBool::new(false));
    let saw_bg = Arc::clone(&saw_desired_2);
    let ctrl_obs = control.clone();
    let stop_obs = Arc::new(AtomicBool::new(false));
    let stop_obs_bg = Arc::clone(&stop_obs);
    let observer = std::thread::spawn(move || {
        while !stop_obs_bg.load(Ordering::Acquire) {
            if ctrl_obs.cluster.autoscaler_metrics().desired_workers >= 2 {
                saw_bg.store(true, Ordering::SeqCst);
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    let mut handles5 = Vec::new();
    for _ in 0..5 {
        let ctrl = control.clone();
        let b = Arc::clone(&barrier5);
        handles5.push(tokio::task::spawn_blocking(move || {
            b.wait();
            ctrl.execute_sql("SELECT COUNT(*), SUM(val) FROM mux_t", Some(10))
                .unwrap()
        }));
    }
    for h in handles5 {
        let resp = h.await.unwrap();
        assert_eq!(resp.rows, vec![vec![json!(100), json!(50500)]]);
    }
    stop_obs.store(true, Ordering::Release);
    observer.join().unwrap();
    assert!(
        saw_desired_2.load(Ordering::SeqCst),
        "5 concurrent queries with slots_per_worker=4 must bump desired_workers to 2"
    );

    // 3. Verify LIFO idle drain order once all slots are released and idle_ttl_secs elapses.
    let lifo_control = ControlPlane::new(ControlPlaneConfig {
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 1,
        num_threads: 2,
        ..Default::default()
    });
    let [mut w_old, mut w_mid, mut w_new] =
        std::array::from_fn(|_| crate::common::start_local_worker(1));
    let (ao, am, an) = (w_old.addr(), w_mid.addr(), w_new.addr());
    let lc = lifo_control.clone();
    tokio::task::spawn_blocking(move || {
        lc.register_worker("w_old".into(), ao, None, 1).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        lc.register_worker("w_mid".into(), am, None, 1).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        lc.register_worker("w_new".into(), an, None, 1).unwrap();
    })
    .await
    .unwrap();

    let _lifo_guard = lifo_control
        .cluster
        .start_pool(
            PoolConfig {
                min_workers: 1,
                max_workers: 4,
                slots_per_worker: 4,
                idle_ttl_secs: 0,
                ..Default::default()
            },
            "http://127.0.0.1:0".into(),
            Box::new(ManualProvisioner),
        )
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let m = lifo_control.cluster.autoscaler_metrics();
        if m.drain_worker_ids == vec!["w_new".to_owned(), "w_mid".to_owned()] {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "Expected LIFO drain [w_new, w_mid], got {:?}",
            m.drain_worker_ids
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let workers = lifo_control.cluster.list_workers();
    let old_state = workers
        .iter()
        .find(|w| w.worker_id == "w_old")
        .unwrap()
        .state;
    assert_eq!(
        old_state,
        WorkerLifecycleState::Healthy,
        "Oldest cache-warm worker must stay Healthy under LIFO drain"
    );

    w1.stop();
    w_old.stop();
    w_mid.stop();
    w_new.stop();
    s3_shutdown.request_shutdown();
    let _ = s3_handle.await;
}

#[test]
fn fixed_ring_hash_join_provision_timeout_falls_back_locally_e2e() {
    let dir = TestDir::new("hash_join_timeout_fallback");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let mk = |ids: &[i64], vals: &[i64]| {
        rows_from_columns(
            &schema,
            &[
                &ids.iter()
                    .copied()
                    .map(ScalarValue::Int64)
                    .collect::<Vec<_>>(),
                &vals
                    .iter()
                    .copied()
                    .map(ScalarValue::Int64)
                    .collect::<Vec<_>>(),
            ],
        )
    };
    let left_pq = dir.join("left_t.parquet");
    let right_pq = dir.join("right_t.parquet");
    write_parquet_file(&left_pq, &schema, &[mk(&[1, 2, 3], &[10, 20, 30])], 1024).unwrap();
    write_parquet_file(
        &right_pq,
        &schema,
        &[mk(&[2, 3, 4], &[200, 300, 400])],
        1024,
    )
    .unwrap();

    // FULL OUTER JOIN always requires Partitioning::Hash on both sides (fixed-ring, non-elastic).
    let join_sql = "SELECT COALESCE(a.id, b.id) AS k, a.v AS lv, b.v AS rv \
                    FROM left_t a FULL OUTER JOIN right_t b ON a.id = b.id \
                    ORDER BY k";

    // 1. With `local_fallback_on_timeout = true`, timeout cleanly falls back to LocalScaleUp.
    let control_fb = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 1,
        num_threads: 2,
        ..Default::default()
    });
    control_fb
        .catalog
        .register_parquet("left_t", vec![left_pq.clone()])
        .unwrap();
    control_fb
        .catalog
        .register_parquet("right_t", vec![right_pq.clone()])
        .unwrap();
    let _g1 = control_fb
        .cluster
        .start_pool(
            PoolConfig {
                min_workers: 0,
                max_workers: 2,
                scale_out_threshold_bytes: 1,
                cold_scale_out_threshold_bytes: 1,
                target_bytes_per_worker: 1,
                provision_timeout_secs: 1,
                local_fallback_on_timeout: true,
                ..Default::default()
            },
            "http://127.0.0.1:0".into(),
            Box::new(ManualProvisioner),
        )
        .unwrap();

    // Verify the distributed physical plan indeed uses Hash shuffle on both sides.
    let explain = control_fb.explain_sql(join_sql).unwrap();
    assert!(
        explain.physical_plan.contains("ShuffleExchangeExec: Hash"),
        "Expected fixed-ring Hash shuffle in FULL OUTER JOIN physical plan:\n{}",
        explain.physical_plan
    );

    let t0 = Instant::now();
    let resp = control_fb.execute_sql(join_sql, Some(20)).unwrap();
    let waited = t0.elapsed();
    assert!(
        waited >= Duration::from_millis(900),
        "Fixed-ring plan must wait for provision_timeout_secs before falling back; waited {waited:?}"
    );
    assert_eq!(resp.routing_mode, RoutingMode::LocalScaleUp);
    assert_eq!(
        resp.rows,
        vec![
            vec![json!(1), json!(10), json!(null)],
            vec![json!(2), json!(20), json!(200)],
            vec![json!(3), json!(30), json!(300)],
            vec![json!(4), json!(null), json!(400)],
        ]
    );

    // 2. With `local_fallback_on_timeout = false`, timeout returns ErrorCode::Transport.
    let control_strict = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 1,
        num_threads: 2,
        ..Default::default()
    });
    control_strict
        .catalog
        .register_parquet("left_t", vec![left_pq])
        .unwrap();
    control_strict
        .catalog
        .register_parquet("right_t", vec![right_pq])
        .unwrap();
    let _g2 = control_strict
        .cluster
        .start_pool(
            PoolConfig {
                min_workers: 0,
                max_workers: 2,
                scale_out_threshold_bytes: 1,
                cold_scale_out_threshold_bytes: 1,
                target_bytes_per_worker: 1,
                provision_timeout_secs: 1,
                local_fallback_on_timeout: false,
                ..Default::default()
            },
            "http://127.0.0.1:0".into(),
            Box::new(ManualProvisioner),
        )
        .unwrap();

    let err = control_strict.execute_sql(join_sql, Some(20)).unwrap_err();
    assert_eq!(err.code, ErrorCode::Transport);
}
