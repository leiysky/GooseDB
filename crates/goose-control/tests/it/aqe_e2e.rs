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

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlanner;
use goose_io::ensure_wire_chunk_compression;
use goose_sql::sql_to_plan;
use goose_sql::SqlStatement;

use crate::common::test_dir::TestDir;
use crate::parquet_fixture::write_aqe_join_inputs;
use crate::worker_fixture::local_worker;

#[test]
fn aqe_elides_probe_exchange_and_repeated_queries_keep_the_same_plan() {
    ensure_wire_chunk_compression();
    let dir = TestDir::new("aqe");

    // 3a: Selective build side triggers runtime Dynamic Broadcast Join + probe-shuffle elision.
    let (probe_path, build_path) = write_aqe_join_inputs(dir.path());

    let worker_cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 2_048,
        morsel_size: 4_096,
        ..ExecutionConfig::default()
    };
    let [w1, w2, w3] = std::array::from_fn(|_| local_worker(worker_cfg.clone()));
    let addrs = vec![w1.addr(), w2.addr(), w3.addr()];

    let dist_cfg = ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: addrs.clone(),
        },
        broadcast_threshold_bytes: 0,
        aqe_enabled: true,
        aqe_broadcast_join_threshold_bytes: 16 * 1024 * 1024,
        pipeline_overlap_enabled: false,
        ..worker_cfg.clone()
    };
    let mut dist = SessionContext::with_config(dist_cfg.clone());
    dist.register_parquet("probe", vec![probe_path.clone()])
        .unwrap();
    dist.register_parquet("build", vec![build_path.clone()])
        .unwrap();

    let sql = "SELECT p.pid, p.k, b.bid, b.b_note FROM probe p JOIN build b ON p.k=b.k WHERE b.b_flag='HOT'";
    let SqlStatement::Query(logical) = sql_to_plan(sql, &dist).unwrap() else {
        panic!("expected query");
    };
    let opt = dist
        .optimizer()
        .optimize_with_stats(logical, Some(&dist))
        .unwrap();
    let dist_cat = dist.effective_catalog();
    let phys = PhysicalPlanner::new(&dist_cfg, &dist_cat)
        .plan(&opt)
        .unwrap();
    let (batches, prof) = dist.execute_physical(&phys).unwrap();
    assert_eq!(prof.exchange_profiles.len(), 1);
    let dto = goose_control::execution_profile_to_dto(&prof).unwrap();
    let shuffle = dto.shuffle.unwrap();
    let path = shuffle.critical_path.unwrap();
    assert_eq!(path["path"].as_array().unwrap().len(), 2);
    assert!(path["groups"]
        .as_array()
        .unwrap()
        .iter()
        .any(|g| g["operators"]
            .as_array()
            .unwrap()
            .iter()
            .any(|op| op == "Hash join")));
    assert!(!path.to_string().contains("probe"));
    assert!(path["span_ns"].as_u64().unwrap() <= prof.total_wall_ns);
    for saved in path["savings_ns"].as_object().unwrap().values() {
        assert!(saved.as_u64().unwrap() <= path["span_ns"].as_u64().unwrap());
    }
    assert!(!batches.is_empty());

    let cp = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        num_threads: 2,
        scale_out_threshold_bytes: 1,
        ..ControlPlaneConfig::default()
    });
    cp.catalog
        .register_parquet("probe", vec![probe_path.clone()])
        .unwrap();
    cp.catalog
        .register_parquet("build", vec![build_path.clone()])
        .unwrap();
    cp.register_worker("w1".into(), w1.addr(), None, 2).unwrap();
    cp.register_worker("w2".into(), w2.addr(), None, 2).unwrap();
    cp.register_worker("w3".into(), w3.addr(), None, 2).unwrap();
    let before = cp.explain_sql(sql).unwrap();
    let r1 = cp.execute_sql(sql, Some(10_000)).unwrap();
    let r2 = cp.execute_sql(sql, Some(10_000)).unwrap();
    assert_eq!(r1.total_rows, r2.total_rows);
    let after = cp.explain_sql(sql).unwrap();
    assert_eq!(before.optimized_plan, after.optimized_plan);
    assert_eq!(before.physical_plan, after.physical_plan);
}
