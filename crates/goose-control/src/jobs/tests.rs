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

use serde_json::json;

use super::*;

#[test]
fn retained_input_stage_budget_counts_aliases_and_keeps_spill_local() {
    let c = ControlPlane::new(Default::default());
    let id = c.jobs.execute(&c, "SELECT 17 AS k", None).unwrap().query_id;
    let record = c.jobs.store.get(id).unwrap();
    let source = |budget: &mut usize| {
        c.jobs
            .results
            .open(&record)
            .unwrap()
            .into_table_source("prior".into(), budget)
    };
    let mut budget = 1 << 20;
    let first = source(&mut budget);
    assert!(first.supports_distributed_scan());
    let charge = (1 << 20) - budget;
    assert!(charge >= first.encode_stage_source(&[]).unwrap().unwrap().len());
    let mut budget = charge;
    assert!(source(&mut budget).supports_distributed_scan());
    assert_eq!(budget, 0);
    assert!(!source(&mut budget).supports_distributed_scan());

    let disk = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(4)),
            JobOptions {
                max_inline_result_bytes: 0,
                ..Default::default()
            },
        )
        .unwrap();
    let id = disk
        .jobs
        .execute(&disk, "SELECT 17 AS k", None)
        .unwrap()
        .query_id;
    let record = disk.jobs.store.get(id).unwrap();
    assert!(record.result_uri.is_some());
    let mut unlimited = usize::MAX;
    let source = disk
        .jobs
        .results
        .open(&record)
        .unwrap()
        .into_table_source("prior".into(), &mut unlimited);
    assert!(!source.supports_distributed_scan());
}

#[test]
fn history_and_catalog_display_redact_embedded_credentials() {
    let raw = "https://user:sample-password@example.test/objects/secret.parquet?view=sample-value";
    let history = JobRecord::new(1, &JobRequest::sql(format!("SELECT * FROM '{raw}'"))).sql;
    assert!(history.contains("secret.parquet"));
    assert!(!history.contains("sample-password"));
    assert!(!history.contains("sample-value"));
    let control = ControlPlane::new(Default::default());
    let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
        "n",
        goose_ir::DataType::Int64,
        false,
    )]);
    control.catalog.register_memory("display", schema, vec![]);
    let mut record = control.catalog.get_table("display").unwrap();
    record.paths = vec![raw.to_owned()];
    record.location = raw.to_owned();
    let json = serde_json::to_value(&record).unwrap();
    assert_eq!(
        json["location"],
        "https://example.test/objects/secret.parquet"
    );
    assert_eq!(json["paths"][0], json["location"]);
    assert!(!format!("{record:?}").contains("sample-value"));
    assert_eq!(record.location, raw);
}

#[test]
fn failed_jobs_publish_the_original_error_code() {
    let control = ControlPlane::new(Default::default());
    let mut request = JobRequest::sql("SELECT CAST('invalid' AS INT)");
    request.idempotency_key = Some("typed-failure-fixture".into());
    let (record, new) = control
        .jobs
        .reserve(&control, &request, |_| Ok(()))
        .unwrap();
    assert!(new.is_some());
    control
        .jobs
        .run(&control, record.job_id, request.clone(), None, true)
        .unwrap_err();
    let record = control.jobs.store.get(record.job_id).unwrap();
    assert_eq!(record.state, JobState::Failed);
    assert_eq!(record.error_code.as_deref(), Some("type_mismatch"));
    let replay = control.jobs.submit(control.clone(), request).unwrap();
    assert_eq!(replay.job_id, record.job_id);
    assert_eq!(replay.error_code, record.error_code);
}

#[test]
fn failed_job_locations_refer_to_the_original_parameterized_script() {
    let control = ControlPlane::new(Default::default());
    let sql = "SELECT :long;\n SELECT CASE WHEN TRUE THEN 1 ELSE :bad END";
    let mut request = JobRequest::sql(sql);
    request
        .params
        .insert("long".into(), json!("a much longer literal 雪"));
    request.params.insert("bad".into(), json!("wrong type 错"));
    let (record, _reservation) = control
        .jobs
        .reserve(&control, &request, |_| Ok(()))
        .unwrap();
    control
        .jobs
        .run(&control, record.job_id, request, None, false)
        .unwrap_err();
    let site = control
        .jobs
        .store
        .get(record.job_id)
        .unwrap()
        .sql_location
        .unwrap();
    assert_eq!(&sql[site.primary], ":bad");
    assert_eq!(&sql[site.related.unwrap()], "1");
}

#[test]
fn binds_only_parameter_tokens_and_keeps_strings_as_one_value() {
    let c = ControlPlane::new(Default::default());
    let params = BTreeMap::from([
        ("s".into(), json!("O'Brien; :other -- notes")),
        ("n".into(), json!(-17)),
        ("ok".into(), json!(true)),
        ("z".into(), Value::Null),
    ]);
    let sql = "SELECT 'Qué $s' AS \"col:s\", $s AS name,\n :n AS num, :ok AS ok, :z AS z /* :s */ -- $n\n";
    let bound = bind_params(sql, &params).unwrap();
    assert!(bound.contains("'Qué $s' AS \"col:s\""));
    assert!(bound.contains("/* :s */ -- $n"));
    let q = c.execute_sql(&bound, Some(2)).unwrap();
    assert_eq!(
        q.rows,
        vec![vec![
            json!("Qué $s"),
            params["s"].clone(),
            json!(-17),
            json!(true),
            Value::Null
        ]]
    );
    for word in [
        "'",
        "''",
        "a\\b",
        "line\nend",
        "read /* notes */:χ",
        "😀",
        "",
    ] {
        let bound = bind_params("SELECT :x", &BTreeMap::from([("x".into(), json!(word))])).unwrap();
        assert_eq!(c.execute_sql(&bound, Some(1)).unwrap().rows[0][0], word);
    }
    assert!(bind_params("select $missing", &params).is_err());
    assert!(bind_params("select :x", &BTreeMap::from([("x".into(), json!([1]))])).is_err());
}

#[test]
fn cancelling_queued_or_provisioning_work_prevents_execution() {
    let c = ControlPlane::new(Default::default());
    for state in [JobState::Queued, JobState::Provisioning] {
        let req = JobRequest::sql("select 1");
        let (mut j, new) = c.jobs.reserve(&c, &req, |_| Ok(())).unwrap();
        assert!(new.is_some());
        j.state = state;
        c.jobs.store.update(&j).unwrap();
        assert_eq!(
            c.jobs.cancel_job(j.job_id).unwrap().state,
            JobState::Cancelled
        );
        assert_eq!(
            c.jobs
                .run(&c, j.job_id, req, None, true)
                .unwrap_err()
                .message,
            CANCELLED
        );
        assert!(c.history.list(1).is_empty());
        assert_eq!(
            c.jobs.cancel_job(j.job_id).unwrap().state,
            JobState::Cancelled
        );
    }
}

#[test]
fn inline_lru_and_spill_page_boundaries() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    let probe = ControlPlane::new(Default::default());
    let response = probe
        .jobs
        .execute(&probe, "select 'aaaaaaaaaa'", None)
        .unwrap();
    let batch_bytes: usize = response
        .batches
        .iter()
        .map(RowVector::approx_memory_bytes)
        .sum();
    let opts = JobOptions {
        max_inline_result_bytes: batch_bytes,
        max_cached_result_bytes: 2 * batch_bytes,
        ..Default::default()
    };
    let c = ControlPlane::new(Default::default())
        .with_job_store(Arc::new(MemoryJobStore::new(20)), opts)
        .unwrap();
    let execute = |sql| c.jobs.execute(&c, sql, None).unwrap().query_id;
    let first = execute("select 'aaaaaaaaaa'");
    let second = execute("select 'bbbbbbbbbb'");
    let r = c.jobs.store.get(first).unwrap();
    assert_eq!(c.jobs.page(&r, 0, 1).unwrap()[0][0], "aaaaaaaaaa");
    execute("select 'cccccccccc'");
    assert!(
        c.jobs
            .page(&c.jobs.store.get(second).unwrap(), 0, 1)
            .is_err()
    );
    // Results over the inline limit spill in memory, within the total result limit.
    let c = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(MemoryJobStore::new(20)),
            JobOptions {
                max_inline_result_bytes: batch_bytes,
                max_cached_result_bytes: 16 << 20,
                ..Default::default()
            },
        )
        .unwrap();
    let execute = |sql| c.jobs.execute(&c, sql, None).unwrap().query_id;
    let schema = Schema::new(vec![Field::new("i", DataType::Int64, false)]);
    let v = Vector::from_scalars(
        &DataType::Int64,
        &(0..9000).map(ScalarValue::Int64).collect::<Vec<_>>(),
    )
    .unwrap();
    let b = RowVector::new(Arc::new(schema.clone()), vec![Arc::new(v)]).unwrap();
    c.catalog.register_memory("nums", schema, vec![b]);
    let response = c
        .jobs
        .execute(&c, "select i, i as i, NULL as z from nums order by i", None)
        .unwrap();
    let returned = crate::batches_to_json_rows(&response.schema, &response.batches, 9000).1;
    let id = response.query_id;
    let r = c.jobs.store.get(id).unwrap();
    let mem_uri = r.result_uri.as_ref().unwrap();
    assert!(
        mem_uri.starts_with("memory://job_"),
        "Unconfigured Results must spill in-memory without touching local disk, got {mem_uri}"
    );
    // Pages must match the particular completed execution, including duplicate labels.
    for (offset, n) in [(0, 2), (4095, 3), (8191, 3), (8999, 10), (9000, 1)] {
        assert_eq!(
            c.jobs.page(&r, offset, n).unwrap(),
            &returned[offset..(offset + n).min(9000)]
        );
    }
    let ordered = c
        .jobs
        .store
        .get(execute("select i from nums order by i"))
        .unwrap();
    assert_eq!(
        c.jobs.page(&ordered, 4095, 3).unwrap(),
        vec![vec![json!(4095)], vec![json!(4096)], vec![json!(4097)]]
    );
    drop(c);

    // When `scratch_dir` is explicitly configured, spills write `.parquet` files to
    // `<dir>/results`.
    let scratch_dir =
        std::env::temp_dir().join(format!("goose_results_disk_{}", goose_io::new_run_id()));
    let disk_opts = JobOptions {
        scratch_dir: Some(scratch_dir.clone()),
        max_inline_result_bytes: 128,
        max_cached_result_bytes: 70,
        ..Default::default()
    };
    let c_disk = ControlPlane::new(Default::default())
        .with_job_store(Arc::new(MemoryJobStore::new(1)), disk_opts)
        .unwrap();
    let schema = Schema::new(vec![Field::new("i", DataType::Int64, false)]);
    let v = Vector::from_scalars(
        &DataType::Int64,
        &(0..9000).map(ScalarValue::Int64).collect::<Vec<_>>(),
    )
    .unwrap();
    let b = RowVector::new(Arc::new(schema.clone()), vec![Arc::new(v)]).unwrap();
    c_disk.catalog.register_memory("nums", schema, vec![b]);
    let disk_resp = c_disk
        .jobs
        .execute(
            &c_disk,
            "select i, i as i, NULL as z from nums order by i",
            None,
        )
        .unwrap();
    let disk_rec = c_disk.jobs.store.get(disk_resp.query_id).unwrap();
    let disk_path = disk_rec.result_uri.as_ref().unwrap();
    assert!(std::path::Path::new(disk_path).is_file());
    for (offset, n) in [(0, 2), (4095, 3), (8191, 3), (8999, 10), (9000, 1)] {
        assert_eq!(
            c_disk.jobs.page(&disk_rec, offset, n).unwrap(),
            &returned[offset..(offset + n).min(9000)]
        );
    }
    // The job can be evicted while an HTTP reader still owns the file.
    let reader = c_disk.jobs.results.open(&disk_rec).unwrap();
    c_disk.jobs.execute(&c_disk, "select 1", None).unwrap();
    assert!(c_disk.jobs.store.get(disk_rec.job_id).is_none());
    assert!(std::path::Path::new(disk_path).exists());
    drop(reader);
    assert!(!std::path::Path::new(disk_path).exists());

    // Independent attempts can coexist until one publishes. Dropping the other
    // writer must remove only its own partial file, even for the same job id.
    let mut abandoned = c_disk.jobs.results.writer(42, &disk_resp.schema, true);
    abandoned.push(disk_resp.batches[0].clone()).unwrap();
    let empty =
        disk_resp.batches[0]
            .clone()
            .with_selection(goose_vector::SelectivityVector::empty(
                disk_resp.batches[0].num_rows,
            ));
    let mut no_rows = c_disk.jobs.results.writer(43, &disk_resp.schema, false);
    no_rows.push(empty.clone()).unwrap();
    assert!(no_rows.finish(&c_disk.jobs.results).unwrap().is_none());
    c_disk.jobs.results.discard(43);
    abandoned.push(empty).unwrap();
    assert_eq!(abandoned.rows(), disk_resp.batches[0].active_rows());
    let partials = || {
        std::fs::read_dir(scratch_dir.join("results"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|ext| ext == "tmp"))
            .count()
    };
    assert_eq!(partials(), 1);

    // Saved data that loses publication to a timeout or cancellation is discarded.
    let uri = c_disk
        .jobs
        .results
        .save(42, &disk_resp, true, &AtomicBool::new(false))
        .unwrap()
        .unwrap();
    drop(abandoned);
    assert_eq!(partials(), 0);
    assert!(std::path::Path::new(&uri).is_file());
    c_disk.jobs.results.discard(42);
    assert!(!std::path::Path::new(&uri).exists());
    let outstanding = c_disk
        .jobs
        .results
        .save(43, &disk_resp, true, &AtomicBool::new(false))
        .unwrap()
        .unwrap();
    drop(c_disk);
    assert!(!std::path::Path::new(&outstanding).exists());
    std::fs::remove_dir_all(&scratch_dir).unwrap();
}

#[test]
fn ordered_parallel_project_with_duplicate_labels_keeps_all_9000_rows_in_order() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;
    let control = ControlPlane::new(crate::ControlPlaneConfig {
        num_threads: 16,
        ..Default::default()
    });
    let schema = Schema::new(vec![Field::new("i", DataType::Int64, false)]);
    let values: Vec<_> = (0..9000).rev().map(ScalarValue::Int64).collect();
    let batches = values
        .chunks(512)
        .map(|chunk| {
            RowVector::new(
                Arc::new(schema.clone()),
                vec![Arc::new(
                    Vector::from_scalars(&DataType::Int64, chunk).unwrap(),
                )],
            )
            .unwrap()
        })
        .collect();
    control.catalog.register_memory("nums", schema, batches);
    for _ in 0..12 {
        let result = control
            .execute_sql(
                "select i, i as i, NULL as z from nums order by i",
                Some(9000),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 9000);
        for (i, row) in result.rows.iter().enumerate() {
            assert_eq!(row, &vec![json!(i), json!(i), Value::Null]);
        }
    }
}

#[test]
fn memory_only_spill_over_the_result_limit_fails_the_job() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    let opts = JobOptions {
        scratch_dir: None,
        max_inline_result_bytes: 32,
        max_cached_result_bytes: 512,
        ..Default::default()
    };
    let c = ControlPlane::new(Default::default())
        .with_job_store(Arc::new(MemoryJobStore::new(20)), opts)
        .unwrap();
    let schema = Schema::new(vec![Field::new("i", DataType::Int64, false)]);
    let v = Vector::from_scalars(
        &DataType::Int64,
        &(0..200).map(ScalarValue::Int64).collect::<Vec<_>>(),
    )
    .unwrap();
    let b = RowVector::new(Arc::new(schema.clone()), vec![Arc::new(v)]).unwrap();
    c.catalog.register_memory("nums_spill", schema, vec![b]);

    // Without a scratch directory, one Parquet spill larger than the 512-byte result limit is
    // refused rather than held in memory past the limit.
    let error = c
        .jobs
        .execute(&c, "select i from nums_spill order by i", None)
        .unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    let record = c.jobs.store.list(None, 1).pop().unwrap();
    assert_eq!(record.state, JobState::Failed);
    assert!(record.result_uri.is_none());
}

#[cfg(unix)]
#[test]
fn scratch_directory_has_one_owner_and_rejects_linked_entries() {
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::fs::symlink;

    let root = std::env::temp_dir().join(format!("goose_scratch_{}", goose_io::new_run_id()));
    let results = root.join("results");
    std::fs::create_dir(&root).unwrap();
    symlink(root.join("missing"), &results).unwrap();
    let open = || super::results::Results::new(Some(&root), 128, 1024);
    assert!(open().is_err());
    std::fs::remove_file(&results).unwrap();
    std::fs::create_dir(&results).unwrap();
    let lock = results.join(".owner.lock");
    symlink(root.join("missing"), &lock).unwrap();
    assert!(open().is_err());
    assert!(!root.join("missing").exists());
    std::fs::remove_file(&lock).unwrap();
    let owner = open().unwrap();
    assert_eq!(lock.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    let marker = results.join("active");
    std::fs::write(&marker, b"active").unwrap();
    assert!(open().is_err());
    assert!(marker.exists());
    drop(owner);
    drop(open().unwrap());
    assert!(!marker.exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn preflight_counts_toward_quota_and_failed_binding_releases_the_key() {
    let mut control = ControlPlane::new(Default::default());
    Arc::make_mut(&mut control.principal).quota.max_concurrency = Some(1);
    let mut request = JobRequest::sql("select 1");
    request.idempotency_key = Some("preflight".into());
    let jobs = &control.jobs;
    let failure = jobs.reserve(&control, &request, |_| {
        assert_eq!(jobs.active_job_count(), 1);
        assert!(jobs.store.list(None, 1).is_empty());
        let other = JobRequest::sql("select 2");
        let rejected = jobs.reserve(&control, &other, |_| -> exn::Result<(), ControlError> {
            panic!("bound a second query while the first held the only slot");
        });
        assert!(matches!(rejected, Err(error) if error.code == goose_ir::ErrorCode::QuotaExceeded));
        Err::<(), _>(ControlError::invalid_sql("preflight failed").into())
    });
    assert!(matches!(failure, Err(error) if error.code == goose_ir::ErrorCode::InvalidSql));
    assert_eq!(jobs.active_job_count(), 0);
    assert!(jobs.store.list(None, 1).is_empty());
    let (record, running) = jobs.reserve(&control, &request, |_| Ok(())).unwrap();
    assert!(running.is_some());
    let replay = jobs.submit(control.clone(), request).unwrap();
    assert_eq!(replay.job_id, record.job_id);
}

#[test]
fn abandoned_reservation_finishes_job_and_releases_its_slot() {
    let control = ControlPlane::new(Default::default());
    let req = JobRequest::sql("select 1");
    let (record, reservation) = control.jobs.reserve(&control, &req, |_| Ok(())).unwrap();
    assert_eq!(control.jobs.active_job_count(), 1);
    drop(reservation);
    assert_eq!(control.jobs.active_job_count(), 0);
    assert_eq!(
        control.jobs.store.get(record.job_id).unwrap().state,
        JobState::Failed
    );
}

#[tokio::test]
async fn live_waiter_wakes_when_queued_work_is_cancelled_or_dropped() {
    use super::format::Format;
    use super::live::Attachment;

    let control = ControlPlane::new(Default::default());
    for cancel in [true, false] {
        let mut req = JobRequest::sql("select 1");
        req.result_mode = Some("stream_arrow".into());
        let (record, reservation) = control.jobs.reserve(&control, &req, |_| Ok(())).unwrap();
        let cursor = control.jobs.live_output(record.job_id).unwrap();
        if cancel {
            control.jobs.cancel_job(record.job_id).unwrap();
        }
        drop(reservation);
        tokio::time::timeout(Duration::from_secs(1), cursor.wait(Duration::from_secs(5)))
            .await
            .unwrap();
        assert!(matches!(cursor.attach(Format::Arrow), Attachment::Closed));
        assert!(
            control
                .jobs
                .store
                .get(record.job_id)
                .unwrap()
                .state
                .terminal()
        );
    }
}

#[test]
fn job_caps_respect_the_host_snapshot_overlay_and_submission_during_preflight() {
    use goose_io::workspace::WorkspaceSpec;
    let spec = |cap| {
        serde_json::from_value::<WorkspaceSpec>(serde_json::json!({
        "settings":{"max_inflight_reads":cap},
        "mounts":{"events":{"kind":"directory","uri":"s3://events/prefix","max_inflight_reads":cap}}
    })).unwrap()
    };
    let control = ControlPlane::new(Default::default());
    control.reload_workspace(None, Some(&spec(64))).unwrap();
    let pinned = control.session_overlay();
    control.reload_workspace(None, Some(&spec(16))).unwrap();
    for (session, overlay, submission, expected) in [
        (&pinned, 120, 100, 64),
        (&pinned, 32, 48, 32),
        (&pinned, 48, 24, 24),
        (&control, 32, 48, 16),
    ] {
        let mut req = JobRequest::sql("SELECT 1");
        req.workspace = Some(spec(overlay));
        req.limits.max_inflight_reads = std::num::NonZeroU32::new(submission);
        let (_, reservation) = control
            .jobs
            .reserve(session, &req, |_| {
                let _scope = session.enter_inspection_limits(None);
                let budget = goose_vector::ScanByteBudget::current();
                let limits = budget.read_limits().unwrap();
                assert_eq!(limits.max_inflight.unwrap().get(), expected);
                assert_eq!(
                    limits.stores["s3://events"].get(),
                    if submission == 24 { 48 } else { expected }
                );
                Ok(())
            })
            .unwrap();
        drop(reservation);
    }
}

#[test]
fn cancelled_queued_job_keeps_its_concurrency_slot_until_cleanup() {
    let mut control = ControlPlane::new(Default::default());
    Arc::make_mut(&mut control.principal).quota.max_concurrency = Some(1);
    let jobs = &control.jobs;
    let req = JobRequest::sql("select 1");
    let (record, reservation) = jobs.reserve(&control, &req, |_| Ok(())).unwrap();
    assert_eq!(
        jobs.cancel_job(record.job_id).unwrap().state,
        JobState::Cancelled
    );
    // The worker that owns the reservation has not released it yet.
    assert_eq!(jobs.active_job_count(), 1);
    let rejected = jobs.reserve(&control, &JobRequest::sql("select 2"), |_| Ok(()));
    assert!(matches!(rejected, Err(error) if error.code == goose_ir::ErrorCode::QuotaExceeded));
    assert_eq!(
        jobs.run(&control, record.job_id, req, None, true)
            .unwrap_err()
            .message,
        CANCELLED
    );
    drop(reservation);
    assert_eq!(jobs.active_job_count(), 0);
    let published = jobs.store.get(record.job_id).unwrap();
    assert_eq!(published.state, JobState::Cancelled);
    assert!(published.started_at_ms.is_none());
    let (_, admitted) = jobs
        .reserve(&control, &JobRequest::sql("select 3"), |_| Ok(()))
        .unwrap();
    assert!(admitted.is_some());
}

#[test]
fn source_versions_resolve_without_holding_the_shared_job_lock() {
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;

    use goose_io::TableSource;

    // Blocks the first statistics probe after the scan has read data, which is the source
    // version collection that follows execution.
    struct GatedSource {
        table: goose_io::MemoryTableSource,
        armed: AtomicBool,
        entered: Mutex<Option<mpsc::Sender<()>>>,
        release: Mutex<mpsc::Receiver<()>>,
    }
    impl TableSource for GatedSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.table.name()
        }
        fn schema(&self) -> &goose_ir::Schema {
            self.table.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.table.estimated_size_bytes()
        }
        fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
            if self.armed.load(Ordering::Acquire)
                && let Some(entered) = self.entered.lock().take()
            {
                let _ = entered.send(());
                let _ = self.release.lock().recv_timeout(Duration::from_secs(30));
            }
            self.table.estimated_row_count()
        }
        fn plan_morsels(
            &self,
            projection: Option<&[usize]>,
            predicates: &[goose_ir::Expr],
            morsel_rows: usize,
        ) -> exn::Result<(Vec<goose_io::IoMorsel>, goose_io::ScanPlanStats), goose_io::IoError>
        {
            self.table.plan_morsels(projection, predicates, morsel_rows)
        }
        fn read_morsel(
            &self,
            morsel: &goose_io::IoMorsel,
            batch_rows: usize,
        ) -> exn::Result<Vec<goose_vector::RowVector>, goose_io::IoError> {
            self.armed.store(true, Ordering::Release);
            self.table.read_morsel(morsel, batch_rows)
        }
    }

    let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
        "n",
        goose_ir::DataType::Int64,
        false,
    )]);
    let column = goose_vector::Vector::from_scalars(
        &goose_ir::DataType::Int64,
        &[goose_ir::ScalarValue::Int64(7)],
    )
    .unwrap();
    let batch =
        goose_vector::RowVector::new(Arc::new(schema.clone()), vec![Arc::new(column)]).unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let control = ControlPlane::new(Default::default());
    control.catalog.register_custom_table(
        "gated",
        Arc::new(GatedSource {
            table: goose_io::MemoryTableSource::new("gated", schema, vec![batch]),
            armed: AtomicBool::new(false),
            entered: Mutex::new(Some(entered_tx)),
            release: Mutex::new(release_rx),
        }),
    );
    let gated = std::thread::spawn({
        let control = control.clone();
        move || control.jobs.execute(&control, "SELECT n FROM gated", None)
    });
    entered_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("source version collection reached the gate");
    // Submission, status and cancellation all take the shared job lock.
    let (probe_tx, probe_rx) = mpsc::channel();
    std::thread::spawn({
        let control = control.clone();
        move || {
            let other = control
                .jobs
                .execute(&control, "SELECT 1", None)
                .map(|q| q.query_id);
            let count = control.jobs.active_job_count();
            let _ = probe_tx.send((other.is_ok(), count));
        }
    });
    let probe = probe_rx.recv_timeout(Duration::from_secs(30));
    release_tx.send(()).unwrap();
    assert_eq!(
        probe.expect("job state stays available while source versions resolve"),
        (true, 1)
    );
    let response = gated.join().unwrap().unwrap();
    let record = control.jobs.store.get(response.query_id).unwrap();
    assert_eq!(record.state, JobState::Succeeded);
    assert!(record.source_versions.iter().any(|v| v.table == "gated"));
}

#[test]
fn pre_body_credential_check_mirrors_route_authorization() {
    let token = |secret: &str| Some(BearerToken::new(secret.into()).unwrap());
    let bearer = |secret: &str| format!("Bearer {secret}");
    let cluster = bearer("cluster-secret");
    let client = bearer("client-secret");

    // Cluster token only: internal routes need exactly that token; public routes are open.
    let cluster_only = JobOptions {
        cluster_auth: token("cluster-secret"),
        ..Default::default()
    };
    assert!(cluster_only.may_authenticate(true, Some(&cluster)));
    assert!(!cluster_only.may_authenticate(true, Some(&client)));
    assert!(!cluster_only.may_authenticate(true, Some("Bearer guessed")));
    assert!(!cluster_only.may_authenticate(true, None));
    assert!(cluster_only.may_authenticate(false, None));

    // Client token and cluster token never stand in for each other.
    let both = JobOptions {
        auth: token("client-secret"),
        cluster_auth: token("cluster-secret"),
        ..Default::default()
    };
    assert!(both.may_authenticate(false, Some(&client)));
    assert!(!both.may_authenticate(false, Some(&cluster)));
    assert!(!both.may_authenticate(false, Some("Bearer ")));
    assert!(both.may_authenticate(true, Some(&cluster)));
    assert!(!both.may_authenticate(true, Some(&client)));

    // Without a cluster token, internal routes follow whether client auth is configured.
    let client_only = JobOptions {
        auth: token("client-secret"),
        ..Default::default()
    };
    assert!(!client_only.may_authenticate(true, Some(&client)));
    assert!(JobOptions::default().may_authenticate(true, None));

    // A signed token is verified after the body arrives, but internal routes still need the
    // cluster token and the cluster token is not a client credential.
    let policy = goose_io::auth::JwtClaimsPolicy {
        issuer: "urn:goose:test".into(),
        audience: "goose".into(),
        tenant_claim: "tenant".into(),
    };
    let jwt = JobOptions {
        authenticator: Some(Authenticator::Jwt(
            goose_io::auth::JwtVerifier::hmac(policy, &[23; 32]).unwrap(),
        )),
        cluster_auth: token("cluster-secret"),
        ..Default::default()
    };
    assert!(jwt.may_authenticate(false, Some("Bearer header.payload.signature")));
    assert!(!jwt.may_authenticate(false, None));
    assert!(!jwt.may_authenticate(true, Some("Bearer header.payload.signature")));
    assert!(jwt.may_authenticate(true, Some(&cluster)));
    let jwt_without_cluster = JobOptions {
        cluster_auth: None,
        ..jwt
    };
    assert!(!jwt_without_cluster.may_authenticate(true, Some(&cluster)));

    let mut table = goose_io::auth::StaticTokens::default();
    table
        .add("client-secret", goose_io::auth::Principal::operator())
        .unwrap();
    let table = JobOptions {
        authenticator: Some(Authenticator::Static(table)),
        cluster_auth: token("cluster-secret"),
        ..Default::default()
    };
    assert!(table.may_authenticate(false, Some(&client)));
    assert!(!table.may_authenticate(false, Some(&cluster)));
}
