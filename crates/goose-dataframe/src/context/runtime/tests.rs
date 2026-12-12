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

use super::*;
use crate::sql_fixture::SqlFixture;

fn scalar(output: SqlOutput) -> ScalarValue {
    let SqlOutput::Rows { batches, .. } = output else {
        panic!("expected rows");
    };
    batches[0].column(0).get_scalar(0)
}

#[test]
fn stage_execution_mode_inherits_and_resets_at_workspace_boundaries() {
    use goose_ir::StageExecutionMode::Auto;
    use goose_ir::StageExecutionMode::Batch;
    use goose_ir::StageExecutionMode::Interactive;

    let mut session = SessionContext::new();
    assert_eq!(session.config().stage_execution_mode, Auto);
    session
        .edit_workspace(r#"set stage_execution_mode = "batch""#)
        .unwrap();
    let mut child = session.fork().with_restricted_runtime(true);
    child
        .edit_workspace(r#"set stage_execution_mode = "interactive""#)
        .unwrap();
    assert_eq!(child.config().stage_execution_mode, Interactive);
    assert!(
        child
            .edit_workspace(r#"set stage_execution_mode = "stream""#)
            .is_err()
    );
    assert_eq!(child.config().stage_execution_mode, Interactive);
    child
        .apply_workspace(&WorkspaceSpec::default(), WorkspacePosture::RemoteUntrusted)
        .unwrap();
    assert_eq!(child.config().stage_execution_mode, Batch);
    session
        .apply_workspace(&WorkspaceSpec::default(), WorkspacePosture::TrustedHost)
        .unwrap();
    assert_eq!(session.config().stage_execution_mode, Auto);
    assert_eq!(child.config().stage_execution_mode, Batch);
}

#[test]
fn operator_storage_credentials_follow_mount_authority_in_confined_sessions() {
    let mut baseline = SessionContext::new();
    baseline.edit_workspace(r#"secret warehouse s3 {key_id="warehouse-id" secret="warehouse-key"}
            secret delegated s3 {key_id="scoped-id" secret="scoped-key" scope="s3://archive/delegated"}
            mount warehouse directory "s3://archive/root" "#).unwrap();
    let mut session = baseline.fork().with_restricted_runtime(true);
    session.set_location_policy(goose_io::LocationPolicy::confined(Vec::new()));
    session
        .edit_workspace(r#"mount client directory "s3://archive/root""#)
        .unwrap();
    let runtime = session.runtime_context();
    let root = "s3://archive/root/chunk.parquet";
    assert!(
        session
            .mount_credentials(runtime.mounts().get("warehouse").unwrap(), root)
            .unwrap()
            .for_location_now(root)
            .is_some()
    );
    assert!(
        session
            .mount_credentials(runtime.mounts().get("client").unwrap(), root)
            .unwrap()
            .is_empty()
    );
    assert!(session.credentials_for_location(root).unwrap().is_empty());
    let delegated = "s3://archive/delegated/chunk.parquet";
    assert!(
        session
            .credentials_for_location(delegated)
            .unwrap()
            .for_location_now(delegated)
            .is_some()
    );
}

#[test]
fn directory_catalog_scans_the_registered_iceberg_revision() {
    use goose_io::iceberg::directory_catalog::DirectoryCatalog;
    use goose_io::iceberg::metadata::find_latest_metadata_file_with_version;

    let root = std::env::temp_dir().join(format!("goose-directory-{}", goose_io::new_run_id()));
    let table_dir = root.join("physical-table");
    let mut writer = SessionContext::new();
    writer
        .execute_etl_sql(&format!(
            "CREATE TABLE staging(id BIGINT) LOCATION '{}'; INSERT INTO staging VALUES (2), (3)",
            table_dir.display()
        ))
        .unwrap();
    let meta_dir = table_dir.join("metadata");
    let (_, first) = find_latest_metadata_file_with_version(&meta_dir).unwrap();
    let catalog = DirectoryCatalog::open(root.to_str().unwrap(), Default::default()).unwrap();
    let id = TableIdentifier {
        namespace: vec!["sales".into()],
        name: "events".into(),
    };
    let mut reader = SessionContext::new();
    reader
        .edit_workspace(&format!(
            r#"mount lake iceberg "{}"; use lake.sales"#,
            root.display()
        ))
        .unwrap();
    let register = |path: &std::path::Path| {
        format!(
            "REGISTER TABLE events USING ICEBERG LOCATION '{}'",
            path.display()
        )
    };
    assert!(
        reader
            .fork()
            .with_read_only(true)
            .execute_etl_sql(&register(&table_dir))
            .is_err()
    );
    assert!(catalog.lookup(&id).unwrap().is_none());
    let result = reader.execute_etl_sql(&register(&table_dir)).unwrap();
    let (entry, base) = catalog.lookup(&id).unwrap().unwrap();
    let SqlOutput::Rows { batches, .. } = result else {
        panic!("expected registration receipt")
    };
    assert_eq!(
        batches[0].column(0).get_scalar(0),
        ScalarValue::Utf8("events".into())
    );
    assert_eq!(
        batches[0].column(1).get_scalar(0),
        ScalarValue::Utf8(entry.table_uuid.clone())
    );
    assert_eq!(
        std::path::Path::new(&base.metadata_location),
        first.canonicalize().unwrap()
    );
    reader.execute_etl_sql(&register(&first)).unwrap();
    assert_eq!(catalog.lookup(&id).unwrap().unwrap().1, base);

    // An independent writer cannot advance the revision pinned by registration.
    writer
        .execute_etl_sql("INSERT INTO staging VALUES (7)")
        .unwrap();
    let (_, later) = find_latest_metadata_file_with_version(&meta_dir).unwrap();
    assert_ne!(first, later);
    assert_eq!(
        reader.list_mounted_tables("lake", Some("sales")).unwrap(),
        vec![("events".into(), "sales".into())]
    );
    assert_eq!(
        scalar(
            reader
                .fixture_output("SELECT SUM(id) FROM lake.sales.events")
                .unwrap()
        ),
        ScalarValue::Int64(5)
    );
    catalog
        .commit(&entry, &base, later.to_str().unwrap(), "publish-next")
        .unwrap();
    assert_eq!(
        scalar(reader.fixture_output("SELECT SUM(id) FROM events").unwrap()),
        ScalarValue::Int64(12)
    );
    reader
        .execute_etl_sql("INSERT INTO events VALUES (9)")
        .unwrap();
    let err = reader
        .fixture_output("OPTIMIZE TABLE events (REMOVE_ORPHANS, DRY_RUN)")
        .unwrap_err();
    assert!(err.to_string().contains("catalog commit"), "{err}");

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn mounted_goose_names_and_writes_survive_use_and_compaction() {
    let dir = std::env::temp_dir().join(format!("goose-mount-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("report.goose");
    let mut session = SessionContext::new();
    session
        .edit_workspace(&format!(
            r#"mount report goose "{}"; use report.main"#,
            path.display()
        ))
        .unwrap();
    session
        .execute_etl_sql("CREATE TABLE events(id BIGINT); INSERT INTO events VALUES (4), (8)")
        .unwrap();
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT SUM(report.main.events.id) FROM report.main.events")
                .unwrap()
        ),
        ScalarValue::Int64(12)
    );
    assert_eq!(
        scalar(
            session
                .fixture_output(
                    "SELECT events.* FROM report.main.events ORDER BY events.id LIMIT 1"
                )
                .unwrap()
        ),
        ScalarValue::Int64(4)
    );
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT main.events.* FROM main.events ORDER BY events.id LIMIT 1")
                .unwrap()
        ),
        ScalarValue::Int64(4)
    );
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT e.id FROM report.main.events AS e ORDER BY e.id LIMIT 1")
                .unwrap()
        ),
        ScalarValue::Int64(4)
    );
    assert!(
        session
            .fixture_output("SELECT another.main.events.id FROM report.main.events")
            .is_err()
    );
    assert!(
        session
            .fixture_output("SELECT unknown.e.id FROM report.main.events AS e")
            .is_err()
    );
    assert!(
        session
            .fixture_output("SELECT report.main.events.id FROM report.main.events AS e")
            .is_err()
    );
    session
        .execute_etl_sql("INSERT INTO report.main.events VALUES (16)")
        .unwrap();
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT SUM(events.id) FROM report.events")
                .unwrap()
        ),
        ScalarValue::Int64(28)
    );
    assert_eq!(
        scalar(session.fixture_output("SHOW TABLES").unwrap()),
        ScalarValue::Utf8("events".into())
    );
    assert_eq!(
        scalar(
            session
                .execute_etl_sql("OPTIMIZE DATABASE report (DRY_RUN)")
                .unwrap()
        ),
        ScalarValue::Utf8(path.to_string_lossy().into())
    );
    session.execute_etl_sql("OPTIMIZE DATABASE report").unwrap();
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT COUNT(*) FROM events")
                .unwrap()
        ),
        ScalarValue::Int64(3)
    );
    session.execute_etl_sql(
            "CREATE TABLE objects(payload VARIANT); INSERT INTO objects VALUES (parse_json('{\"key\":7}'))",
        ).unwrap();
    assert_eq!(
            scalar(session.fixture_output("SELECT CAST(report.main.objects.payload.key AS BIGINT) FROM report.main.objects").unwrap()),
            ScalarValue::Int64(7),
        );
    session
        .execute_etl_sql("DROP TABLE report.main.events")
        .unwrap();
    session.edit_workspace("unmount report").unwrap();
    assert!(session.runtime_context().database().is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn context_snapshot_is_copy_on_write_and_secret_metadata_is_redacted() {
    let mut operator = SessionContext::new();
    operator
        .edit_workspace(
            r#"secret host s3 {key_id="sample-id" secret="sample-value" scope="s3://sample-bucket"}
            mount lake iceberg_rest "https://catalog.invalid/v1""#,
        )
        .unwrap();
    let baseline = operator.runtime_context();
    let mut session = operator.fork().with_restricted_runtime(true);
    assert!(session.runtime_context().secrets().get("host").is_some());
    assert_eq!(
        scalar(session.fixture_output("SHOW DATABASES").unwrap()),
        ScalarValue::Utf8("lake".into())
    );
    for invalid in [
        r#"secret bad s3 { provider="env" }"#,
        r#"mount other iceberg_rest "https://other.invalid" { auth=secret.host }"#,
        r#"secret bad bearer {token_file="/tmp/some-file"}"#,
    ] {
        assert!(session.edit_workspace(invalid).is_err());
    }
    session.edit_workspace(r#"secret client bearer {token="sample-client-value"} use lake.events set timezone="UTC""#).unwrap();
    assert!(baseline.secrets().get("host").is_some());
    assert!(baseline.secrets().get("client").is_none());
    assert!(baseline.database().is_none());
    assert_eq!(session.runtime_context().namespace(), Some("events"));
    assert_eq!(session.runtime_context().setting("timezone"), Some("UTC"));
    assert!(!format!("{:?}", session.runtime_context()).contains("sample-client-value"));
    let mut readonly = operator.fork().with_read_only(true);
    assert!(readonly.execute_etl_sql("SHOW DATABASES").is_ok());
    assert!(readonly.execute_etl_sql("DROP SECRET host").is_err());
    assert!(readonly.execute_etl_sql("OPTIMIZE").is_err());
}

#[test]
fn optimizes_local_iceberg_data_from_sql() {
    let dir = std::env::temp_dir().join(format!("goose-optimize-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let table = dir.join("events");
    let mut session = SessionContext::new();
    session
        .execute_etl_sql(&format!(
            "CREATE TABLE events(id BIGINT) LOCATION '{}';
             INSERT INTO events VALUES (1), (2);
             INSERT INTO events VALUES (3)",
            table.display(),
        ))
        .unwrap();
    let dry = session
        .execute_etl_sql("OPTIMIZE TABLE events (DATA, FORCE, DRY_RUN)")
        .unwrap();
    let SqlOutput::Rows { batches, .. } = dry else {
        panic!("expected report");
    };
    assert_eq!(batches[0].column(2).get_scalar(0), ScalarValue::Int64(2));
    let done = session
        .execute_etl_sql("OPTIMIZE TABLE events (DATA, FORCE, SORT_BY (id))")
        .unwrap();
    let SqlOutput::Rows { batches, .. } = done else {
        panic!("expected report");
    };
    assert_eq!(batches[0].column(3).get_scalar(0), ScalarValue::Int64(1));
    assert_eq!(
        scalar(
            session
                .fixture_output("SELECT COUNT(*) FROM events")
                .unwrap()
        ),
        ScalarValue::Int64(3)
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn remote_directory_reuses_the_qualified_source_only_within_one_lookup() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    #[derive(Debug, Default)]
    struct CountingDriver(AtomicUsize);
    impl goose_io::FormatDriver for CountingDriver {
        fn name(&self) -> &str {
            "counting"
        }
        fn extensions(&self) -> &[&str] {
            &["counting"]
        }
        fn open_table(
            &self,
            ctx: &goose_io::FormatOpenContext<'_>,
        ) -> exn::Result<Arc<dyn TableSource>, IoError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Arc::new(goose_io::MemoryTableSource::new(
                ctx.name,
                Schema::new(vec![]),
                vec![],
            )))
        }
    }

    let mut session = SessionContext::new();
    let driver = Arc::new(CountingDriver::default());
    session.register_format_driver(driver.clone()).unwrap();
    session
        .edit_workspace(r#"mount archive directory "s3://example/root""#)
        .unwrap();
    for expected in 1..=2 {
        let table = session
            .inspect_mount_table(
                "archive",
                Some("ns"),
                "event.counting",
                "archive.ns.event.counting",
            )
            .unwrap()
            .unwrap();
        assert_eq!(driver.0.load(Ordering::Relaxed), expected);
        assert_eq!(table.location, "s3://example/root/ns/event.counting");
        assert_eq!(table.source.name(), "archive.ns.event.counting");
    }
}
