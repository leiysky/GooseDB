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
use std::path::PathBuf;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use super::*;

fn name(table: &str) -> TableIdentifier {
    TableIdentifier {
        namespace: vec!["sales".into()],
        name: table.into(),
    }
}
fn create(warehouse: &Path, dir: &str) -> PathBuf {
    let path = warehouse.join(dir);
    crate::IcebergTableWriter::create_empty_table_location(
        path.to_str().unwrap(),
        &Schema::new(vec![Field::new("id", DataType::Int64, false)]),
        &[],
        2,
        false,
        &StorageCredentials::default(),
    )
    .unwrap()
    .into()
}
fn revision_file(first: &Path, label: &str) -> String {
    let p = first.with_file_name(format!("{label}.metadata.json"));
    std::fs::copy(first, &p).unwrap();
    p.to_str().unwrap().to_owned()
}

#[test]
fn revisions_are_pinned_per_table_and_recover_after_later_commits() {
    let temp = tempfile::tempdir().unwrap();
    let open = || {
        DirectoryCatalog::open(temp.path().to_str().unwrap(), StorageCredentials::default())
            .unwrap()
    };
    let catalog = open();
    let first = create(temp.path(), "orders");
    let invoices = create(temp.path(), "invoices");
    let orders = catalog
        .register(name("orders"), first.to_str().unwrap())
        .unwrap();
    let bills = catalog
        .register(name("invoices"), invoices.to_str().unwrap())
        .unwrap();
    let base = catalog.lookup(&name("orders")).unwrap().unwrap().1;
    let bill_base = catalog.lookup(&name("invoices")).unwrap().unwrap().1;
    let second = revision_file(&first, "order-2");
    let third = revision_file(&first, "order-3");
    let bill_second = revision_file(&invoices, "bill-2");
    let names = temp.path().join("_goose_catalog/names.json");
    let bytes = std::fs::read(&names).unwrap();
    let (rev, _) = std::thread::scope(|s| {
        let a = s.spawn(|| {
            open()
                .commit(&orders, &base, &second, "first-order-commit")
                .unwrap()
        });
        let b = s.spawn(|| {
            open()
                .commit(&bills, &bill_base, &bill_second, "bill-commit")
                .unwrap()
        });
        (a.join().unwrap(), b.join().unwrap())
    });
    assert_eq!(bytes, std::fs::read(&names).unwrap());
    let latest = catalog
        .commit(&orders, &rev, &third, "second-order-commit")
        .unwrap();
    assert_eq!(
        catalog
            .commit(&orders, &base, &second, "first-order-commit")
            .unwrap(),
        rev
    );
    assert!(
        catalog
            .commit(&orders, &base, &third, "losing-commit")
            .is_err()
    );
    assert_eq!(
        catalog
            .commit(&orders, &latest, &second, "first-order-commit")
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::CasConflict
    );
    assert_eq!(open().lookup(&name("orders")).unwrap().unwrap().1, latest);
    catalog.rename(&orders, name("archived")).unwrap();
    catalog.rename(&orders, name("archived")).unwrap();
    assert!(open().lookup(&name("orders")).unwrap().is_none());
    let renamed = catalog.lookup(&name("archived")).unwrap().unwrap().0;
    // Simulate interruption after the pointer was frozen but before the
    // name was removed. A new registration can finish the interrupted DDL.
    catalog
        .advance(
            &renamed,
            &latest,
            latest.metadata_location.clone(),
            "drop",
            true,
        )
        .unwrap();
    assert!(open().lookup(&name("archived")).unwrap().is_none());
    assert_eq!(open().tables().unwrap().len(), 1);
    let fresh = create(temp.path(), "second-orders");
    let recreated = catalog
        .register(name("archived"), fresh.to_str().unwrap())
        .unwrap();
    assert_ne!(orders.table_uuid, recreated.table_uuid);
    catalog.drop_table(&renamed, &latest, "drop").unwrap();
    assert!(catalog.commit(&orders, &latest, &second, "late").is_err());
    assert_eq!(
        open()
            .lookup(&name("archived"))
            .unwrap()
            .unwrap()
            .0
            .table_uuid,
        recreated.table_uuid
    );
}

#[test]
fn independent_processes_compare_the_same_table_revision() {
    use std::io::Read;
    use std::io::Write;
    use std::process::Command;
    use std::process::Stdio;

    const CHILD: &str = "GOOSE_TEST_CATALOG_WRITER";
    if let Some(request) = goose_ir::GlobalContext::current().env_var_os(CHILD) {
        let (root, table, base, metadata, id): (
            PathBuf,
            NamedTable,
            TableRevision,
            String,
            String,
        ) = serde_json::from_slice(&std::fs::read(request).unwrap()).unwrap();
        let catalog = DirectoryCatalog::open(root.to_str().unwrap(), Default::default()).unwrap();
        // Parent supplies the same pinned revision to both independent writers.
        std::io::stdin().read_exact(&mut [0]).unwrap();
        let outcome = match catalog.commit(&table, &base, &metadata, &id) {
            Ok(_) => "published",
            Err(e) if e.code == goose_ir::ErrorCode::CasConflict => "conflict",
            Err(e) => panic!("unexpected commit error: {e}"),
        };
        std::fs::write(root.join(format!("{id}.out")), outcome).unwrap();
        return;
    }

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let catalog = DirectoryCatalog::open(root.to_str().unwrap(), Default::default()).unwrap();
    let mut children = Vec::new();
    for (table_name, writers) in [
        ("orders", vec!["left", "right"]),
        ("invoices", vec!["other"]),
    ] {
        let first = create(root, table_name);
        let entry = catalog
            .register(name(table_name), first.to_str().unwrap())
            .unwrap();
        let base = catalog.lookup(&entry.identifier).unwrap().unwrap().1;
        for id in writers {
            let metadata = revision_file(&first, id);
            let request = root.join(format!("{id}.json"));
            std::fs::write(
                &request,
                serde_json::to_vec(&(root, &entry, &base, metadata, id)).unwrap(),
            )
            .unwrap();
            children.push(Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "iceberg::directory_catalog::tests::independent_processes_compare_the_same_table_revision"])
                .env(CHILD, request)
                .stdin(Stdio::piped()).stdout(Stdio::null()).spawn().unwrap());
        }
    }
    for child in &mut children {
        child.stdin.take().unwrap().write_all(&[1]).unwrap();
    }
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }
    let outcome = |id: &str| std::fs::read_to_string(root.join(format!("{id}.out"))).unwrap();
    let mut same_table = [outcome("left"), outcome("right")];
    same_table.sort();
    assert_eq!(same_table, ["conflict", "published"]);
    assert_eq!(outcome("other"), "published");
    let (_, current) = catalog.lookup(&name("orders")).unwrap().unwrap();
    assert_eq!(outcome(&current.commit_id), "published");
}

#[test]
fn concurrent_registration_publishes_only_one_table_for_a_name() {
    let warehouse = tempfile::tempdir().unwrap();
    let root = warehouse.path().to_str().unwrap();
    let files = [
        create(warehouse.path(), "one"),
        create(warehouse.path(), "two"),
    ];
    let start = std::sync::Barrier::new(2);
    let register = |file: &Path| {
        let catalog = DirectoryCatalog::open(root, Default::default()).unwrap();
        start.wait();
        catalog.register(name("events"), file.to_str().unwrap())
    };
    let (one, two) = std::thread::scope(|s| {
        let one = s.spawn(|| register(&files[0]));
        let two = s.spawn(|| register(&files[1]));
        (one.join().unwrap(), two.join().unwrap())
    });
    let winner = match (one, two) {
        (Ok(entry), Err(e)) | (Err(e), Ok(entry)) => {
            assert_eq!(e.code, goose_ir::ErrorCode::CasConflict, "{e}");
            entry
        }
        _ => panic!("only one UUID can occupy the name"),
    };
    let reopened = DirectoryCatalog::open(root, Default::default()).unwrap();
    assert_eq!(reopened.tables().unwrap().len(), 1);
    let (found, head) = reopened.lookup(&name("events")).unwrap().unwrap();
    assert_eq!(found.table_uuid, winner.table_uuid);
    let retry = reopened
        .register(name("events"), &head.metadata_location)
        .unwrap();
    assert_eq!(retry.table_uuid, winner.table_uuid);
}

#[test]
fn reject_overlapping_locations_and_table_aliases() {
    let warehouse = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let cat = DirectoryCatalog::open(
        warehouse.path().to_str().unwrap(),
        StorageCredentials::default(),
    )
    .unwrap();
    let file = create(warehouse.path(), "events");
    cat.register(name("events"), file.to_str().unwrap())
        .unwrap();
    for path in [
        create(warehouse.path(), "events/child"),
        create(outside.path(), "outside"),
        file,
    ] {
        assert!(cat.register(name("new"), path.to_str().unwrap()).is_err());
    }
    assert_eq!(cat.tables().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn object_store_publishes_one_winner_per_generation() {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::Barrier;
    let storage = tempfile::tempdir().unwrap();
    let initial = create(storage.path(), "seed");
    let root = "s3://fixture-bucket/lake";
    // Install two immutable metadata files with the same table UUID in the fixture.
    let mut metadata: serde_json::Value =
        serde_json::from_slice(&std::fs::read(initial).unwrap()).unwrap();
    metadata["location"] = format!("{root}/events").into();
    let directory = storage.path().join("lake/events/metadata");
    std::fs::create_dir_all(&directory).unwrap();
    let bytes = serde_json::to_vec(&metadata).unwrap();
    for file in ["v1", "one", "two"] {
        std::fs::write(directory.join(format!("{file}.metadata.json")), &bytes).unwrap();
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let config = s1::Config {
        bucket: "fixture-bucket".into(),
        root: storage.path().to_owned(),
        min_part_size: s1::DEFAULT_MIN_PART_SIZE,
        faults: Default::default(),
    };
    let server = tokio::spawn(s1::serve(config, listener, Arc::new(s1::Stats::new())));
    tokio::task::spawn_blocking(move || {
        let creds = StorageCredentials::from_properties(
            root,
            HashMap::from([
                ("s3.endpoint".into(), endpoint),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.access-key-id".into(), "fixture".into()),
                ("s3.secret-access-key".into(), "fixture".into()),
            ]),
        )
        .unwrap();
        let open = || DirectoryCatalog::open(root, creds.clone()).unwrap();
        let created = name("writable");
        let location = format!("{root}/writable");
        let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
            "id",
            goose_ir::DataType::Int64,
            true,
        )]);
        let create = |target| {
            crate::IcebergTableWriter::create_empty_table_with_options(
                &location,
                &schema,
                &[],
                &goose_ir::SinkOptions {
                    iceberg_catalog: Some(target),
                    ..Default::default()
                },
                false,
                &creds,
            )
        };
        create(open().bind_write(&created, &location, false).unwrap()).unwrap();
        let append = open().bind_write(&created, &location, true).unwrap();
        let options = goose_ir::SinkOptions {
            iceberg_catalog: Some(append),
            ..Default::default()
        };
        let commit = || {
            crate::IcebergTableWriter::commit_parquet_files_location_with_options(
                &location,
                &schema,
                &[],
                &[],
                crate::sink::SinkWriteMode::Append,
                &options,
                &creds,
            )
        };
        let first = commit().unwrap();
        assert_eq!(commit().unwrap_err().code, goose_ir::ErrorCode::CasConflict);
        let (_, head) = open().lookup(&created).unwrap().unwrap();
        let current = open().store.metadata(&head.metadata_location).unwrap();
        assert_eq!(current.current_snapshot_id, Some(first.snapshot_id));
        let meta = |id: &str| format!("{root}/events/metadata/{id}.metadata.json");
        let cat = open();
        let id = name("events");
        let table = cat.register(id.clone(), &format!("{root}/events")).unwrap();
        let again = cat.register(id.clone(), &meta("v1")).unwrap();
        assert_eq!(again.table_uuid, table.table_uuid);
        let original = cat.lookup(&id).unwrap().unwrap().1;
        let barrier = Barrier::new(2);
        let race = |commit| {
            let writer = open();
            barrier.wait();
            writer.commit(&table, &original, &meta(commit), commit)
        };
        let (a, b) = std::thread::scope(|s| {
            let a = s.spawn(|| race("one"));
            let b = s.spawn(|| race("two"));
            (a.join().unwrap(), b.join().unwrap())
        });
        let winner = match (a, b) {
            (Ok(w), Err(e)) | (Err(e), Ok(w)) => {
                assert_eq!(e.code, goose_ir::ErrorCode::CasConflict);
                w
            }
            _ => panic!("one current-pointer change must win"),
        };
        assert_eq!(open().lookup(&id).unwrap().unwrap().1, winner);
        assert_eq!(
            cat.commit(
                &table,
                &original,
                &winner.metadata_location,
                &winner.commit_id
            )
            .unwrap(),
            winner
        );
    })
    .await
    .unwrap();
    server.abort();
}
