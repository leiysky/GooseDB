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

#[test]
fn catalog_deltas_bound_history_and_checkpoint_without_rewriting_data() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("history.goose");
    GooseDb::open_or_create_local(&path).unwrap();
    let limit = catalog::MAX_CATALOG_DELTA_CHAIN;
    let keeper = ints(&[-1]);
    GooseDb::append_batches(
        &path,
        "keeper",
        &keeper.schema,
        std::slice::from_ref(&keeper),
    )
    .unwrap();
    let pinned = inspect(&path);
    for value in 0..limit + 2 {
        let rows = ints(&[value as i64]);
        GooseDb::append_batches(&path, "events", &rows.schema, std::slice::from_ref(&rows))
            .unwrap();
        let current = inspect(&path);
        let stats = current.storage_stats();
        assert_eq!(stats.generation, (value + 3) as u64);
        assert_eq!(stats.catalog_delta_depth, (value + 1) % (limit + 1));
        assert_eq!(stats.file_bytes, stats.committed_bytes);
        assert_eq!(stats.stripes, value + 2);
        assert!(stats.live_data_bytes > 0);
        assert_eq!(stats.tables, 2);
    }
    assert!(pinned.open_table("events", Some("events")).is_err());
    let events = inspect(&path).open_table("events", Some("events")).unwrap();
    assert_eq!(
        scan(&events),
        (0..limit + 2)
            .map(|value| ints(&[value as i64]))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        scan(&pinned.open_table("keeper", Some("keeper")).unwrap()),
        [keeper]
    );
}

#[test]
fn valid_root_corrupted_catalog_never_rolls_back_or_truncates() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("catalog-no-rollback.goose");
    let first = ints(&[27]);
    GooseDb::append_batches(&path, "t", &first.schema, std::slice::from_ref(&first)).unwrap();
    let second = ints(&[42]);
    GooseDb::append_batches(&path, "t", &second.schema, std::slice::from_ref(&second)).unwrap();
    let gen2 = inspect(&path);
    let len_before = std::fs::metadata(&path).unwrap().len();

    // 1. Corrupt 1 byte of the newest generation's catalog while keeping both root slots valid.
    //    Open and subsequent append MUST fail with DataCorruption and leave file length untouched
    //    (never roll back to gen 1 and truncate gen 2's data). The corrupted copy replaces the file
    //    through a rename: an in-place rewrite of the same length can keep the file's length, inode
    //    and timestamps (which have coarse granularity) and root slots identical, so the process
    //    catalog cache would serve the catalog it verified before the corruption. `gen2` keeps the
    //    old inode open, so the replacement cannot reuse its inode number.
    let mut raw = std::fs::read(&path).unwrap();
    raw[gen2.root.catalog_offset as usize] ^= 0xFF;
    let replacement = dir.path().join("catalog-no-rollback.goose.corrupt");
    std::fs::write(&replacement, raw).unwrap();
    std::fs::rename(&replacement, &path).unwrap();
    let open_err =
        GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default())
            .err()
            .expect("corrupted catalog on valid root must fail, never roll back");
    assert_eq!(open_err.code, ErrorCode::DataCorruption);
    let append_err =
        GooseDb::append_batches(&path, "t", &second.schema, std::slice::from_ref(&second))
            .expect_err("append onto corrupted latest catalog must fail, never truncate");
    assert_eq!(append_err.code, ErrorCode::DataCorruption);
    assert_eq!(
        std::fs::metadata(&path).unwrap().len(),
        len_before,
        "file length must remain unchanged after failed open/append"
    );

    // 2. A valid-CRC gen 2 commit with an unsupported/malformed FlatBuffers payload MUST NOT
    //    silently roll back to stale gen 1.
    let path_fatal = dir.path().join("catalog-fatal.goose");
    GooseDb::append_batches(
        &path_fatal,
        "t",
        &first.schema,
        std::slice::from_ref(&first),
    )
    .unwrap();
    let before2 = inspect(&path_fatal);
    let mut out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path_fatal)
        .unwrap();
    out.seek(SeekFrom::End(0)).unwrap();
    let mut admitted = crate::local_io::AdmittedFile::new(out).unwrap();
    publish_local(
        &mut admitted,
        before2.root.generation + 1,
        b"NOT_A_FLATBUFFER",
    )
    .unwrap();
    drop(admitted);
    let err =
        GooseDb::inspect_location(&path_fatal.to_string_lossy(), StorageCredentials::default())
            .err()
            .expect("valid-CRC invalid catalog must fail, never roll back");
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 3. Truncating a file shorter than the newest valid-CRC root's `committed_len` MUST fail
    //    fatally on open and append, leaving file length untouched (never rolling back to gen 1).
    let path_trunc = dir.path().join("truncated-gen2.goose");
    GooseDb::append_batches(
        &path_trunc,
        "t",
        &first.schema,
        std::slice::from_ref(&first),
    )
    .unwrap();
    GooseDb::append_batches(
        &path_trunc,
        "t",
        &second.schema,
        std::slice::from_ref(&second),
    )
    .unwrap();
    let trunc_len = std::fs::metadata(&path_trunc).unwrap().len() - 16;
    OpenOptions::new()
        .write(true)
        .open(&path_trunc)
        .unwrap()
        .set_len(trunc_len)
        .unwrap();
    let open_err =
        GooseDb::inspect_location(&path_trunc.to_string_lossy(), StorageCredentials::default())
            .err()
            .expect("truncated gen 2 file must fail, never roll back");
    assert_eq!(open_err.code, ErrorCode::DataCorruption);
    let append_err = GooseDb::append_batches(
        &path_trunc,
        "t",
        &second.schema,
        std::slice::from_ref(&second),
    )
    .expect_err("append onto truncated gen 2 file must fail, never truncate to gen 1");
    assert_eq!(append_err.code, ErrorCode::DataCorruption);
    assert_eq!(std::fs::metadata(&path_trunc).unwrap().len(), trunc_len);

    // 4. Writing a valid-CRC root into the wrong header slot MUST fail fatally on open and append,
    //    leaving file length untouched.
    let path_wrong_slot = dir.path().join("wrong-slot.goose");
    GooseDb::append_batches(
        &path_wrong_slot,
        "t",
        &first.schema,
        std::slice::from_ref(&first),
    )
    .unwrap();
    GooseDb::append_batches(
        &path_wrong_slot,
        "t",
        &second.schema,
        std::slice::from_ref(&second),
    )
    .unwrap();
    let ws_gen2 = inspect(&path_wrong_slot).root;
    let ws_len = std::fs::metadata(&path_wrong_slot).unwrap().len();
    let mut ws_raw = std::fs::read(&path_wrong_slot).unwrap();
    let right_slot = ws_gen2.slot() as usize;
    let wrong_slot = if right_slot == 0 { ROOT_BYTES } else { 0 };
    // Put gen 2's valid-CRC header bytes into the wrong slot and zero out the right slot + tail.
    let gen2_hdr = ws_gen2.encode(HEADER);
    ws_raw[wrong_slot..wrong_slot + ROOT_BYTES].copy_from_slice(&gen2_hdr);
    ws_raw[right_slot..right_slot + ROOT_BYTES].fill(0);
    let tail_pos = ws_raw.len() - ROOT_BYTES;
    ws_raw[tail_pos..].fill(0);
    std::fs::write(&path_wrong_slot, &ws_raw).unwrap();
    let open_err = GooseDb::inspect_location(
        &path_wrong_slot.to_string_lossy(),
        StorageCredentials::default(),
    )
    .err()
    .expect("valid-CRC root in wrong header slot must fail fatally");
    assert_eq!(open_err.code, ErrorCode::DataCorruption);
    let append_err = GooseDb::append_batches(
        &path_wrong_slot,
        "t",
        &second.schema,
        std::slice::from_ref(&second),
    )
    .expect_err("append onto wrong-slot root must fail without truncating");
    assert_eq!(append_err.code, ErrorCode::DataCorruption);
    assert_eq!(std::fs::metadata(&path_wrong_slot).unwrap().len(), ws_len);
}

fn inspect_err(path: &Path, context: &str) -> exn::Exn<IoError> {
    match GooseDb::inspect_location(&path.to_string_lossy(), StorageCredentials::default()) {
        Ok(_) => panic!("{context}: opened successfully"),
        Err(err) => err,
    }
}

#[test]
fn reader_that_observed_a_shorter_file_reopens_after_a_concurrent_commit() {
    let dir = tempfile::tempdir().unwrap();
    let path = std::fs::canonicalize(dir.path())
        .unwrap()
        .join("growing.goose");
    let first = ints(&[1]);
    GooseDb::append_batches(&path, "t", &first.schema, std::slice::from_ref(&first)).unwrap();
    // The reader takes the file length, then a writer commits before it reads the root slots.
    let (reader, len) = LocationReader::open_local(&path).unwrap();
    let second = ints(&[2]);
    GooseDb::append_batches(&path, "t", &second.schema, std::slice::from_ref(&second)).unwrap();
    let location = path.to_string_lossy().into_owned();
    let stale = GooseDb::inspect_reader(location, reader.clone(), len, Default::default());
    assert_eq!(
        stale
            .err()
            .expect("the new root points past the stale length")
            .code,
        ErrorCode::DataCorruption
    );
    let db = GooseDb::inspect_local(&path, reader, len.unwrap(), Default::default()).unwrap();
    assert_eq!(db.root.generation, 2);
    assert_eq!(
        scan(&db.open_table("t", Some("t")).unwrap()),
        vec![first, second]
    );
    // A file that did not change length still fails at once. The corrupted copy gets its own
    // inode (`db` keeps the old one open) so the process catalog cache cannot serve it.
    let mut raw = std::fs::read(&path).unwrap();
    raw[db.root.catalog_offset as usize] ^= 0xFF;
    let corrupted = dir.path().join("growing.goose.corrupt");
    std::fs::write(&corrupted, raw).unwrap();
    std::fs::rename(&corrupted, &path).unwrap();
    let (reader, len) = LocationReader::open_local(&path).unwrap();
    let err = GooseDb::inspect_local(&path, reader, len.unwrap(), Default::default())
        .err()
        .expect("corrupted catalog");
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn catalog_row_counts_must_match_their_stripes() {
    let dir = tempfile::tempdir().unwrap();
    let data = ints(&[1, 2, 3]);
    let create = |name: &str| {
        let path = dir.path().join(name);
        GooseDb::append_batches(&path, "t", &data.schema, std::slice::from_ref(&data)).unwrap();
        path
    };

    // A snapshot whose table understates its rows would certify a too-small row bound.
    let path = create("snapshot.goose");
    let mut owned = inspect(&path).catalog.materialize_owned().unwrap();
    owned.tables.get_mut("t").unwrap().total_rows = 2;
    publish_next_generation(&path, &encode_snapshot_fb(&owned).unwrap());
    let err = inspect_err(&path, "understated snapshot rows");
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(err.message.contains("claims 2 rows"), "{}", err.message);

    // An append delta must add exactly the rows its stripes hold.
    let append = |path: &Path, added_rows: u64| {
        let db = inspect(path);
        let owned = db.catalog.materialize_owned().unwrap();
        let table = &owned.tables["t"];
        let mut stripe = table.stripes[0].clone();
        stripe.stripe_id = table.next_stripe_id;
        let payload = encode_delta_fb(
            (db.root, db.chain),
            DeltaMutation::AppendStripes {
                table_name: "t",
                stripes: std::slice::from_ref(&stripe),
                delta_summaries: &table.column_summaries,
                added_rows,
                added_storage_bytes: stripe.columns[0].storage_bytes(),
            },
        )
        .unwrap()
        .expect("a one-delta chain stays below the checkpoint depth");
        publish_next_generation(path, &payload);
    };
    for (name, added_rows) in [
        ("zero.goose", 0),
        ("over.goose", 4),
        ("max.goose", u64::MAX),
    ] {
        let path = create(name);
        append(&path, added_rows);
        assert_eq!(
            inspect_err(&path, name).code,
            ErrorCode::DataCorruption,
            "added_rows = {added_rows}"
        );
    }
    let path = create("exact.goose");
    append(&path, 3);
    let db = inspect(&path);
    assert_eq!(db.catalog.tables["t"].total_rows, 6);
    assert_eq!(
        scan(&db.open_table("t", Some("t")).unwrap()),
        vec![data.clone(), data]
    );
}

#[test]
fn mistyped_stripe_bounds_fail_pruning_instead_of_dropping_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bounds.goose");
    let data = ints(&[1, 2, 3]);
    GooseDb::append_batches(&path, "t", &data.schema, std::slice::from_ref(&data)).unwrap();
    let mut owned = inspect(&path).catalog.materialize_owned().unwrap();
    // An Int32 bound on an Int64 column sorts after every Int64 literal by type tag alone.
    owned.tables.get_mut("t").unwrap().stripes[0].columns[0].min = Some(ScalarValue::Int32(1));
    publish_next_generation(&path, &encode_snapshot_fb(&owned).unwrap());
    let source = inspect(&path).open_table("t", Some("t")).unwrap();
    let filter = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(2)));
    let Err(err) = source.plan_morsels(None, std::slice::from_ref(&filter), READ_BATCH_ROWS) else {
        panic!("a mistyped bound is corruption, not a reason to skip the stripe");
    };
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(
        source
            .estimated_equality_rows("id", &ScalarValue::Int64(2))
            .is_none()
    );
}

#[test]
fn auto_compaction_uses_thresholds_and_preserves_pinned_readers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("automatic.goose");
    let live = ints(&[3, 5, 8]);
    let old = ints(&(0..5_000).collect::<Vec<_>>());
    GooseDb::append_batches(&path, "keep", &live.schema, std::slice::from_ref(&live)).unwrap();
    GooseDb::append_batches(&path, "drop", &old.schema, std::slice::from_ref(&old)).unwrap();
    let pinned = inspect(&path);
    GooseDb::drop_table(&path, "drop").unwrap();
    let before = inspect(&path).storage_stats();
    assert!(before.reclaimable_bytes > 0);
    assert!(
        compact_goose_db_if_needed(&path, &GooseAutoCompactPolicy::default())
            .unwrap()
            .is_none()
    );
    let policy = GooseAutoCompactPolicy {
        min_file_bytes: 0,
        min_reclaimable_bytes: 1,
        min_reclaimable_fraction: 0.0,
    };
    let compacted = compact_goose_db_if_needed(&path, &policy).unwrap().unwrap();
    assert_eq!(compacted.bytes_before, before.file_bytes);
    assert!(compacted.bytes_after < before.file_bytes);
    let after = inspect(&path);
    assert_eq!(after.storage_stats().catalog_delta_depth, 0);
    assert_eq!(after.storage_stats().generation, before.generation + 1);
    assert_eq!(scan(&after.open_table("keep", None).unwrap()), [live]);
    assert!(after.open_table("drop", Some("drop")).is_err());
    assert!(pinned.open_table("drop", Some("drop")).is_ok());
    assert!(
        compact_goose_db_if_needed(&path, &policy)
            .unwrap()
            .is_none()
    );
}

#[test]
fn native_column_options_validate_schema() {
    let schema = Schema::new(vec![
        Field::new("text", DataType::Utf8, true),
        Field::new("n", DataType::Null, true),
    ]);
    let mut empty = SinkOptions::default();
    empty
        .column_options
        .insert("text".into(), Default::default());
    for options in [
        empty,
        SinkOptions::new().with_column_encoding("text", "delta"),
        SinkOptions::new().with_column_encoding("n", "dictionary"),
        SinkOptions::new().with_column_compression("absent", "lz4"),
        SinkOptions::new().with_column_compression("text", "bogus"),
    ] {
        let err = GooseWriteOptions::from_sink_options(&options)
            .validate_for_schema(&schema)
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::InvalidSql);
    }
}

#[test]
fn native_reads_hidden_filter_before_payload_and_reopens_changed_generation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("late.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("body", DataType::Utf8, false),
    ]);
    let input = batch(
        &schema,
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Int64(3)],
            vec![
                ScalarValue::Utf8("a".repeat(4096)),
                ScalarValue::Utf8("b".repeat(4096)),
            ],
        ],
    );
    GooseDb::append_batches(&path, "records", &schema, std::slice::from_ref(&input)).unwrap();
    let db = inspect(&path);
    let source = db.open_table("records", None).unwrap();
    let rf = RuntimeFilter::from_i64_keys("id", &[2]);
    let (splits, _) = source
        .plan_morsels_with_runtime_filters(Some(&[1]), &[], &[rf], 1024)
        .unwrap();
    assert_eq!(splits.len(), 1);
    let staged = splits[0].downcast_custom::<GooseMorsel>().unwrap();
    let cols = source.morsel_columns(staged).unwrap();
    let limit = cols[staged.predicates[0].0].effective_bytes() as usize;
    let rejected = source.read_stripe(&splits[0], limit).unwrap();
    assert_eq!(rejected.num_rows, 0);
    let rf = RuntimeFilter::from_i64_keys("id", &[3]);
    let (splits, _) = source
        .plan_morsels_with_runtime_filters(Some(&[1]), &[], &[rf], 1024)
        .unwrap();
    let kept = source
        .read_stripe(&splits[0], usize::MAX)
        .unwrap()
        .compact();
    assert_eq!(kept.num_rows, 1);
    assert_eq!(kept.get_row(0), input.get_row(1)[1..]);
    GooseDb::append_batches(&path, "records", &schema, &[input]).unwrap();
    assert!(inspect(&path).root.generation > db.root.generation);
}

#[test]
fn root_feature_flags_prevent_rollback_and_enforce_ro_compat() {
    let dir = tempfile::tempdir().unwrap();
    let original = ints(&[10, 20, 30]);

    // 1. Latest generation (slot 1, gen 2) has unknown incompat_features -> MUST reject, NEVER
    //    silently roll back to gen 1 in slot 0!
    let incompat_path = dir.path().join("incompat.goose");
    GooseDb::append_batches(
        &incompat_path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .unwrap();
    let before = inspect(&incompat_path);
    let mut raw = std::fs::read(&incompat_path).unwrap();
    let mut gen2 = before.root;
    gen2.generation += 1;
    gen2.incompat_features = 1u64 << 0;
    let slot1 = gen2.slot() as usize;
    raw[slot1..slot1 + ROOT_BYTES].copy_from_slice(&gen2.encode(HEADER));
    std::fs::write(&incompat_path, &raw).unwrap();
    let err = GooseDb::inspect_location(
        &incompat_path.to_string_lossy(),
        StorageCredentials::default(),
    )
    .err()
    .expect("unknown incompat_features in slot 1 must fail and never roll back");
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(
        err.message
            .contains("Unsupported Goose incompatible feature"),
        "unexpected error: {}",
        err.message
    );

    // 2. Unknown version in slot 1 MUST NOT silently roll back to gen 1 in slot 0.
    let v99_slot1_path = dir.path().join("v99_slot1.goose");
    GooseDb::append_batches(
        &v99_slot1_path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .unwrap();
    let before = inspect(&v99_slot1_path);
    let mut raw = std::fs::read(&v99_slot1_path).unwrap();
    let mut gen2 = before.root;
    gen2.generation += 1;
    gen2.version = 99;
    let slot1 = gen2.slot() as usize;
    raw[slot1..slot1 + ROOT_BYTES].copy_from_slice(&gen2.encode(HEADER));
    std::fs::write(&v99_slot1_path, &raw).unwrap();
    let err = GooseDb::inspect_location(
        &v99_slot1_path.to_string_lossy(),
        StorageCredentials::default(),
    )
    .err()
    .expect("unknown version in slot 1 must fail and never roll back");
    assert!(err.message.contains("Unsupported Goose format version 99"));

    // 3. Non-zero reserved byte with valid CRC MUST fail as unsupported, never roll back.
    let resv_path = dir.path().join("reserved.goose");
    GooseDb::append_batches(
        &resv_path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .unwrap();
    let before = inspect(&resv_path);
    let mut raw = std::fs::read(&resv_path).unwrap();
    let mut gen2_hdr = before.root.encode(HEADER);
    gen2_hdr[HEADER.version + 3] = 0x01; // non-zero reserved byte
    let crc = crc32fast::hash(&gen2_hdr[..HEADER.crc]);
    gen2_hdr[HEADER.crc..HEADER.crc + 4].copy_from_slice(&crc.to_le_bytes());
    let slot1 = ROOT_BYTES;
    raw[slot1..slot1 + ROOT_BYTES].copy_from_slice(&gen2_hdr);
    std::fs::write(&resv_path, &raw).unwrap();
    let err =
        GooseDb::inspect_location(&resv_path.to_string_lossy(), StorageCredentials::default())
            .err()
            .expect("non-zero reserved bytes must fail as unsupported");
    assert!(err.message.contains("reserved bytes"));

    // 4. Unknown ro_compat_features -> read succeeds, write/append/drop rejected!
    let ro_path = dir.path().join("ro_compat.goose");
    GooseDb::append_batches(
        &ro_path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .unwrap();
    let before = inspect(&ro_path);
    let mut raw = std::fs::read(&ro_path).unwrap();
    let mut ro_root = before.root;
    ro_root.ro_compat_features = 1u64 << 3;
    let slot0 = ro_root.slot() as usize;
    let footer_start = (ro_root.committed_len - ROOT_BYTES as u64) as usize;
    raw[slot0..slot0 + ROOT_BYTES].copy_from_slice(&ro_root.encode(HEADER));
    raw[footer_start..footer_start + ROOT_BYTES].copy_from_slice(&ro_root.encode(FOOTER));
    std::fs::write(&ro_path, &raw).unwrap();
    // Reads work cleanly:
    let db_ro = inspect(&ro_path);
    assert_eq!(
        scan(&db_ro.open_table("t", None).unwrap()),
        std::slice::from_ref(&original)
    );
    // Append and drop are rejected:
    let append_err = GooseDb::append_batches(
        &ro_path,
        "t",
        &original.schema,
        std::slice::from_ref(&original),
    )
    .expect_err("append to ro_compat file must be rejected");
    assert_eq!(append_err.code, ErrorCode::InvalidSql);
    assert!(append_err.message.contains("read-only-compatible"));
    let drop_err =
        GooseDb::drop_table(&ro_path, "t").expect_err("drop on ro_compat file must be rejected");
    assert_eq!(drop_err.code, ErrorCode::InvalidSql);
}
