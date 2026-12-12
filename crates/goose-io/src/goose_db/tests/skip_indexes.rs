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

/// Serves one object from memory and counts length requests (HEAD) and GETs separately.
/// A suffix read counts as one GET, as it does on stores that serve `Range: bytes=-N`.
struct RootOpenStore {
    bytes: Bytes,
    suffix_reads: bool,
    heads: std::sync::atomic::AtomicUsize,
    gets: std::sync::atomic::AtomicUsize,
}

impl RootOpenStore {
    fn requests(&self) -> (usize, usize) {
        (
            self.heads.load(Ordering::SeqCst),
            self.gets.load(Ordering::SeqCst),
        )
    }
}

impl ObjectStore for RootOpenStore {
    fn file_len<'a>(
        &'a self,
        _key: &'a str,
    ) -> crate::object_store::BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move {
            self.heads.fetch_add(1, Ordering::SeqCst);
            Ok(self.bytes.len() as u64)
        })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        start: u64,
        len: usize,
    ) -> crate::object_store::BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            self.gets.fetch_add(1, Ordering::SeqCst);
            let start = start as usize;
            Ok(self.bytes.slice(start..start + len))
        })
    }

    fn try_read_suffix<'a>(
        &'a self,
        _key: &'a str,
        max_bytes: usize,
    ) -> crate::object_store::BoxFuture<'a, exn::Result<Option<(u64, Bytes)>, IoError>> {
        Box::pin(async move {
            if !self.suffix_reads {
                return Ok(None);
            }
            self.gets.fetch_add(1, Ordering::SeqCst);
            let start = self.bytes.len().saturating_sub(max_bytes);
            Ok(Some((self.bytes.len() as u64, self.bytes.slice(start..))))
        })
    }
}

fn hex_label(row: u64) -> String {
    // SplitMix64 keeps the strings deterministic and poorly compressible.
    let mut state = row.wrapping_add(0x9e37_79b9_7f4a_7c15);
    (0..4)
        .map(|_| {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            format!("{:016x}", z ^ (z >> 31))
        })
        .collect()
}

/// Writes table `t(id, label)` and returns its rows in write order.
fn write_hex_table(path: &Path, rows: usize, stripe_rows: Option<usize>) -> Vec<Vec<ScalarValue>> {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]);
    let ids: Vec<_> = (0..rows as i64).map(ScalarValue::Int64).collect();
    let labels: Vec<_> = (0..rows as u64)
        .map(|row| ScalarValue::Utf8(hex_label(row)))
        .collect();
    let data = batch(&schema, &[ids.clone(), labels.clone()]);
    let opts = GooseWriteOptions {
        stripe_rows,
        ..GooseWriteOptions::default()
    };
    let _lock = lock_sink_target(path).unwrap();
    write_table_local_locked(
        path,
        "t",
        &schema,
        SinkWriteMode::Append,
        Some(&opts),
        |file, target| {
            let mut writer = StripeWriter::new(&schema, target.prepare_options(&schema)?);
            target.push_batch(file, &mut writer, &data)?;
            target.flush_writer(file, &mut writer)
        },
    )
    .unwrap();
    ids.into_iter()
        .zip(labels)
        .map(|(id, label)| vec![id, label])
        .collect()
}

/// Opens `path` through a counting store and returns the (HEAD, GET) requests of the open.
fn remote_open_requests(
    path: &Path,
    suffix_reads: bool,
    expected: &[Vec<ScalarValue>],
) -> (usize, usize) {
    let store = Arc::new(RootOpenStore {
        bytes: Bytes::from(std::fs::read(path).unwrap()),
        suffix_reads,
        heads: Default::default(),
        gets: Default::default(),
    });
    let db = GooseDb::inspect_with_store("s3://bucket/root_open.goose", store.clone()).unwrap();
    let requests = store.requests();
    let source = db.open_table("t", None).unwrap();
    assert_eq!(scanned_rows(&source), expected);
    requests
}

#[test]
fn remote_open_reads_root_with_one_suffix_get() {
    let dir = tempfile::tempdir().unwrap();
    let footer_root = |path: &Path| {
        let bytes = std::fs::read(path).unwrap();
        match root_from_tail(&bytes, bytes.len() as u64) {
            RootDecode::Valid(root) => root,
            other => panic!("unexpected footer {other:?}"),
        }
    };

    // A file shorter than the tail: the suffix holds the whole object.
    let small = dir.path().join("small.goose");
    let small_rows = write_hex_table(&small, 16, None);
    assert!(std::fs::metadata(&small).unwrap().len() < REMOTE_TAIL_BYTES);
    // A file longer than the tail whose footer and catalog fit inside it.
    let large = dir.path().join("large.goose");
    let large_rows = write_hex_table(&large, 24_576, Some(512));
    assert_eq!(footer_root(&large).generation, 1);
    assert_eq!(inspect(&large).chain.depth, 0);
    assert!(std::fs::metadata(&large).unwrap().len() > REMOTE_TAIL_BYTES);
    assert!(footer_root(&large).compressed_len + (ROOT_BYTES as u64) < REMOTE_TAIL_BYTES);
    // The first table of a previously published empty file also opens from one tail.
    let wide = dir.path().join("wide_catalog.goose");
    GooseDb::open_or_create_local(&wide).unwrap();
    let wide_rows = write_hex_table(&wide, 2_000, Some(2));
    assert_eq!(footer_root(&wide).generation, 2);
    assert_eq!(inspect(&wide).chain.depth, 0);
    assert!(footer_root(&wide).compressed_len > 64 << 10);
    assert_eq!(remote_open_requests(&wide, true, &wide_rows), (0, 1));
    // Once the catalog exceeds the tail it needs one extra range GET.
    let mut catalog = inspect(&wide).catalog.materialize_owned().unwrap();
    catalog
        .metadata
        .insert("padding".into(), (0..10_000).map(hex_label).collect());
    publish_next_generation(&wide, &encode_snapshot_fb(&catalog).unwrap());
    assert!(footer_root(&wide).compressed_len > REMOTE_TAIL_BYTES);

    for (path, rows, catalog_gets) in [
        (&small, &small_rows, 0),
        (&large, &large_rows, 0),
        (&wide, &wide_rows, 1),
    ] {
        assert_eq!(
            local_rows_of(path),
            *rows,
            "local parity for {}",
            path.display()
        );
        assert_eq!(
            remote_open_requests(path, true, rows),
            (0, 1 + catalog_gets),
            "suffix open of {}",
            path.display()
        );
        assert_eq!(
            remote_open_requests(path, false, rows),
            (1, 1 + catalog_gets),
            "HEAD + range open of {}",
            path.display()
        );
    }
}

fn local_rows_of(path: &Path) -> Vec<Vec<ScalarValue>> {
    scanned_rows(&inspect(path).open_table("t", None).unwrap())
}

/// Rewrites the latest catalog with every column chunk passed through `edit`.
fn rewrite_chunk_metas(path: &Path, edit: impl Fn(&mut ColumnChunkMeta)) {
    let db = inspect(path);
    let mut owned = db.catalog.materialize_owned().unwrap();
    for table in owned.tables.values_mut() {
        for stripe in &mut table.stripes {
            for col in &mut stripe.columns {
                edit(col);
            }
        }
    }
    let fb_bytes = encode_snapshot_fb(&owned).unwrap();
    let mut out = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    out.seek(SeekFrom::End(0)).unwrap();
    let mut admitted = crate::local_io::AdmittedFile::new(out).unwrap();
    publish_local(&mut admitted, db.root.generation + 1, &fb_bytes).unwrap();
}

/// 8 pages of 4,096 rows. `cat` cycles through 16 dictionary values in every page, except that
/// rows `i % 64 == 5` of page 2 hold `c07x`, and rows `i % 97 == 3` are NULL.
fn page_dict_batch() -> (Schema, RowVector, Vec<Option<String>>) {
    let schema = Schema::new(vec![
        Field::new("cat", DataType::Utf8, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let n = 8 * 4_096;
    let cats: Vec<Option<String>> = (0..n)
        .map(|i| {
            if i % 97 == 3 {
                None
            } else if i / 4_096 == 2 && i % 64 == 5 {
                Some("c07x".to_string())
            } else {
                Some(format!("c{:02}", i % 16))
            }
        })
        .collect();
    let cat_values = cats
        .iter()
        .map(|c| match c {
            Some(s) => ScalarValue::Utf8(s.clone()),
            None => ScalarValue::Null(DataType::Utf8),
        })
        .collect();
    let vs = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let data = batch(&schema, &[cat_values, vs]);
    (schema, data, cats)
}

/// One stripe holding `page_dict_batch`.
fn page_dict_table(path: &Path) -> (Schema, Vec<Option<String>>) {
    let (schema, data, cats) = page_dict_batch();
    GooseDb::append_batches(path, "t", &schema, std::slice::from_ref(&data)).unwrap();
    (schema, cats)
}

/// Scans table `t` of `db` with `filters` through `read_morsel`, or through the morsel cursor
/// when `cursor`, and returns the number of selected rows and the scan's metrics.
fn dict_scan(
    db: &GooseDb,
    projection: Option<&[usize]>,
    filters: &[Expr],
    cursor: bool,
) -> (usize, GooseScanMetrics) {
    let src = db.open_table("t", None).unwrap();
    let (morsels, _) = src.plan_morsels(projection, filters, 4096).unwrap();
    let mut rows = 0;
    for m in &morsels {
        if !cursor {
            let batches = src.read_morsel(m, 4096).unwrap();
            rows += batches.iter().map(RowVector::active_rows).sum::<usize>();
            continue;
        }
        let mut cur = src
            .open_morsel_cursor(m, 4096, usize::MAX)
            .unwrap()
            .unwrap();
        loop {
            match cur.poll_next_batch().unwrap() {
                goose_vector::MorselPoll::Batch(b) => rows += b.active_rows(),
                goose_vector::MorselPoll::PendingIo { .. } => panic!("local cursor must not pend"),
                goose_vector::MorselPoll::Done => break,
            }
        }
    }
    (rows, src.scan_metrics())
}

#[test]
fn page_dict_bitmap_reads_only_pages_holding_selected_codes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("page_dict.goose");
    let (_, cats) = page_dict_table(&path);
    let needle_rows: Vec<ScalarValue> = (0..cats.len())
        .filter(|&i| cats[i].as_deref() == Some("c07x"))
        .map(|i| ScalarValue::Int64(i as i64))
        .collect();
    assert!(!needle_rows.is_empty());

    let db = inspect(&path);
    let col = db
        .catalog
        .table("t")
        .unwrap()
        .stripe(0)
        .unwrap()
        .column(0)
        .unwrap();
    let paged = col.paged_meta().unwrap();
    assert!(paged.dict.is_some());
    assert_eq!(paged.page_count, 8);
    // 17 dictionary codes x one byte per code for 8 pages.
    assert_eq!(
        col.page_dict_mask_span().map(|s| s.compressed_len),
        Some(17)
    );
    assert!(col.bloom_span().is_none());

    // Every page's zone map spans `c07x`, so only the bitmap can skip pages 0, 1 and 3..=7.
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    let src = db.open_table("t", None).unwrap();
    let (rows, _) = scan_values(&src, std::slice::from_ref(&eq), 1);
    assert_eq!(rows, needle_rows);
    let metrics = src.scan_metrics();
    assert_eq!((metrics.total_pages, metrics.pruned_pages), (8, 7));

    let in_list = Expr::InList {
        expr: Box::new(goose_ir::col("cat")),
        list: vec![utf8_lit("c07x"), utf8_lit("c99")],
        negated: false,
    };
    let src = db.open_table("t", None).unwrap();
    let (rows, _) = scan_values(&src, std::slice::from_ref(&in_list), 1);
    assert_eq!(rows, needle_rows);
    assert_eq!(src.scan_metrics().pruned_pages, 7);

    // A value present in every page skips nothing.
    let src = db.open_table("t", None).unwrap();
    let (rows, _) = scan_values(&src, &[goose_ir::col("cat").eq(utf8_lit("c03"))], 0);
    let expected = cats.iter().filter(|c| c.as_deref() == Some("c03")).count();
    assert_eq!(rows.len(), expected);
    assert_eq!(src.scan_metrics().pruned_pages, 0);
}

#[test]
fn null_selecting_predicates_never_skip_dictionary_pages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("page_dict_nulls.goose");
    let (_, cats) = page_dict_table(&path);
    let db = inspect(&path);
    let null_rows = cats.iter().filter(|c| c.is_none()).count();
    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();

    // `IS NULL` reads every page that holds a NULL and returns every NULL row.
    let src = db.open_table("t", None).unwrap();
    let is_null = goose_ir::is_null(goose_ir::col("cat"));
    let (rows, _) = scan_values(&src, std::slice::from_ref(&is_null), 0);
    assert_eq!(rows.len(), null_rows);
    assert!(rows.iter().all(ScalarValue::is_null));
    assert_eq!(src.scan_metrics().pruned_pages, 0);

    // Predicates that can select NULL are evaluated above the scan, which must return every row
    // they could select.
    let not_distinct = goose_ir::binary(
        goose_ir::col("cat"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        utf8_lit("c07x"),
    );
    let not_distinct_null = goose_ir::binary(
        goose_ir::col("cat"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        Expr::Literal(ScalarValue::Null(DataType::Utf8)),
    );
    let or_null = goose_ir::binary(
        goose_ir::col("cat").eq(utf8_lit("c07x")),
        goose_ir::BinaryOp::Or,
        goose_ir::is_null(goose_ir::col("cat")),
    );
    for filter in [not_distinct, not_distinct_null, or_null] {
        let src = db.open_table("t", None).unwrap();
        let (rows, _) = scan_values(&src, std::slice::from_ref(&filter), 0);
        let nulls = rows.iter().filter(|v| v.is_null()).count();
        let needles = rows
            .iter()
            .filter(|v| **v == ScalarValue::Utf8("c07x".into()))
            .count();
        assert_eq!((nulls, needles), (null_rows, needle_rows), "{filter:?}");
        assert_eq!(src.scan_metrics().pruned_pages, 0, "{filter:?}");
    }

    // `= c07x AND IS NOT NULL` rejects NULL and still skips the seven pages without the code.
    let src = db.open_table("t", None).unwrap();
    let filters = [
        goose_ir::col("cat").eq(utf8_lit("c07x")),
        Expr::IsNotNull(Box::new(goose_ir::col("cat"))),
    ];
    let (rows, _) = scan_values(&src, &filters, 0);
    assert_eq!(rows.len(), needle_rows);
    assert_eq!(src.scan_metrics().pruned_pages, 7);
}

/// Four stripes of 4,096 rows; stripe `s` holds `id = 8 * i + s` and `name = user-{id:06}`, so
/// every stripe's zone map spans the same range. Rows `i % 50 == 7` have a NULL name.
fn bloom_table(path: &Path) -> Schema {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    for s in 0..4i64 {
        let ids: Vec<i64> = (0..4_096).map(|i| 8 * i + s).collect();
        let names = ids
            .iter()
            .map(|&id| {
                if (id / 8) % 50 == 7 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("user-{id:06}"))
                }
            })
            .collect();
        let ids = ids.into_iter().map(ScalarValue::Int64).collect();
        let data = batch(&schema, &[ids, names]);
        GooseDb::append_batches(path, "u", &schema, std::slice::from_ref(&data)).unwrap();
    }
    schema
}

#[test]
fn full_size_unique_and_dictionary_stripe_blooms() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("full-stripe.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("cat", DataType::Utf8, false),
    ]);
    let rows = 131_072;
    let data = batch(
        &schema,
        &[
            (0..rows).map(|i| ScalarValue::Int64(i * 2)).collect(),
            (0..rows)
                .map(|i| ScalarValue::Utf8(format!("k{:02}", i % 32)))
                .collect(),
        ],
    );
    GooseDb::append_batches(&path, "t", &schema, &[data]).unwrap();
    let db = inspect(&path);
    let table = db.catalog.table("t").unwrap();
    assert_eq!(table.num_stripes(), 1);
    let stripe = table.stripe(0).unwrap();
    assert!(
        stripe
            .column(0)
            .unwrap()
            .bloom_span()
            .unwrap()
            .compressed_len
            > 32 << 10
    );
    let cat = stripe.column(1).unwrap();
    assert!(cat.paged_meta().unwrap().dict.is_some());
    assert_eq!(cat.bloom_span().unwrap().compressed_len, 8 + 2 * 32);
    let src = db.open_table("t", None).unwrap();
    for (name, present, absent) in [
        ("id", ScalarValue::Int64(2), ScalarValue::Int64(1)),
        (
            "cat",
            ScalarValue::Utf8("k01".into()),
            ScalarValue::Utf8("k00x".into()),
        ),
    ] {
        let eq = |v| goose_ir::col(name).eq(Expr::Literal(v));
        assert_eq!(scan_values(&src, &[eq(absent)], 0).1.pruned_files, 1);
        assert!(!scan_values(&src, &[eq(present)], 0).0.is_empty());
    }
}

#[test]
fn stripe_bloom_filters_skip_stripes_without_probed_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bloom.goose");
    bloom_table(&path);
    let db = inspect(&path);
    let table = db.catalog.table("u").unwrap();
    assert_eq!(table.num_stripes(), 4);
    for s in 0..4 {
        let stripe = table.stripe(s).unwrap();
        for c in 0..2 {
            let col = stripe.column(c).unwrap();
            assert!(col.paged_meta().unwrap().dict.is_none());
            assert!(col.bloom_span().is_some(), "stripe {s} column {c}");
            assert!(col.page_dict_mask_span().is_none());
        }
    }

    let id = |v: i64| Expr::Literal(ScalarValue::Int64(v));
    let cases = [
        (goose_ir::col("id").eq(id(8 * 100 + 2)), vec![802], 3),
        (
            Expr::InList {
                expr: Box::new(goose_ir::col("id")),
                list: vec![id(8 * 100 + 2), id(8 * 7 + 1), id(8 * 9 + 5)],
                negated: false,
            },
            vec![57, 802],
            2,
        ),
        (
            goose_ir::col("name").eq(utf8_lit("user-000803")),
            vec![803],
            3,
        ),
        (
            Expr::InList {
                expr: Box::new(goose_ir::col("name")),
                list: vec![utf8_lit("user-000016"), utf8_lit("user-000017")],
                negated: false,
            },
            vec![16, 17],
            2,
        ),
        // Inside every zone map but absent from all stripes.
        (goose_ir::col("id").eq(id(8 * 10 + 5)), vec![], 4),
    ];
    for (filter, expected, pruned) in cases {
        let src = db.open_table("u", None).unwrap();
        let (mut rows, stats) = scan_values(&src, std::slice::from_ref(&filter), 0);
        rows.sort_by_key(|v| v.as_integer());
        let expected: Vec<ScalarValue> = expected.into_iter().map(ScalarValue::Int64).collect();
        assert_eq!(rows, expected, "{filter:?}");
        assert_eq!(
            (stats.total_files, stats.pruned_files),
            (4, pruned),
            "{filter:?}"
        );
    }

    // NULL-selecting predicates never prune stripes by Bloom filter.
    let null_names = 4 * (0..4_096).filter(|i| i % 50 == 7).count();
    let or_null = goose_ir::binary(
        goose_ir::col("name").eq(utf8_lit("user-000803")),
        goose_ir::BinaryOp::Or,
        goose_ir::is_null(goose_ir::col("name")),
    );
    let not_distinct_null = goose_ir::binary(
        goose_ir::col("name"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        Expr::Literal(ScalarValue::Null(DataType::Utf8)),
    );
    for filter in [
        goose_ir::is_null(goose_ir::col("name")),
        or_null,
        not_distinct_null,
    ] {
        let src = db.open_table("u", None).unwrap();
        let (rows, stats) = scan_values(&src, std::slice::from_ref(&filter), 1);
        assert_eq!(
            rows.iter().filter(|v| v.is_null()).count(),
            null_names,
            "{filter:?}"
        );
        assert_eq!(stats.pruned_files, 0, "{filter:?}");
    }
}

/// Overwrites the bytes of every external Bloom filter in `path` with `corrupt` and, when
/// `reseal`, records the checksum of the new bytes in the catalog.
fn corrupt_bloom_bytes(path: &Path, corrupt: fn(&mut [u8]), reseal: bool) {
    let db = inspect(path);
    let mut image = std::fs::read(path).unwrap();
    let mut crcs = BTreeMap::new();
    let tv = db.catalog.table("u").unwrap();
    for s in 0..tv.num_stripes() {
        let stripe = tv.stripe(s).unwrap();
        for c in 0..stripe.num_columns() {
            let span = stripe.column(c).unwrap().bloom_span().unwrap();
            let bytes = &mut image
                [span.offset as usize..span.offset as usize + span.compressed_len as usize];
            corrupt(bytes);
            crcs.insert(span.offset, crc32fast::hash(bytes));
        }
    }
    std::fs::write(path, image).unwrap();
    if reseal {
        rewrite_chunk_metas(path, |col| {
            if let Some(span) = &mut col.bloom {
                span.crc32 = crcs[&span.offset];
            }
        });
    }
}

#[test]
fn disordered_skip_index_spans_fail_open() {
    use crate::goose_db::catalog_generated::goose::format as fb;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unordered.goose");
    let (schema, data, _) = page_dict_batch();
    for _ in 0..2 {
        GooseDb::append_batches(&path, "t", &schema, std::slice::from_ref(&data)).unwrap();
    }
    let catalog = inspect(&path).catalog.materialize_owned().unwrap();
    for bloom in [true, false] {
        let mut payload = encode_snapshot_fb(&catalog).unwrap();
        let seg = fb::root_as_catalog_segment(&payload).unwrap();
        let batch = seg.tables().unwrap().get(0).stripes().unwrap();
        let spans = if bloom {
            batch.bloom_spans()
        } else {
            batch.page_dict_mask_spans()
        }
        .unwrap();
        assert_eq!(spans.len(), 2);
        let start = spans.bytes().as_ptr() as usize - payload.as_ptr() as usize;
        let len = spans.bytes().len();
        payload[start..start + len].rotate_left(len / 2);
        publish_next_generation(&path, &payload);
        let db = inspect(&path);
        let table = db.catalog.table("t").unwrap();
        for s in 0..2 {
            let stripe = table.stripe(s).unwrap();
            if bloom {
                assert!(stripe.column(1).unwrap().bloom_span().is_none());
            } else {
                assert!(stripe.column(0).unwrap().page_dict_mask_span().is_none());
            }
        }
        let eq = goose_ir::col("v").eq(Expr::Literal(ScalarValue::Int64(42)));
        let src = db.open_table("t", None).unwrap();
        assert_eq!(
            scan_values(&src, &[eq], 1).0,
            vec![ScalarValue::Int64(42); 2]
        );
    }
}

#[test]
fn corrupt_skip_indexes_fail_open_without_dropping_rows() {
    /// Applies `edit` to the chunk's Bloom filter and page-level dictionary bitmap spans.
    fn spans(col: &mut ColumnChunkMeta, edit: impl Fn(&mut BlockSpan)) {
        for span in [&mut col.bloom, &mut col.page_dict_mask]
            .into_iter()
            .flatten()
        {
            edit(span);
        }
    }
    type Edit = fn(&mut ColumnChunkMeta);
    let edits: [(&str, Edit); 7] = [
        ("truncated", |c| {
            spans(c, |s| {
                s.compressed_len -= 1;
                s.uncompressed_len -= 1;
            })
        }),
        ("extended", |c| {
            spans(c, |s| {
                s.compressed_len += 32;
                s.uncompressed_len += 32;
            })
        }),
        ("shifted", |c| spans(c, |s| s.offset += 8)),
        ("bad-checksum", |c| spans(c, |s| s.crc32 ^= 1)),
        ("past-committed-data", |c| spans(c, |s| s.offset = 1 << 40)),
        ("offset-overflow", |c| spans(c, |s| s.offset = u64::MAX - 4)),
        ("removed", |c| {
            c.page_dict_mask = None;
            c.bloom = None;
        }),
    ];
    let check_bloom = |path: &Path, label: &str| {
        let db = inspect(path);
        let src = db.open_table("u", None).unwrap();
        let filter = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(802)));
        let (rows, stats) = scan_values(&src, std::slice::from_ref(&filter), 0);
        assert_eq!(rows, vec![ScalarValue::Int64(802)], "{label}");
        assert_eq!(stats.pruned_files, 0, "{label}");
    };
    for (label, edit) in edits {
        let dir = tempfile::tempdir().unwrap();
        let dict_path = dir.path().join("dict_corrupt.goose");
        let (_, cats) = page_dict_table(&dict_path);
        let bloom_path = dir.path().join("bloom_corrupt.goose");
        bloom_table(&bloom_path);
        rewrite_chunk_metas(&dict_path, edit);
        rewrite_chunk_metas(&bloom_path, edit);

        // Every edit leaves the bitmap absent, so no page is skipped and no row is lost.
        let db = inspect(&dict_path);
        let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
        let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
        for cursor in [false, true] {
            let (rows, metrics) = dict_scan(&db, None, std::slice::from_ref(&eq), cursor);
            assert_eq!(rows, needle_rows, "{label} cursor={cursor}");
            assert_eq!(metrics.pruned_pages, 0, "{label} cursor={cursor}");
        }
        check_bloom(&bloom_path, label);
    }

    // Bitmap bytes that no longer match their checksum read as absent. Trusted, the cleared
    // bitmap would skip every page and drop the matching rows.
    let dir = tempfile::tempdir().unwrap();
    let dict_path = dir.path().join("dict_bytes.goose");
    let (_, cats) = page_dict_table(&dict_path);
    let span = inspect(&dict_path)
        .catalog
        .table("t")
        .unwrap()
        .stripe(0)
        .unwrap()
        .column(0)
        .unwrap()
        .page_dict_mask_span()
        .unwrap();
    let mut image = std::fs::read(&dict_path).unwrap();
    image[span.offset as usize..][..span.compressed_len as usize].fill(0);
    std::fs::write(&dict_path, image).unwrap();
    let db = inspect(&dict_path);
    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    for cursor in [false, true] {
        let (rows, metrics) = dict_scan(&db, None, std::slice::from_ref(&eq), cursor);
        assert_eq!(rows, needle_rows, "cleared-bitmap cursor={cursor}");
        assert_eq!(metrics.pruned_pages, 0, "cleared-bitmap cursor={cursor}");
    }

    // Filter bytes that no longer match their checksum, and resealed bytes in an unknown format,
    // both read as absent filters. Either kind of filter with all bits clear would otherwise
    // reject every literal.
    type Corrupt = fn(&mut [u8]);
    let corruptions: [(&str, Corrupt, bool); 2] = [
        ("cleared-blocks", |b| b[8..].fill(0), false),
        (
            "resealed-unknown-version",
            |b| {
                b[0] = 0xEE;
                b[8..].fill(0);
            },
            true,
        ),
    ];
    for (label, corrupt, reseal) in corruptions {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bloom_bytes.goose");
        bloom_table(&path);
        corrupt_bloom_bytes(&path, corrupt, reseal);
        check_bloom(&path, label);
    }
}

/// Eight stripes of 8,192 rows. Row `i` of stripe `s` holds `v = 8 * i + s` as `id` (Int64),
/// `k32` (Int32), `day` (Date32) and `note = n{v:07}` (Utf8), so every stripe's zone maps span
/// the same range and each value lives in exactly one stripe.
fn external_bloom_table(path: &Path) -> GooseWriteSummary {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k32", DataType::Int32, false),
        Field::new("day", DataType::Date32, false),
        Field::new("note", DataType::Utf8, false),
    ]);
    let mut writer = GooseFileWriter::create(path).unwrap();
    let options = GooseWriteOptions {
        stripe_rows: Some(8_192),
        ..GooseWriteOptions::default()
    };
    let mut table = writer.begin_table("b", &schema, options, &[]).unwrap();
    for s in 0..8i64 {
        let values: Vec<i64> = (0..8_192).map(|i| 8 * i + s).collect();
        let small = |make: fn(i32) -> ScalarValue| {
            values.iter().map(|&v| make(v as i32)).collect::<Vec<_>>()
        };
        let columns = [
            values.iter().copied().map(ScalarValue::Int64).collect(),
            small(ScalarValue::Int32),
            small(ScalarValue::Date32),
            values
                .iter()
                .map(|v| ScalarValue::Utf8(format!("n{v:07}")))
                .collect(),
        ];
        table.write_batch(&batch(&schema, &columns)).unwrap();
    }
    table.finish().unwrap();
    writer.finish().unwrap()
}

#[test]
fn bloom_filters_live_in_the_data_area_after_their_stripe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("external_bloom.goose");
    let summary = external_bloom_table(&path);
    let db = inspect(&path);
    let tv = db.catalog.table("b").unwrap();
    assert_eq!(tv.num_stripes(), 8);
    let mut bloom_bytes = 0u64;
    for s in 0..tv.num_stripes() {
        let stripe = tv
            .stripe(s)
            .unwrap()
            .to_owned_meta(&tv.loc.ir_schema)
            .unwrap();
        // The stripe's filters are contiguous, in column order, right after its column chunks.
        let chunks_end = stripe
            .columns
            .iter()
            .flat_map(|c| {
                let p = &c.paged;
                [Some(p.page_index), p.dict, p.fsst, p.zstd_dict]
                    .into_iter()
                    .flatten()
                    .map(|b| b.offset + u64::from(b.compressed_len))
                    .chain([p.data_offset + p.data_len])
            })
            .max()
            .unwrap();
        let mut next = chunks_end;
        for (c, col) in stripe.columns.iter().enumerate() {
            let span = col.bloom.unwrap_or_else(|| panic!("stripe {s} column {c}"));
            assert_eq!(span.offset, next, "stripe {s} column {c}");
            assert!(col.paged.bloom_filter.is_none());
            next += u64::from(span.compressed_len);
            bloom_bytes += u64::from(span.compressed_len);
            assert_eq!(
                col.storage_bytes(),
                col.paged.storage_bytes() + u64::from(span.compressed_len)
            );
        }
        assert!(next <= db.root.catalog_offset);
    }
    // The catalog carries only the 32-byte spans.
    assert!(bloom_bytes > 250_000, "{bloom_bytes}");
    assert!(
        summary.catalog_uncompressed_bytes * 20 < bloom_bytes,
        "{} catalog bytes vs {bloom_bytes} Bloom bytes",
        summary.catalog_uncompressed_bytes
    );
}

#[test]
fn only_equality_and_in_predicates_read_bloom_filters() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lazy_bloom.goose");
    external_bloom_table(&path);
    let db = inspect(&path);
    let tv = db.catalog.table("b").unwrap();
    let column_bloom_bytes = |c: usize| -> u64 {
        (0..tv.num_stripes())
            .map(|s| {
                let span = tv
                    .stripe(s)
                    .unwrap()
                    .column(c)
                    .unwrap()
                    .bloom_span()
                    .unwrap();
                u64::from(span.compressed_len)
            })
            .sum()
    };

    // `COUNT(*)`, unfiltered and range-only scans plan without reading any filter.
    let lit = |v: ScalarValue| Expr::Literal(v);
    let range = goose_ir::binary(
        goose_ir::col("id"),
        goose_ir::BinaryOp::Lt,
        lit(ScalarValue::Int64(1_000)),
    );
    let not_eq = goose_ir::binary(
        goose_ir::col("k32"),
        goose_ir::BinaryOp::NotEq,
        lit(ScalarValue::Int32(3)),
    );
    for (projection, filters) in [
        (Some(&[][..]), vec![]),
        (None, vec![]),
        (None, vec![range]),
        (None, vec![not_eq]),
    ] {
        let src = db.open_table("b", None).unwrap();
        let (_, stats) = src.plan_morsels(projection, &filters, 4096).unwrap();
        assert_eq!(stats.pruned_files, 0, "{filters:?}");
        assert_eq!(src.scan_metrics().bytes_read, 0, "{filters:?}");
    }

    // Each probed literal lives in one stripe: the other seven are pruned after reading only
    // the probed column's filters.
    let v = 8 * 1_234 + 5;
    let in_list = |column: &str, values: Vec<ScalarValue>| Expr::InList {
        expr: Box::new(goose_ir::col(column)),
        list: values.into_iter().map(lit).collect(),
        negated: false,
    };
    let cases = [
        (goose_ir::col("id").eq(lit(ScalarValue::Int64(v))), 0, 7),
        (
            goose_ir::col("k32").eq(lit(ScalarValue::Int32(v as i32))),
            1,
            7,
        ),
        (
            goose_ir::col("day").eq(lit(ScalarValue::Date32(v as i32))),
            2,
            7,
        ),
        (
            goose_ir::col("note").eq(lit(ScalarValue::Utf8(format!("n{v:07}")))),
            3,
            7,
        ),
        (
            in_list(
                "k32",
                vec![ScalarValue::Int32(v as i32), ScalarValue::Int32(8 * 77 + 2)],
            ),
            1,
            6,
        ),
        (
            in_list(
                "day",
                vec![
                    ScalarValue::Date32(v as i32),
                    ScalarValue::Date32(8 * 77 + 2),
                ],
            ),
            2,
            6,
        ),
    ];
    for (filter, column, pruned) in cases {
        let src = db.open_table("b", None).unwrap();
        let (rows, stats) = scan_values(&src, std::slice::from_ref(&filter), column);
        assert_eq!(stats.pruned_files, pruned, "{filter:?}");
        assert_eq!(rows.len(), 8 - pruned, "{filter:?}");
        let planned = src.scan_metrics().bytes_read;
        assert!(planned >= column_bloom_bytes(column), "{filter:?}");
        // Planning reads filters; the surviving stripes add their column data.
        let src = db.open_table("b", None).unwrap();
        src.plan_morsels(None, std::slice::from_ref(&filter), 4096)
            .unwrap();
        assert_eq!(
            src.scan_metrics().bytes_read,
            column_bloom_bytes(column),
            "{filter:?}"
        );
    }

    // An equality on a value outside every zone map reads no filter.
    let src = db.open_table("b", None).unwrap();
    let (_, stats) = src
        .plan_morsels(
            None,
            &[goose_ir::col("id").eq(lit(ScalarValue::Int64(-5)))],
            4096,
        )
        .unwrap();
    assert_eq!(stats.pruned_files, 8);
    assert_eq!(src.scan_metrics().bytes_read, 0);
}

#[test]
fn page_dict_masks_live_in_the_data_area_after_their_stripe() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("external_page_dict.goose");
    page_dict_table(&path);
    let db = inspect(&path);
    let tv = db.catalog.table("t").unwrap();
    let stripe = tv
        .stripe(0)
        .unwrap()
        .to_owned_meta(&tv.loc.ir_schema)
        .unwrap();
    let (cat, v) = (&stripe.columns[0], &stripe.columns[1]);
    let span = cat.page_dict_mask.expect("bitmap span");
    assert!(v.page_dict_mask.is_none());
    assert!(cat.paged.page_dict_masks.is_none());

    // The bitmap immediately follows the column's page index (contiguous with `[dict ..
    // page_index]` for single-GET filtered metadata reads, yet outside the `[data ..
    // page_index]` window an unfiltered whole-column read covers) and matches its checksum.
    assert_eq!(
        span.offset,
        cat.paged.page_index.offset + u64::from(cat.paged.page_index.compressed_len)
    );
    assert!(span.offset + u64::from(span.compressed_len) <= v.paged.data_offset);
    assert!(span.offset + u64::from(span.compressed_len) <= db.root.catalog_offset);
    assert_eq!(
        check_coalesce_whole_col(&cat.paged),
        usize::try_from(cat.paged.storage_bytes()).ok()
    );
    assert_eq!(
        cat.storage_bytes(),
        cat.paged.storage_bytes() + u64::from(span.compressed_len)
    );
    let image = std::fs::read(&path).unwrap();
    let bitmap = &image[span.offset as usize..][..span.compressed_len as usize];
    span.verify(bitmap).unwrap();

    // The catalog carries the span but none of the bitmap bytes.
    let catalog = encode_snapshot_fb(&db.catalog.materialize_owned().unwrap()).unwrap();
    assert!(!catalog.windows(bitmap.len()).any(|w| w == bitmap));
}

#[test]
fn only_null_rejecting_dictionary_filters_read_page_dict_masks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lazy_page_dict.goose");
    let (_, cats) = page_dict_table(&path);
    // The same data without bitmap spans: a scan that never reads the bitmap reads the same
    // bytes from both files.
    let bare = dir.path().join("bare_page_dict.goose");
    std::fs::copy(&path, &bare).unwrap();
    rewrite_chunk_metas(&bare, |c| c.page_dict_mask = None);
    let (db, bare_db) = (inspect(&path), inspect(&bare));
    assert!(
        db.catalog
            .table("t")
            .unwrap()
            .stripe(0)
            .unwrap()
            .column(0)
            .unwrap()
            .page_dict_mask_span()
            .is_some()
    );

    let not_distinct = goose_ir::binary(
        goose_ir::col("cat"),
        goose_ir::BinaryOp::IsNotDistinctFrom,
        utf8_lit("c07x"),
    );
    let or_null = goose_ir::binary(
        goose_ir::col("cat").eq(utf8_lit("c07x")),
        goose_ir::BinaryOp::Or,
        goose_ir::is_null(goose_ir::col("cat")),
    );
    let v_range = goose_ir::binary(
        goose_ir::col("v"),
        goose_ir::BinaryOp::Lt,
        Expr::Literal(ScalarValue::Int64(10_000)),
    );
    // `COUNT(*)`, unfiltered scans, NULL-selecting predicates and filters on columns without a
    // dictionary never read the bitmap.
    let cases: [(Option<&[usize]>, Vec<Expr>); 6] = [
        (Some(&[][..]), vec![]),
        (None, vec![]),
        (None, vec![goose_ir::is_null(goose_ir::col("cat"))]),
        (None, vec![not_distinct]),
        (None, vec![or_null]),
        (None, vec![v_range]),
    ];
    for (projection, filters) in &cases {
        for cursor in [false, true] {
            let (rows, metrics) = dict_scan(&db, *projection, filters, cursor);
            let (bare_rows, bare_metrics) = dict_scan(&bare_db, *projection, filters, cursor);
            let label = format!("{filters:?} cursor={cursor}");
            assert_eq!(rows, bare_rows, "{label}");
            assert_eq!(metrics.bytes_read, bare_metrics.bytes_read, "{label}");
            assert_eq!(metrics.pruned_pages, bare_metrics.pruned_pages, "{label}");
        }
    }
    // `COUNT(*)` reads no column data at all.
    assert_eq!(dict_scan(&db, Some(&[][..]), &[], false).1.bytes_read, 0);

    // A NULL-rejecting equality or `IN` on the dictionary column loads the bitmap with the
    // column's metadata and skips the seven pages without a selected code.
    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    let in_list = Expr::InList {
        expr: Box::new(goose_ir::col("cat")),
        list: vec![utf8_lit("c07x"), utf8_lit("c99")],
        negated: false,
    };
    for filter in [eq, in_list] {
        for cursor in [false, true] {
            let label = format!("{filter:?} cursor={cursor}");
            let filters = std::slice::from_ref(&filter);
            let (rows, metrics) = dict_scan(&db, None, filters, cursor);
            assert_eq!(rows, needle_rows, "{label}");
            assert_eq!(
                (metrics.total_pages, metrics.pruned_pages),
                (8, 7),
                "{label}"
            );
            let (bare_rows, bare_metrics) = dict_scan(&bare_db, None, filters, cursor);
            assert_eq!(bare_rows, needle_rows, "{label}");
            assert_eq!(bare_metrics.pruned_pages, 0, "{label}");
        }
    }
}

#[test]
fn fragment_commit_relocates_page_dict_masks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fragments.goose");
    let (schema, data, cats) = page_dict_batch();
    let mut config = SinkConfig::new(&path);
    config.table_name = Some("t".into());
    config.format = SinkFormat::Goose;
    config.write_mode = SinkWriteMode::Append;
    config.goose_options = Some(GooseWriteOptions::default());
    let staging = staging_dir_for(&path, &new_run_id());
    let mut outcomes = Vec::new();
    for worker in 0..2 {
        let mut writer =
            DriverSinkWriter::new(config.clone(), schema.clone(), &staging, worker, 0).unwrap();
        writer.write_batch(&data).unwrap();
        outcomes.push(writer.finish().unwrap());
    }
    let summary = commit_sink(&config, &schema, outcomes).unwrap();
    assert_eq!(summary.rows_written, 2 * cats.len() as u64);

    // Each fragment stripe keeps a bitmap that matches its checksum at its new offset, right
    // after its column's relocated page index.
    let db = inspect(&path);
    let image = std::fs::read(&path).unwrap();
    let tv = db.catalog.table("t").unwrap();
    assert!(tv.num_stripes() >= 2);
    for s in 0..tv.num_stripes() {
        let stripe = tv
            .stripe(s)
            .unwrap()
            .to_owned_meta(&tv.loc.ir_schema)
            .unwrap();
        let span = stripe.columns[0]
            .page_dict_mask
            .unwrap_or_else(|| panic!("stripe {s}"));
        assert!(stripe.columns[1].page_dict_mask.is_none());
        let page_index = stripe.columns[0].paged.page_index;
        assert_eq!(
            span.offset,
            page_index.offset + u64::from(page_index.compressed_len),
            "stripe {s}"
        );
        span.verify(&image[span.offset as usize..][..span.compressed_len as usize])
            .unwrap();
    }

    let needle_rows = cats.iter().filter(|c| c.as_deref() == Some("c07x")).count();
    let eq = goose_ir::col("cat").eq(utf8_lit("c07x"));
    for cursor in [false, true] {
        let (rows, metrics) = dict_scan(&db, None, std::slice::from_ref(&eq), cursor);
        assert_eq!(rows, 2 * needle_rows, "cursor={cursor}");
        assert!(metrics.pruned_pages > 0, "cursor={cursor}");
    }
}
