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

use std::time::Duration;

use super::sim::AsyncTokenBucket;
use super::*;

struct MemObjectStore {
    data: Bytes,
    metrics: ObjectStoreMetrics,
}

impl ObjectStore for MemObjectStore {
    fn file_len<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        let len = self.data.len() as u64;
        Box::pin(async move { Ok(len) })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        let data = self.data.clone();
        Box::pin(async move {
            self.metrics.get_requests.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .bytes_requested
                .fetch_add(len as u64, Ordering::Relaxed);
            self.metrics
                .bytes_transferred
                .fetch_add(len as u64, Ordering::Relaxed);
            let s = start as usize;
            let e = s + len;
            if e > data.len() {
                exn::bail!(IoError::transport("out of bounds"));
            }
            Ok(data.slice(s..e))
        })
    }

    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        Some(&self.metrics)
    }
}

#[test]
fn small_column_header_and_body_share_one_exact_range() {
    let store = Arc::new(MemObjectStore {
        data: Bytes::from_static(b"0123456789abcdef"),
        metrics: ObjectStoreMetrics::default(),
    });
    let reader = ObjectStoreChunkReader::new(store.clone(), "test", 16)
        .with_small_chunks([ByteRange::new(3, 5)].into_iter());
    let mut header = [0; 1];
    reader.get_read(3).unwrap().read_exact(&mut header).unwrap();
    assert_eq!(&header, b"3");
    assert_eq!(reader.clone().get_bytes(4, 4).unwrap().as_ref(), b"4567");
    assert_eq!(store.metrics.get_requests.load(Ordering::Relaxed), 1);
    assert_eq!(store.metrics.bytes_transferred.load(Ordering::Relaxed), 5);
    assert_eq!(reader.get_bytes(7, 3).unwrap().as_ref(), b"789");
    let mut tail = Vec::new();
    reader.get_read(7).unwrap().read_to_end(&mut tail).unwrap();
    assert_eq!(tail, b"789abcdef");
}

struct ShortReadStore {
    len: u64,
}

impl ObjectStore for ShortReadStore {
    fn file_len<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(self.len) })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move { Ok(Bytes::from(vec![0; len.saturating_sub(1)])) })
    }
}

#[test]
fn short_stripes_and_footers_return_errors() {
    let store: Arc<dyn ObjectStore> = Arc::new(ShortReadStore { len: 128 });
    let key = "virtual.parquet";
    for stripe_size_bytes in [0, 16] {
        assert!(io_runtime()
            .block_on(store.get_ranges_coalesced(
                key,
                &[ByteRange::new(0, 64)],
                CoalesceOptions {
                    stripe_size_bytes,
                    ..Default::default()
                },
            ))
            .is_err());
    }
    assert!(load_parquet_metadata_from_store(&store, key).is_err());
    let store: Arc<dyn ObjectStore> = Arc::new(MemObjectStore {
        data: Bytes::from_static(b"\x20\x00\x00\x00PAR1"),
        metrics: ObjectStoreMetrics::new(),
    });
    let error = load_parquet_metadata_from_store(&store, key).unwrap_err();
    assert!(error.message.contains("exceeds file size"), "{error}");
}

#[test]
fn valid_footer_larger_than_the_initial_tail_is_read_in_two_ranges() {
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let schema = Arc::new(parse_message_type("message test { REQUIRED INT32 value; }").unwrap());
    let metadata_value = "x".repeat(100_000);
    let properties = Arc::new(
        WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue::new(
                "large".into(),
                metadata_value.clone(),
            )]))
            .build(),
    );
    let data = SerializedFileWriter::new(Vec::new(), schema, properties)
        .unwrap()
        .into_inner()
        .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(MemObjectStore {
        data: data.into(),
        metrics: ObjectStoreMetrics::new(),
    });
    let (_, metadata) = load_parquet_metadata_from_store(&store, "large.parquet").unwrap();
    let entries = metadata.file_metadata().key_value_metadata().unwrap();
    assert_eq!(entries[0].value.as_deref(), Some(metadata_value.as_str()));
    assert_eq!(store.metrics().unwrap().snapshot().get_requests, 2);
}

#[test]
fn cancelled_request_preserves_live_metrics_across_reset() {
    use std::task::Context;
    use std::task::Waker;

    let store = SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 60_000.0,
        enable_cache: false,
        ..Default::default()
    });
    let metrics = store.metrics().unwrap();
    io_runtime().block_on(async {
        let mut read = store.get_range("virtual.parquet", 0, 32);
        assert!(read
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        assert_eq!(metrics.snapshot().inflight_current, 1);
        assert_eq!(metrics.snapshot().bytes_transferred, 0);

        metrics.reset();
        assert_eq!(metrics.snapshot().inflight_current, 1);
        drop(read);
        assert_eq!(metrics.snapshot().inflight_current, 0);
        assert_eq!(metrics.snapshot().bytes_transferred, 0);

        let limiter = AsyncTokenBucket::new(1.0);
        let mut transfer = Box::pin(limiter.transfer(60_000_000));
        assert!(transfer
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        let mut middle = Box::pin(limiter.transfer(60_000_000));
        let mut next = Box::pin(limiter.transfer(1));
        assert!(middle
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        assert!(next
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending());
        drop(middle);
        drop(transfer);
        tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
    });
}

#[test]
fn test_plan_coalesced_spans_edges() {
    let opts = CoalesceOptions {
        max_gap_bytes: 100,
        max_coalesced_bytes: 500,
        stripe_size_bytes: 250,
    };

    // Empty input
    let (spans, req, savings) = plan_coalesced_spans(&[], opts).unwrap();
    assert!(spans.is_empty());
    assert_eq!(req, 0);
    assert_eq!(savings, 0);

    // Zero-length only
    let (spans, req, savings) =
        plan_coalesced_spans(&[ByteRange::new(10, 0), ByteRange::new(20, 0)], opts).unwrap();
    assert!(spans.is_empty());
    assert_eq!(req, 0);
    assert_eq!(savings, 0);

    // Unsorted + duplicate + adjacent + gap split + max_coalesced cap + oversized single range
    let ranges = vec![
        ByteRange::new(2000, 700), // idx 0: oversized (> 500), preserved intact
        ByteRange::new(150, 100),  // idx 1: [150..250) merges with [0..100) (gap=50 <= 100)
        ByteRange::new(0, 100),    // idx 2: [0..100)
        ByteRange::new(150, 100),  // idx 3: duplicate of idx 1
        ByteRange::new(500, 100),  // idx 4: gap=250 > 100 -> new span [500..600)
        ByteRange::new(650, 400),  // idx 5: gap=50 <= 100, but 1050-500=550 > 500 -> split!
        ByteRange::new(10, 0),     // idx 6: zero-len
    ];
    let (spans, req, savings) = plan_coalesced_spans(&ranges, opts).unwrap();
    assert_eq!(req, 700 + 100 + 100 + 100 + 100 + 400);
    assert_eq!(spans.len(), 4);
    assert_eq!((spans[0].start, spans[0].end), (0, 250));
    assert_eq!((spans[1].start, spans[1].end), (500, 600));
    assert_eq!((spans[2].start, spans[2].end), (650, 1050));
    assert_eq!((spans[3].start, spans[3].end), (2000, 2700));
    // 6 non-empty ranges merged into 4 spans => 2 saved
    assert_eq!(savings, 2);

    // Verify striping splits the oversized 700-byte span into 250 + 250 + 200
    let stripes = split_span_stripes(2000, 2700, 250);
    assert_eq!(stripes, vec![(2000, 250), (2250, 250), (2500, 200)]);
}

#[test]
fn test_default_trait_get_ranges_coalesced_and_striping_fidelity() {
    let payload: Vec<u8> = (0..4096usize)
        .map(|i| ((i * 31 + 7) & 0xff) as u8)
        .collect();
    let store = MemObjectStore {
        data: Bytes::from(payload.clone()),
        metrics: ObjectStoreMetrics::new(),
    };
    let opts = CoalesceOptions {
        max_gap_bytes: 64,
        max_coalesced_bytes: 1024,
        stripe_size_bytes: 256,
    };
    let ranges = vec![
        ByteRange::new(300, 400), // merges with [0..260) -> [0..700), striped across 3 stripes!
        ByteRange::new(2000, 0),  // zero-len
        ByteRange::new(0, 260),   // starts at 0, straddles stripe 0/1 boundary at 256!
        ByteRange::new(300, 400), // duplicate
        ByteRange::new(1500, 600), // separate span [1500..2100), striped across 3 stripes!
    ];
    let out = io_runtime()
        .block_on(store.get_ranges_coalesced("mem", &ranges, opts))
        .unwrap();
    assert_eq!(out.len(), ranges.len());
    for (r, buf) in ranges.iter().zip(out.iter()) {
        let expected = &payload[r.start as usize..(r.start as usize + r.len)];
        assert_eq!(buf.as_ref(), expected);
    }
    let snap = store.metrics.snapshot();
    assert_eq!(snap.coalesced_ranges, 2); // 4 non-empty -> 2 spans
    assert_eq!(snap.striped_subrequests, 6); // 3 stripes + 3 stripes
    assert_eq!(snap.get_requests, 6);
}

#[test]
fn delegated_ranges_reuse_one_host_slot_without_double_charging() {
    struct Forward(crate::OpenDalObjectStore);
    impl ObjectStore for Forward {
        fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
            self.0.file_len(key)
        }
        fn get_range<'a>(
            &'a self,
            key: &'a str,
            start: u64,
            len: usize,
        ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
            self.0.get_range(key, start, len)
        }
    }
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let io = Arc::new(crate::IoGlobalContext::default().with_io_concurrency(1));
    host.set_extension(io.clone());
    let _host = host.enter();
    let tenant = goose_ir::TenantTag::new("decorator", 1).unwrap();
    let _tenant = tenant.enter();
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(2000)).enter();
    let path = std::env::temp_dir().join(crate::new_run_id());
    std::fs::write(&path, b"abcdefghijklmnop").unwrap();
    let store = Forward(crate::OpenDalObjectStore::new());
    let ranges = [ByteRange::new(0, 2), ByteRange::new(10, 2)];
    let data = block_on_io(io.read(
        &store,
        4,
        store.get_ranges_coalesced(
            path.to_str().unwrap(),
            &ranges,
            CoalesceOptions {
                max_gap_bytes: 0,
                ..Default::default()
            },
        ),
    ))
    .unwrap();
    assert_eq!(data, [Bytes::from_static(b"ab"), Bytes::from_static(b"kl")]);
    assert_eq!(store.0.metrics().unwrap().snapshot().get_requests, 2);
    assert_eq!(
        io.weighted_io
            .snapshot()
            .into_iter()
            .find(|row| row.tenant_id == "decorator")
            .unwrap()
            .completed_ops,
        1
    );
    assert_eq!(io.io_semaphore.available_permits(), 1);
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn cancelling_one_scan_drops_its_read_and_releases_the_slot() {
    use asyncband::semaphore::Semaphore;
    let flag = Arc::<AtomicBool>::default();
    let budget = goose_vector::ScanByteBudget::tracked_with_cancellation(None, Some(flag.clone()));
    let slot = Semaphore::new(1);
    let held = slot.acquire(1).await;
    let deadline = goose_vector::QueryDeadline::default();
    let stage = budget.with_stage_limit(Some(1024));
    let read = query_read(&stage, deadline, async move {
        let _permit = held;
        std::future::pending::<exn::Result<(), IoError>>().await
    });
    tokio::pin!(read);
    tokio::select! {
        result = &mut read => panic!("read finished before cancellation: {result:?}"),
        () = tokio::task::yield_now() => {}
    }
    assert_eq!(slot.available_permits(), 0);
    flag.store(true, Ordering::Release);
    let error = tokio::time::timeout(Duration::from_secs(1), read)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Cancelled);
    assert_eq!(slot.available_permits(), 1);
    assert!(query_read(&budget, deadline, async { Ok(()) })
        .await
        .is_err());
    let independent = goose_vector::ScanByteBudget::tracked(None);
    query_read(&independent, deadline, async {
        let _permit = slot.acquire(1).await;
        Ok(())
    })
    .await
    .unwrap();
}

/// Writes a small but not tiny Parquet object so length tests have room above and below.
fn write_rows(schema: Arc<parquet::schema::types::Type>) -> Vec<u8> {
    use parquet::file::writer::SerializedFileWriter;

    let mut writer = SerializedFileWriter::new(Vec::new(), schema, Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    while let Some(mut column) = group.next_column().unwrap() {
        let values: Vec<i32> = (0..2_000).collect();
        column
            .typed::<parquet::data_type::Int32Type>()
            .write_batch(&values, None, None)
            .unwrap();
        column.close().unwrap();
    }
    group.close().unwrap();
    writer.into_inner().unwrap()
}

/// Counts size probes (`file_len`) so a test can assert when a known length was used.
struct StatCountingStore {
    inner: Arc<dyn ObjectStore>,
    stats: Arc<AtomicU64>,
    gets: Arc<AtomicU64>,
}

impl ObjectStore for StatCountingStore {
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        self.stats.fetch_add(1, Ordering::Relaxed);
        self.inner.file_len(key)
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.inner.get_range(key, start, len)
    }
}

#[test]
fn a_known_length_skips_the_size_probe_and_an_unknown_one_probes_once() {
    use parquet::schema::parser::parse_message_type;

    let schema = Arc::new(parse_message_type("message test { REQUIRED INT32 value; }").unwrap());
    let data = write_rows(schema);
    let len = data.len() as u64;
    let inner: Arc<dyn ObjectStore> = Arc::new(MemObjectStore {
        data: data.into(),
        metrics: ObjectStoreMetrics::new(),
    });

    // Known length: read the footer from the recorded size, no probe.
    let stats = Arc::new(AtomicU64::new(0));
    let gets = Arc::new(AtomicU64::new(0));
    let store: Arc<dyn ObjectStore> = Arc::new(StatCountingStore {
        inner: Arc::clone(&inner),
        stats: Arc::clone(&stats),
        gets: Arc::clone(&gets),
    });
    let (file_len, _) =
        load_parquet_metadata_from_store_with_len(&store, "known.parquet", Some(len)).unwrap();
    assert_eq!(file_len, len);
    assert_eq!(
        stats.load(Ordering::Relaxed),
        0,
        "a known length must not probe the object"
    );
    assert_eq!(gets.load(Ordering::Relaxed), 1);

    // No recorded length (a manifest that stores 0 maps to None) means one probe.
    let stats = Arc::new(AtomicU64::new(0));
    let store: Arc<dyn ObjectStore> = Arc::new(StatCountingStore {
        inner,
        stats: Arc::clone(&stats),
        gets: Arc::new(AtomicU64::new(0)),
    });
    let (file_len, _) =
        load_parquet_metadata_from_store_with_len(&store, "known.parquet", None).unwrap();
    assert_eq!(file_len, len);
    assert_eq!(
        stats.load(Ordering::Relaxed),
        1,
        "an unknown length probes once"
    );
}

#[test]
fn a_recorded_length_that_disagrees_with_the_object_is_reported() {
    use parquet::schema::parser::parse_message_type;

    let schema = Arc::new(parse_message_type("message test { REQUIRED INT32 value; }").unwrap());
    let data: Bytes = write_rows(schema).into();
    let actual = data.len() as u64;
    let store: Arc<dyn ObjectStore> = Arc::new(MemObjectStore {
        data: data.clone(),
        metrics: ObjectStoreMetrics::new(),
    });

    assert!(
        actual > 512,
        "the fixture must be large enough to shorten: {actual}"
    );

    // Too small: the footer window starts past the real end of the file, so the
    // magic check fails. That is a corruption report about the bytes.
    let error =
        load_parquet_metadata_from_store_with_len(&store, "stale.parquet", Some(actual - 100))
            .unwrap_err();
    assert_eq!(
        error.code,
        goose_ir::ErrorCode::DataCorruption,
        "{}",
        error.message
    );
    assert!(
        error.message.contains("does not match the recorded length"),
        "{}",
        error.message
    );
    assert!(error.message.contains("stale.parquet"), "{}", error.message);

    // Too large: the range read runs past the object. Keeping Transport keeps
    // the retry policy intact; the message still points at the recorded length.
    let error =
        load_parquet_metadata_from_store_with_len(&store, "stale.parquet", Some(actual + 512))
            .unwrap_err();
    assert_eq!(
        error.code,
        goose_ir::ErrorCode::Transport,
        "{}",
        error.message
    );
    assert!(
        error.message.contains("recorded length"),
        "{}",
        error.message
    );
    assert!(
        error.message.contains(&(actual + 512).to_string()),
        "{}",
        error.message
    );
    assert!(error.message.contains("stale.parquet"), "{}", error.message);
}

/// Fails every range read with the error it was built from.
struct FailingStore {
    error: IoError,
}

impl ObjectStore for FailingStore {
    fn file_len<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(4096) })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _start: u64,
        _len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        let error = self.error.clone();
        Box::pin(async move { Err(exn::Exn::new(error)) })
    }
}

#[test]
fn a_cancelled_read_keeps_its_code_when_a_length_was_recorded() {
    let store: Arc<dyn ObjectStore> = Arc::new(FailingStore {
        error: IoError::new(goose_ir::ErrorCode::Cancelled, "query cancelled"),
    });
    let error = load_parquet_metadata_from_store_with_len(&store, "cancelled.parquet", Some(4096))
        .unwrap_err();
    assert_eq!(
        error.code,
        goose_ir::ErrorCode::Cancelled,
        "a cancelled read must stay cancellable: {}",
        error.message
    );
    assert!(!error.message.contains("does not match the recorded length"));

    // A deadline that expired surfaces as Timeout from the read path; a recorded
    // length must not rewrite it either.
    let store: Arc<dyn ObjectStore> = Arc::new(FailingStore {
        error: IoError::new(goose_ir::ErrorCode::Expired, "deadline expired"),
    });
    let error = load_parquet_metadata_from_store_with_len(&store, "deadline.parquet", Some(4096))
        .unwrap_err();
    assert_eq!(
        error.code,
        goose_ir::ErrorCode::Expired,
        "{}",
        error.message
    );
    assert!(!error.message.contains("does not match the recorded length"));
}
