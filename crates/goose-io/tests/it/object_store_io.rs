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

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use fastant::Instant;
use goose_io::io_runtime;
use goose_io::write_parquet_file;
use goose_io::ByteRange;
use goose_io::CoalesceOptions;
use goose_io::ObjectStore;
use goose_io::ObjectStoreScanMode;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetTableSource;
use goose_io::RuntimeFilter;
use goose_io::SimulatedObjectStore;
use goose_io::SimulatedObjectStoreConfig;
use goose_io::TableSource;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

fn temp_dir(name: &str) -> PathBuf {
    let dir =
        std::env::temp_dir().join(format!("goose_objstore_test_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

// Keep data pages outside the initial footer range in tests that observe
// on-demand GETs. Column chunk offsets remain relative to the file start.
fn with_nonresident_pages(path: &std::path::Path) -> bytes::Bytes {
    let mut bytes = std::fs::read(path).unwrap();
    let end = bytes.len();
    let metadata_len = u32::from_le_bytes(bytes[end - 8..end - 4].try_into().unwrap()) as usize;
    let footer = bytes.split_off(end - metadata_len - 8);
    bytes.resize(bytes.len() + 64 * 1024, 0);
    bytes.extend(footer);
    bytes.into()
}

fn write_test_parquet(path: &std::path::Path, num_rgs: usize, rows_per_rg: usize) -> Schema {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("key", DataType::Int64, false),
        Field::new("val", DataType::Float64, false),
        Field::new("tag", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, false),
    ]);

    let mut batches = Vec::with_capacity(num_rgs);
    for rg in 0..num_rgs {
        let mut ids = Vec::with_capacity(rows_per_rg);
        let mut keys = Vec::with_capacity(rows_per_rg);
        let mut vals = Vec::with_capacity(rows_per_rg);
        let mut tags = Vec::with_capacity(rows_per_rg);
        let mut payloads = Vec::with_capacity(rows_per_rg);

        for i in 0..rows_per_rg {
            let g = rg * rows_per_rg + i;
            ids.push(ScalarValue::Int64(g as i64));
            // Unsorted wide-span key across every RG (0..50_000) so zone maps don't prune RGs,
            // while key == 12_345 occurs ONLY once in RG 5 (i == 7).
            let k = if rg == 5 && i == 7 {
                12_345i64
            } else if i == 0 {
                0i64
            } else if i == 1 {
                50_000i64
            } else {
                let raw = ((g * 7919 + 13) % 49_999) as i64;
                if raw == 12_345 {
                    12_346
                } else {
                    raw
                }
            };
            keys.push(ScalarValue::Int64(k));
            vals.push(ScalarValue::Float64((g as f64) * 1.25));
            tags.push(ScalarValue::Utf8(format!("TAG_{:02}", g % 16)));
            payloads.push(ScalarValue::Utf8(format!(
                "PAYLOAD_RECORD_{g:08}_EXTRA_BYTES_FOR_BANDWIDTH_TEST_{:016x}",
                g.wrapping_mul(0x9e37_79b9)
            )));
        }

        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &ids).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &keys).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Float64, &vals).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Utf8, &tags).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Utf8, &payloads).unwrap()),
            ],
        )
        .unwrap();
        batches.push(batch);
    }

    write_parquet_file(path, &schema, &batches, rows_per_rg).unwrap();
    schema
}

fn collect_table_rows(
    src: &dyn TableSource,
    proj: Option<&[usize]>,
    filters: &[goose_ir::Expr],
    rfs: &[RuntimeFilter],
    morsel_size: usize,
) -> Vec<Vec<ScalarValue>> {
    let (morsels, _) = src
        .plan_morsels_with_runtime_filters(proj, filters, rfs, morsel_size)
        .unwrap();
    let mut rows = Vec::new();
    for m in &morsels {
        for b in src.read_morsel(m, 256).unwrap() {
            let compact = b.compact();
            for r in 0..compact.num_rows {
                rows.push(compact.get_row(r));
            }
        }
    }
    rows
}

#[test]
fn test_multistream_striping_beats_single_stream_cap() {
    let dir = temp_dir("striping");
    let file_path = dir.join("blob.bin");
    let size = 12 * 1024 * 1024; // 12 MiB
    let data: Vec<u8> = (0..size).map(|i| ((i * 131 + 17) & 0xff) as u8).collect();
    std::fs::write(&file_path, &data).unwrap();

    let store = SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 5.0,
        ttfb_jitter_ms: 0.0,
        p99_tail_ms: 0.0,
        p99_prob: 0.0,
        per_stream_mb_s: 30.0, // Single stream capped at 30 MB/s (~420 ms for 12 MiB)
        total_bandwidth_mb_s: 600.0, // NIC allows 20x higher aggregate BW
        max_concurrency: 16,
        enable_cache: false,
    });

    // 1. Single-stream get_range: must be capped by 30 MB/s (~424 ms)
    let file_key = file_path.to_string_lossy().into_owned();
    let t0 = Instant::now();
    let single = io_runtime()
        .block_on(store.get_range(&file_key, 0, size))
        .unwrap();
    let single_ms = t0.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(single.as_ref(), data.as_slice());
    assert!(
        single_ms >= 350.0,
        "Single stream should be capped near ~420ms, got {single_ms:.1}ms"
    );

    // 2. Multi-stream striped get_ranges_coalesced (2 MiB stripes => 6 parallel streams!)
    store.metrics().unwrap().reset();
    let opts = CoalesceOptions {
        max_gap_bytes: 128 * 1024,
        max_coalesced_bytes: 16 * 1024 * 1024,
        stripe_size_bytes: 2 * 1024 * 1024,
    };
    let t1 = Instant::now();
    let striped = io_runtime()
        .block_on(store.get_ranges_coalesced(&file_key, &[ByteRange::new(0, size)], opts))
        .unwrap();
    let striped_ms = t1.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(striped.len(), 1);
    assert_eq!(striped[0].as_ref(), data.as_slice());

    let snap = store.metrics().unwrap().snapshot();
    assert_eq!(snap.get_requests, 6);
    assert_eq!(snap.striped_subrequests, 6);
    assert!(
        snap.max_inflight >= 2,
        "Expected parallel stripes, max_inflight={}",
        snap.max_inflight
    );
    assert_eq!(snap.inflight_current, 0);
    assert!(
        striped_ms < single_ms * 0.5,
        "Multi-stream striping ({striped_ms:.1}ms) should beat single stream ({single_ms:.1}ms) by >2x"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_simulated_object_store_physics_ttfb_nic_concurrency_and_cache() {
    let dir = temp_dir("physics");
    let file_path = dir.join("phys.bin");
    let data: Vec<u8> = (0..8 * 1024 * 1024).map(|i| (i & 0xff) as u8).collect();
    std::fs::write(&file_path, &data).unwrap();

    // A. TTFB check
    let store_ttfb = SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 40.0,
        ttfb_jitter_ms: 0.0,
        p99_tail_ms: 0.0,
        p99_prob: 0.0,
        per_stream_mb_s: 0.0,
        total_bandwidth_mb_s: 0.0,
        max_concurrency: 16,
        enable_cache: true,
    });
    let file_key = file_path.to_string_lossy().into_owned();
    let t0 = Instant::now();
    let b1 = io_runtime()
        .block_on(store_ttfb.get_range(&file_key, 128, 64))
        .unwrap();
    let d1 = t0.elapsed();
    assert_eq!(b1.as_ref(), &data[128..192]);
    assert!(
        d1 >= Duration::from_millis(32),
        "Expected >=32ms TTFB, got {d1:?}"
    );

    // Cache hit check (must be nearly instant and increment cache_hits)
    let t_hit = Instant::now();
    let b2 = io_runtime()
        .block_on(store_ttfb.get_range(&file_key, 128, 64))
        .unwrap();
    assert_eq!(b2.as_ref(), &data[128..192]);
    let hit_budget = if cfg!(debug_assertions) {
        Duration::from_millis(200)
    } else {
        Duration::from_millis(20)
    };
    assert!(
        t_hit.elapsed() < hit_budget,
        "Expected cache hit < {hit_budget:?}, got {:?}",
        t_hit.elapsed()
    );
    let snap = store_ttfb.metrics().unwrap().snapshot();
    assert_eq!(snap.get_requests, 1);
    assert_eq!(snap.cache_hits, 1);

    // B. Aggregate NIC bandwidth cap check (8 x 1 MB = 8 MB at 40 MB/s NIC => >= 200 ms)
    let store_nic = SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 0.0,
        ttfb_jitter_ms: 0.0,
        p99_tail_ms: 0.0,
        p99_prob: 0.0,
        per_stream_mb_s: 500.0,     // fast individual stream
        total_bandwidth_mb_s: 40.0, // strict 40 MB/s aggregate NIC cap
        max_concurrency: 16,
        enable_cache: false,
    });
    let ranges: Vec<ByteRange> = (0..8)
        .map(|i| ByteRange::new((i * 1_000_000) as u64, 1_000_000))
        .collect();
    let t_nic = Instant::now();
    let out = io_runtime()
        .block_on(store_nic.get_ranges_coalesced(
            &file_key,
            &ranges,
            CoalesceOptions {
                max_gap_bytes: 0,
                max_coalesced_bytes: 0, // force 8 independent concurrent GETs
                stripe_size_bytes: 0,
            },
        ))
        .unwrap();
    let d_nic = t_nic.elapsed();
    assert_eq!(out.len(), 8);
    assert!(
        d_nic >= Duration::from_millis(175),
        "8 MB at 40 MB/s NIC cap should take >= 175ms, got {d_nic:?}"
    );
    let snap_nic = store_nic.metrics().unwrap().snapshot();
    assert_eq!(snap_nic.get_requests, 8);
    assert_eq!(snap_nic.bytes_transferred, 8_000_000);
    assert_eq!(snap_nic.inflight_current, 0);

    // C. Semaphore max_concurrency cap check (12 concurrent GETs, max_concurrency = 3)
    let store_conc = SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 20.0,
        ttfb_jitter_ms: 0.0,
        p99_tail_ms: 0.0,
        p99_prob: 0.0,
        per_stream_mb_s: 0.0,
        total_bandwidth_mb_s: 0.0,
        max_concurrency: 3,
        enable_cache: false,
    });
    let conc_ranges: Vec<ByteRange> = (0..12)
        .map(|i| ByteRange::new((i * 4096) as u64, 64))
        .collect();
    let t_conc = Instant::now();
    let out_c = io_runtime()
        .block_on(store_conc.get_ranges_coalesced(
            &file_key,
            &conc_ranges,
            CoalesceOptions {
                max_gap_bytes: 0,
                max_coalesced_bytes: 0,
                stripe_size_bytes: 0,
            },
        ))
        .unwrap();
    let d_conc = t_conc.elapsed();
    assert_eq!(out_c.len(), 12);
    let snap_c = store_conc.metrics().unwrap().snapshot();
    assert_eq!(snap_c.get_requests, 12);
    assert!(
        snap_c.max_inflight <= 3,
        "max_inflight={} exceeded semaphore cap 3",
        snap_c.max_inflight
    );
    assert_eq!(snap_c.inflight_current, 0);
    // 12 requests / 3 concurrent * 20ms >= 80ms
    assert!(
        d_conc >= Duration::from_millis(65),
        "12 GETs capped at concurrency 3 should take >= 65ms, got {d_conc:?}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_parquet_object_store_modes_selective_skip_limit_cancel_and_work_steal() {
    let dir = temp_dir("parquet_e2e");
    let file_path = dir.join("data.parquet");
    let _schema = write_test_parquet(&file_path, 10, 500);

    let store: Arc<dyn ObjectStore> =
        Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
            ttfb_ms: 15.0,
            ttfb_jitter_ms: 2.0,
            p99_tail_ms: 0.0,
            p99_prob: 0.0,
            per_stream_mb_s: 80.0,
            total_bandwidth_mb_s: 1250.0,
            max_concurrency: 64,
            enable_cache: false,
        }));

    let local_src = ParquetTableSource::open("t", vec![file_path.clone()]).unwrap();
    let opt_opts = ObjectStoreScanOptions {
        io_concurrency: 32,
        prefetch_morsels: 16,
        coalesce: CoalesceOptions::default(),
        mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
        ..Default::default()
    };
    let naive_opts = ObjectStoreScanOptions {
        mode: ObjectStoreScanMode::NaiveSerial,
        ..opt_opts.clone()
    };

    let opt_src = ParquetTableSource::open_with_object_store(
        "t",
        vec![file_path.clone()],
        Arc::clone(&store),
        opt_opts,
    )
    .unwrap();
    let naive_src = opt_src.with_object_store_options(naive_opts);

    // 1. Full scan with sub-RG morsels (250 rows/morsel => 20 morsels over 10 RGs)
    let local_all = collect_table_rows(&local_src, None, &[], &[], 250);
    assert_eq!(local_all.len(), 5000);

    store.metrics().unwrap().reset();
    let t_naive = Instant::now();
    let naive_all = collect_table_rows(&naive_src, None, &[], &[], 250);
    let naive_ms = t_naive.elapsed().as_secs_f64() * 1000.0;
    let naive_snap = store.metrics().unwrap().snapshot();
    assert_eq!(naive_all, local_all);

    store.metrics().unwrap().reset();
    let t_opt = Instant::now();
    let opt_all = collect_table_rows(&opt_src, None, &[], &[], 250);
    let opt_ms = t_opt.elapsed().as_secs_f64() * 1000.0;
    let opt_snap = store.metrics().unwrap().snapshot();
    assert_eq!(opt_all, local_all);

    // Naive reads 5 cols x 20 sub-RG morsels = 100 GETs; Optimized deduplicates by RG + coalesces
    // to ~10 GETs!
    assert!(
        opt_snap.get_requests * 4 <= naive_snap.get_requests,
        "Optimized GETs ({}) should be >=4x fewer than Naive GETs ({})",
        opt_snap.get_requests,
        naive_snap.get_requests
    );
    assert!(
        opt_ms < naive_ms * 0.4,
        "Optimized ({opt_ms:.1}ms) should be much faster than Naive ({naive_ms:.1}ms)"
    );

    // 2. Ultra-selective filter matching ONLY 1 row in RG 5 (key == 12_345, span 0..50_000 ->
    //    E[rows]=0.01 < 1.0)
    // Non-matching RGs (9 of 10) must NOT fetch the large `payload` column!
    let rf = RuntimeFilter::from_i64_keys("key", &[12_345]).with_selectivity(0.00002);
    let filters = vec![col("key").eq(lit(12_345_i64))];
    let local_sel = collect_table_rows(
        &local_src,
        Some(&[0, 2, 4]),
        &filters,
        std::slice::from_ref(&rf),
        500,
    );
    assert_eq!(local_sel.len(), 1);
    assert_eq!(local_sel[0][0], ScalarValue::Int64(5 * 500 + 7));

    store.metrics().unwrap().reset();
    let opt_sel = collect_table_rows(&opt_src, Some(&[0, 2, 4]), &filters, &[rf], 500);
    let sel_snap = store.metrics().unwrap().snapshot();
    assert_eq!(opt_sel, local_sel);
    // Selective scan should transfer WAY fewer bytes than full scan because 9 RGs skip payload!
    assert!(
        sel_snap.bytes_transferred * 2 < opt_snap.bytes_transferred,
        "Selective scan ({} B) should skip payload columns vs full scan ({} B)",
        sel_snap.bytes_transferred,
        opt_snap.bytes_transferred
    );

    // 3. Reverse-order work stealing with tiny prefetch window (prefetch_morsels = 2 over 10 RGs)
    // Must NEVER deadlock and must return identical rows!
    let small_win_src = opt_src.with_object_store_options(ObjectStoreScanOptions {
        io_concurrency: 4,
        prefetch_morsels: 2,
        coalesce: CoalesceOptions::default(),
        mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
        ..Default::default()
    });
    let (morsels_rev, _) = small_win_src
        .plan_morsels_with_runtime_filters(Some(&[0, 3]), &[], &[], 500)
        .unwrap();
    assert_eq!(morsels_rev.len(), 10);
    let mut rev_ids = Vec::new();
    for m in morsels_rev.into_iter().rev() {
        for b in small_win_src.read_morsel(&m, 256).unwrap() {
            let c = b.compact();
            for r in 0..c.num_rows {
                rev_ids.push(c.get_row(r)[0].clone());
            }
        }
    }
    assert_eq!(rev_ids.len(), 5000);

    // 4. Cancellation after reaching LIMIT: slow store, 10 RGs, prefetch_morsels = 2, read ONLY
    //    morsel 0 then drop rest!
    let slow_store: Arc<dyn ObjectStore> =
        Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
            ttfb_ms: 200.0,
            ttfb_jitter_ms: 0.0,
            p99_tail_ms: 0.0,
            p99_prob: 0.0,
            per_stream_mb_s: 80.0,
            total_bandwidth_mb_s: 1250.0,
            max_concurrency: 16,
            enable_cache: false,
        }));
    let cancel_src = ParquetTableSource::open_with_object_store(
        "t",
        vec![file_path.clone()],
        Arc::clone(&slow_store),
        ObjectStoreScanOptions {
            io_concurrency: 2,
            prefetch_morsels: 2,
            coalesce: CoalesceOptions::default(),
            mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
            ..Default::default()
        },
    )
    .unwrap();
    slow_store.metrics().unwrap().reset();
    {
        let (morsels, _) = cancel_src
            .plan_morsels_with_runtime_filters(Some(&[0, 4]), &[], &[], 500)
            .unwrap();
        assert_eq!(morsels.len(), 10);
        // Read ONLY the first morsel, then immediately drop all remaining morsels!
        let batches = cancel_src.read_morsel(&morsels[0], 128).unwrap();
        let rows_read: usize = batches.iter().map(|b| b.active_rows()).sum();
        assert_eq!(rows_read, 500);
        drop(morsels);
    }
    // Give tokio runtime a bounded moment to complete abort cleanup on loaded runners.
    for _ in 0..200 {
        if slow_store.metrics().unwrap().snapshot().inflight_current == 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let cancel_snap = slow_store.metrics().unwrap().snapshot();
    assert_eq!(
        cancel_snap.inflight_current, 0,
        "In-flight tasks must be cleaned up immediately on drop"
    );
    assert!(
        cancel_snap.get_requests < 8,
        "Early drop should cancel remaining prefetch GETs, got {}",
        cancel_snap.get_requests
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[derive(Default)]
struct CountingStore {
    local: bool,
    scan_reads: std::sync::Mutex<Vec<(u64, Vec<ByteRange>)>>,
    objects: std::collections::HashMap<String, bytes::Bytes>,
    reads: std::sync::Mutex<Vec<(String, ByteRange)>>,
}

impl ObjectStore for CountingStore {
    fn supports_local_replay(&self) -> bool {
        self.local
    }

    fn get_prefetch_ranges<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        planned_bytes: u64,
    ) -> goose_io::BoxFuture<'a, exn::Result<Vec<bytes::Bytes>, goose_io::IoError>> {
        self.scan_reads
            .lock()
            .unwrap()
            .push((planned_bytes, ranges.to_vec()));
        self.get_ranges_coalesced(key, ranges, opts)
    }

    fn file_len<'a>(
        &'a self,
        key: &'a str,
    ) -> goose_io::BoxFuture<'a, exn::Result<u64, goose_io::IoError>> {
        Box::pin(async move {
            self.objects
                .get(key)
                .map(|bytes| bytes.len() as u64)
                .ok_or_else(|| exn::Exn::new(goose_io::IoError::table_not_found("Object missing")))
        })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> goose_io::BoxFuture<'a, exn::Result<bytes::Bytes, goose_io::IoError>> {
        Box::pin(async move {
            let range = ByteRange::new(start, len);
            self.reads.lock().unwrap().push((key.to_owned(), range));
            let bytes = self
                .objects
                .get(key)
                .ok_or_else(|| goose_io::IoError::table_not_found("Object missing"))?;
            let end = range
                .end()
                .filter(|end| *end <= bytes.len() as u64)
                .ok_or_else(|| goose_io::IoError::transport("Invalid range"))?;
            Ok(bytes.slice(start as usize..end as usize))
        })
    }
}

#[test]
fn selective_local_demand_reads_share_the_prefetch_cache_decision() {
    let dir = temp_dir("demand_cache_decision");
    let path = dir.join("data.parquet");
    write_test_parquet(&path, 10, 500);
    let key = path.to_string_lossy().into_owned();
    let data = bytes::Bytes::from(std::fs::read(&path).unwrap());
    for local in [false, true] {
        let store = Arc::new(CountingStore {
            local,
            objects: [(key.clone(), data.clone())].into(),
            ..Default::default()
        });
        let backend: Arc<dyn ObjectStore> = store.clone();
        let (_, meta) = goose_io::load_parquet_metadata_from_store(&backend, &key).unwrap();
        let (offset, size) = meta.row_group(5).column(4).byte_range();
        let payload = ByteRange::new(offset, size as usize);
        let source = ParquetTableSource::open_with_object_store(
            "t",
            vec![path.clone()],
            backend,
            ObjectStoreScanOptions::default(),
        )
        .unwrap();
        let rows = collect_table_rows(
            &source,
            Some(&[0, 2, 4]),
            &[col("key").eq(lit(12_345_i64))],
            &[RuntimeFilter::from_i64_keys("key", &[12_345]).with_selectivity(0.00002)],
            500,
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], ScalarValue::Int64(2507));
        let requests = store.scan_reads.lock().unwrap();
        let planned = requests.first().unwrap().0;
        assert!(planned > 0);
        assert!(requests.iter().all(|(n, _)| *n == planned));
        assert_eq!(requests.iter().any(|(_, r)| r.contains(&payload)), local);
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn remote_boolean_fallback_reuses_footer_and_refetches_released_ticket() {
    let dir = temp_dir("bool_fallback");
    let path = dir.join("bool.parquet");
    let key = path.to_string_lossy().into_owned();
    let schema = Arc::new(Schema::new(vec![
        Field::new("flag", DataType::Boolean, true),
        Field::new("unused", DataType::Utf8, false),
    ]));
    let values = vec![
        ScalarValue::Boolean(true),
        ScalarValue::Null(DataType::Boolean),
        ScalarValue::Boolean(false),
    ];
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Boolean, &values).unwrap()),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8("first".into()),
                        ScalarValue::Utf8("second".into()),
                        ScalarValue::Utf8("third".into()),
                    ],
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    write_parquet_file(&path, &schema, &[batch], 3).unwrap();
    let bytes = with_nonresident_pages(&path);
    let store = Arc::new(CountingStore {
        objects: [(key.clone(), bytes)].into(),
        ..Default::default()
    });
    std::fs::remove_dir_all(&dir).unwrap();
    assert!(!path.exists());

    let store_dyn: Arc<dyn ObjectStore> = store.clone();
    let (_, meta) = goose_io::load_parquet_metadata_from_store(&store_dyn, &key).unwrap();
    let (start, len) = meta.row_group(0).column(0).byte_range();
    let expected_read = (key.clone(), ByteRange::new(start, len as usize));
    for mode in [
        ObjectStoreScanMode::NaiveSerial,
        ObjectStoreScanMode::AsyncPrefetchCoalesced,
    ] {
        let source = ParquetTableSource::open_with_object_store(
            "remote",
            vec![path.clone()],
            store_dyn.clone(),
            ObjectStoreScanOptions {
                mode,
                prefetch_morsels: 1,
                io_concurrency: 1,
                ..Default::default()
            },
        )
        .unwrap();
        store.reads.lock().unwrap().clear();
        let (morsels, _) = source
            .plan_morsels_with_runtime_filters(Some(&[0]), &[], &[], 3)
            .unwrap();
        assert_eq!(morsels.len(), 1);
        let duplicate = morsels[0].clone();
        for morsel in [&morsels[0], &duplicate] {
            let output: Vec<_> = source
                .read_morsel(morsel, 2)
                .unwrap()
                .iter()
                .flat_map(|batch| {
                    let rows = batch.compact();
                    (0..rows.num_rows).map(move |row| rows.get_row(row)[0].clone())
                })
                .collect();
            assert_eq!(output, values);
        }
        assert_eq!(
            *store.reads.lock().unwrap(),
            [expected_read.clone(), expected_read.clone()]
        );
    }
}

#[test]
fn local_and_remote_parquet_align_reordered_columns_and_fill_missing_values() {
    let dir = temp_dir("reordered");
    let paths = [dir.join("a.parquet"), dir.join("b.parquet")];
    for (path, names) in paths
        .iter()
        .zip([&["left", "right"][..], &["right", "new_col", "left"][..]])
    {
        let schema = Arc::new(Schema::new(
            names
                .iter()
                .map(|&name| Field::new(name, DataType::Int64, false))
                .collect(),
        ));
        let columns = names
            .iter()
            .enumerate()
            .map(|(index, _)| {
                Arc::new(
                    Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(index as i64 + 1)])
                        .unwrap(),
                )
            })
            .collect();
        let batch = RowVector::new(Arc::clone(&schema), columns).unwrap();
        write_parquet_file(path, &schema, &[batch], 1).unwrap();
    }
    let local = ParquetTableSource::open("evolved", paths.to_vec()).unwrap();
    let store = Arc::new(CountingStore {
        objects: paths
            .iter()
            .map(|path| {
                (
                    path.to_string_lossy().into_owned(),
                    std::fs::read(path).unwrap().into(),
                )
            })
            .collect(),
        ..Default::default()
    });
    let remote = ParquetTableSource::open_with_object_store(
        "evolved",
        paths.to_vec(),
        store,
        ObjectStoreScanOptions::default(),
    )
    .unwrap();
    for source in [local, remote] {
        assert_eq!(source.schema().field(2).name, "new_col");
        assert!(source.schema().field(2).nullable);
        let collect = |filters: &[goose_ir::Expr]| {
            let (morsels, stats) = source.plan_morsels(Some(&[2, 0, 1]), filters, 32).unwrap();
            let rows = morsels
                .iter()
                .flat_map(|m| source.read_morsel(m, 32).unwrap())
                .flat_map(|batch| {
                    let batch = batch.compact();
                    (0..batch.num_rows).map(move |row| batch.get_row(row))
                })
                .collect::<Vec<_>>();
            (rows, stats)
        };
        let first = vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
        ];
        let second = vec![
            ScalarValue::Int64(2),
            ScalarValue::Int64(3),
            ScalarValue::Int64(1),
        ];
        assert_eq!(collect(&[]).0, [first.clone(), second.clone()]);
        let is_null = goose_ir::Expr::IsNull(Box::new(col("new_col")));
        assert_eq!(collect(&[is_null]).0, [first]);
        let eq = col("new_col").eq(lit(2i64));
        let (rows, stats) = collect(&[eq]);
        assert_eq!(rows, [second]);
        assert_eq!(stats.pruned_files, 1);
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn projected_payload_windows_reuse_readers_and_stop_on_consumer_request() {
    let dir = temp_dir("payload_windows");
    let path = dir.join("wide.parquet");
    write_test_parquet(&path, 1, 4096);
    let local = ParquetTableSource::open("t", vec![path.clone()]).unwrap();
    let store = Arc::new(SimulatedObjectStore::new(
        SimulatedObjectStoreConfig::default(),
    ));
    let remote = ParquetTableSource::open_with_object_store(
        "t",
        vec![path],
        store.clone(),
        ObjectStoreScanOptions::default(),
    )
    .unwrap();
    let filter = goose_ir::col("id").gt(goose_ir::lit(37_i64));
    let expected = collect_table_rows(
        &local,
        Some(&[0, 4]),
        std::slice::from_ref(&filter),
        &[],
        8192,
    );
    for src in [&local, &remote] {
        for stop in [false, true] {
            store.metrics().unwrap().reset();
            let (splits, _) = src
                .plan_morsels_with_runtime_filters(
                    Some(&[0, 4]),
                    std::slice::from_ref(&filter),
                    &[],
                    8192,
                )
                .unwrap();
            let mut rows = Vec::new();
            let mut batches = 0;
            for m in splits {
                src.read_morsel_streaming(&m, 512, 2048, &mut |b| {
                    assert!(b.decoded_bytes() <= 2048);
                    batches += 1;
                    rows.extend((0..b.num_rows).map(|i| b.get_row(i)));
                    Ok(!stop)
                })
                .unwrap();
            }
            if stop {
                assert_eq!(batches, 1);
                assert_eq!(rows, expected[..rows.len()]);
            } else {
                assert!(batches > 50);
                assert_eq!(rows, expected);
            }
            assert!(store.metrics().unwrap().snapshot().get_requests < 12);
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn indexed_parquet_scan_fetches_only_pages_containing_surviving_rows() {
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = temp_dir("sparse_pages");
    let path = dir.join("indexed.parquet");
    let key = path.to_string_lossy().into_owned();
    let schema = Arc::new(
        parse_message_type("message root { REQUIRED INT64 id; REQUIRED BYTE_ARRAY payload; }")
            .unwrap(),
    );
    let properties = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(32)
            .set_write_batch_size(32)
            .build(),
    );
    let mut file =
        SerializedFileWriter::new(std::fs::File::create(&path).unwrap(), schema, properties)
            .unwrap();
    let mut rg = file.next_row_group().unwrap();
    let mut ids = rg.next_column().unwrap().unwrap();
    let ColumnWriter::Int64ColumnWriter(writer) = ids.untyped() else {
        unreachable!()
    };
    writer
        .write_batch(&(0..256_i64).collect::<Vec<_>>(), None, None)
        .unwrap();
    ids.close().unwrap();
    let mut payload = rg.next_column().unwrap().unwrap();
    let ColumnWriter::ByteArrayColumnWriter(writer) = payload.untyped() else {
        unreachable!()
    };
    let values = (0..256)
        .map(|i| {
            let mut bytes = vec![i as u8; 1024];
            bytes[1023] = 255 - i as u8;
            ByteArray::from(bytes)
        })
        .collect::<Vec<_>>();
    writer.write_batch(&values, None, None).unwrap();
    payload.close().unwrap();
    rg.close().unwrap();
    file.close().unwrap();

    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let rg = reader.metadata().row_group(0);
    assert!(rg.column(0).column_index_range().is_some());
    assert!(rg.column(1).offset_index_range().is_some());
    let (payload_start, payload_bytes) = rg.column(1).byte_range();
    let store = Arc::new(CountingStore {
        objects: [(key.clone(), std::fs::read(&path).unwrap().into())].into(),
        ..Default::default()
    });
    let remote = ParquetTableSource::open_keys_with_object_store(
        "indexed",
        vec![key],
        store.clone(),
        ObjectStoreScanOptions::default(),
    )
    .unwrap();
    let filter = col("id").eq(lit(5_i64)).or(col("id").eq(lit(252_i64)));
    for size in [256, 96] {
        store.reads.lock().unwrap().clear();
        let (morsels, _) = remote
            .plan_morsels(Some(&[1]), std::slice::from_ref(&filter), size)
            .unwrap();
        let cells = morsels
            .iter()
            .flat_map(|m| remote.read_morsel(m, 4).unwrap())
            .flat_map(|batch| {
                let batch = batch.compact();
                (0..batch.num_rows).map(move |i| batch.get_row(i)[0].clone())
            })
            .collect::<Vec<_>>();
        assert_eq!(
            cells,
            [
                ScalarValue::Binary(values[5].data().to_vec()),
                ScalarValue::Binary(values[252].data().to_vec()),
            ]
        );
        let reads = store.reads.lock().unwrap();
        assert!(!reads.is_empty());
        let transferred = reads.iter().map(|(_, range)| range.len).sum::<usize>() as u64;
        assert!(
            transferred * 2 < payload_bytes,
            "{reads:?}, {transferred} >= {payload_bytes}/2"
        );
        assert!(
            !reads.iter().any(|(_, range)| {
                let mid = payload_start + payload_bytes / 2;
                range.start <= mid && range.end().is_some_and(|end| mid < end)
            }),
            "{reads:?}"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

fn write_two_key_dictionary(path: &std::path::Path, rows: usize, page_rows: usize, run: usize) {
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let schema =
        Arc::new(parse_message_type("message root { REQUIRED BYTE_ARRAY code (UTF8); }").unwrap());
    let properties = Arc::new(
        WriterProperties::builder()
            .set_dictionary_enabled(true)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_data_page_row_count_limit(page_rows)
            .set_write_batch_size(page_rows)
            .build(),
    );
    let mut file =
        SerializedFileWriter::new(std::fs::File::create(path).unwrap(), schema, properties)
            .unwrap();
    let mut rg = file.next_row_group().unwrap();
    let mut column = rg.next_column().unwrap().unwrap();
    let ColumnWriter::ByteArrayColumnWriter(writer) = column.untyped() else {
        unreachable!()
    };
    let values = (0..rows)
        .map(|i| {
            ByteArray::from(if (i / run).is_multiple_of(2) {
                "alpha"
            } else {
                "zulu"
            })
        })
        .collect::<Vec<_>>();
    writer.write_batch(&values, None, None).unwrap();
    column.close().unwrap();
    rg.close().unwrap();
    file.close().unwrap();
}

#[test]
fn windowed_parquet_scan_retains_dictionary_across_callbacks() {
    let dir = temp_dir("window_dictionary");
    let path = dir.join("dict.parquet");
    write_two_key_dictionary(&path, 8192, 512, 1);
    let source = ParquetTableSource::open("dict", vec![path]).unwrap();
    let (splits, _) = source.plan_morsels(Some(&[0]), &[], 8192).unwrap();
    assert_eq!(splits.len(), 1);
    for stop in [false, true] {
        let mut count = 0;
        source
            .read_morsel_streaming(&splits[0], 128, 160 * 1024, &mut |batch| {
                assert!(batch.num_rows <= 128);
                assert!(matches!(batch.columns[0].as_ref(), Vector::Dictionary(_)));
                for i in 0..batch.num_rows {
                    let expected = if (count + i).is_multiple_of(2) {
                        "alpha"
                    } else {
                        "zulu"
                    };
                    assert_eq!(
                        batch.columns[0].get_scalar(i),
                        ScalarValue::Utf8(expected.into())
                    );
                }
                count += batch.num_rows;
                Ok(!stop)
            })
            .unwrap();
        assert_eq!(count, if stop { 128 } else { 8192 });
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn long_rle_page_uses_forward_reader_for_a_bounded_subrange() {
    let dir = temp_dir("long_rle_subrange");
    let path = dir.join("long.parquet");
    write_two_key_dictionary(&path, 131072, 131072, 4096);
    let source = ParquetTableSource::open("dict", vec![path]).unwrap();
    let (splits, _) = source.plan_morsels(Some(&[0]), &[], 131072).unwrap();
    let mut segment = splits[0]
        .downcast_custom::<goose_io::ParquetMorsel>()
        .unwrap()
        .clone();
    segment.start_row_in_rg = 4013;
    segment.num_rows = 8192;
    let mut row = segment.start_row_in_rg;
    source
        .read_morsel_streaming(
            &goose_io::IoMorsel::custom(segment),
            128,
            160 * 1024,
            &mut |batch| {
                assert!(matches!(batch.columns[0].as_ref(), Vector::Flat(_)));
                for i in 0..batch.num_rows {
                    let expected = if (row / 4096).is_multiple_of(2) {
                        "alpha"
                    } else {
                        "zulu"
                    };
                    assert_eq!(
                        batch.columns[0].get_scalar(i),
                        ScalarValue::Utf8(expected.into())
                    );
                    row += 1;
                }
                Ok(true)
            },
        )
        .unwrap();
    assert_eq!(row, 4013 + 8192);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn dictionary_first_probe_skips_all_data_pages_when_no_value_matches() {
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    let dir = temp_dir("dictionary_probe");
    let path = dir.join("dict.parquet");
    let key = path.to_string_lossy().into_owned();
    write_two_key_dictionary(&path, 8192, 512, 1);
    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    let col_meta = reader.metadata().row_group(0).column(0);
    let dict_start = col_meta.dictionary_page_offset().unwrap() as u64;
    let data_start = col_meta.data_page_offset() as u64;
    let (chunk_start, chunk_len) = col_meta.byte_range();
    let store = Arc::new(CountingStore {
        objects: [(key.clone(), with_nonresident_pages(&path))].into(),
        ..Default::default()
    });
    let source = ParquetTableSource::open_keys_with_object_store(
        "dictionary",
        vec![key.clone()],
        store.clone(),
        ObjectStoreScanOptions {
            mode: ObjectStoreScanMode::AsyncPrefetchCoalesced,
            coalesce: CoalesceOptions {
                max_gap_bytes: 0,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    store.reads.lock().unwrap().clear();
    let (morsels, _) = source
        .plan_morsels(Some(&[0]), &[col("code").eq(lit("missing"))], 8192)
        .unwrap();
    // Planning can fetch out-of-footer page indexes. It must leave all
    // dictionary and data pages untouched until the morsel is pulled.
    {
        let mut reads = store.reads.lock().unwrap();
        assert!(reads
            .iter()
            .all(|(_, r)| r.start >= chunk_start + chunk_len || r.end().unwrap() <= chunk_start));
        reads.clear();
    }
    assert_eq!(morsels.len(), 1);
    assert!(source.read_morsel(&morsels[0], 128).unwrap().is_empty());
    assert_eq!(
        store.reads.lock().unwrap().as_slice(),
        [(
            key,
            ByteRange::new(dict_start, (data_start - dict_start) as usize)
        )]
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn shared_object_admission_covers_footer_and_demand_reads() {
    use goose_ir::ErrorCode;
    use goose_ir::GlobalContext;
    use goose_ir::TenantTag;
    use goose_vector::QueryDeadline;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;

    let dir = temp_dir("shared_object_admission");
    let path = dir.join("events.parquet");
    write_test_parquet(&path, 10, 500);
    let host = GlobalContext::builder_from_host().build();
    let io = Arc::new(goose_io::IoGlobalContext::default().with_io_concurrency(1));
    host.set_extension(io.clone());
    let _host = host.enter();
    let tenant = TenantTag::new("probe", 1).unwrap();
    let _tenant = tenant.enter();
    let store: Arc<dyn ObjectStore> =
        Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
            ttfb_ms: 0.0,
            ttfb_jitter_ms: 0.0,
            p99_prob: 0.0,
            enable_cache: false,
            ..Default::default()
        }));
    let open = || {
        ParquetTableSource::open_with_object_store(
            "t",
            vec![path.clone()],
            store.clone(),
            ObjectStoreScanOptions {
                mode: ObjectStoreScanMode::NaiveSerial,
                ..Default::default()
            },
        )
    };
    let table = open().unwrap();
    let (splits, _) = table.plan_morsels(Some(&[0]), &[], 256).unwrap();
    let local = ParquetTableSource::open("local", vec![path.clone()]).unwrap();
    let (local_splits, _) = local.plan_morsels(Some(&[0]), &[], 256).unwrap();
    let slots = goose_io::prefetch::global_io_semaphore();
    let counter = || {
        io.weighted_io
            .snapshot()
            .into_iter()
            .find(|x| x.tenant_id == "probe")
            .unwrap()
            .completed_ops
    };
    let before = counter();
    store.metrics().unwrap().reset();
    {
        let _slot = slots.try_acquire(1).unwrap();
        let expire = || QueryDeadline::after_ms(Some(100)).enter();
        let footer_error = {
            let _deadline = expire();
            open().err().map(|e| e.code)
        };
        let footer_ops = counter() - before;
        let data_error = {
            let _deadline = expire();
            table.read_morsel(&splits[0], 256).err().map(|e| e.code)
        };
        let backend_gets = store.metrics().unwrap().snapshot().get_requests;
        let batches = local.read_morsel(&local_splits[0], 256).unwrap();
        let local_rows: usize = batches.iter().map(|batch| batch.num_rows).sum();
        let spill = goose_io::DiskSpillRuntime::new(&dir);
        let mut writer = spill.create_disk_spill_file("same_worker").unwrap();
        writer.write_batch(&batches[0]).unwrap();
        let run = writer.finish_disk().unwrap();
        assert_eq!(run.read_batch(0).unwrap().num_rows, batches[0].num_rows);
        assert_eq!(local_rows, 256);
        assert_eq!(
            (footer_error, data_error),
            (Some(ErrorCode::Cancelled), Some(ErrorCode::Cancelled))
        );
        assert_eq!(backend_gets, 0);
        assert_eq!(footer_ops, 0);
        assert_eq!(counter(), before);
    }
    let rows: usize = table
        .read_morsel(&splits[0], 256)
        .unwrap()
        .iter()
        .map(|v| v.num_rows)
        .sum();
    assert_eq!(rows, 256);
    assert_eq!(slots.available_permits(), 1);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn iceberg_prepares_snapshot_statistics_once_before_costing() {
    use datasketches::theta::ThetaSketchBuilder;
    use goose_io::IcebergTableSource;
    use goose_io::IcebergTableWriter;
    use goose_ir::stats::Estimate;
    use goose_ir::stats::Provenance;
    use serde_json::json;

    let dir = temp_dir("snapshot-statistics").canonicalize().unwrap();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let values = [
        ScalarValue::Int64(7),
        ScalarValue::Int64(9),
        ScalarValue::Int64(7),
        ScalarValue::Int64(9),
    ];
    let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![Arc::new(column)]).unwrap();
    IcebergTableWriter::write_table_v3(&dir, &schema, &[batch], None, 1024, &[]).unwrap();

    let mut objects = std::collections::HashMap::new();
    let mut metadata = serde_json::Value::Null;
    for entry in std::fs::read_dir(dir.join("metadata")).unwrap() {
        let path = entry.unwrap().path();
        let bytes = std::fs::read(&path).unwrap();
        if path.extension().is_some_and(|s| s == "json") {
            metadata = serde_json::from_slice(&bytes).unwrap();
        }
        objects.insert(path.to_str().unwrap().to_owned(), bytes::Bytes::from(bytes));
    }
    let snapshot = metadata["current-snapshot-id"].as_i64().unwrap();
    let id = metadata["schemas"][0]["fields"][0]["id"].as_i64().unwrap();
    let plain = dir.join("metadata/plain.json").to_str().unwrap().to_owned();
    objects.insert(
        plain.clone(),
        bytes::Bytes::from(serde_json::to_vec(&metadata).unwrap()),
    );

    let mut sketch = ThetaSketchBuilder::default().build().unwrap();
    sketch.update(7);
    sketch.update(9);
    let blob = sketch.compact(true).serialize();
    let declaration =
        json!({"type":"apache-datasketches-theta-v1","snapshot-id":snapshot,"fields":[id]});
    let key_for = |name: &str| dir.join("metadata").join(name).to_str().unwrap().to_owned();
    let mut add_file = |name: &str, footer_snapshot: i64| {
        let path = key_for(&format!("{name}.puffin"));
        let compressed = zstd::stream::encode_all(blob.as_slice(), 1).unwrap();
        let mut entry = declaration.clone();
        entry["snapshot-id"] = json!(footer_snapshot);
        entry["compression-codec"] = json!("zstd");
        entry["offset"] = json!(4);
        entry["length"] = json!(compressed.len());
        let json = serde_json::to_vec(&json!({"blobs":[entry]})).unwrap();
        let mut puffin = b"PFA1".to_vec();
        puffin.extend_from_slice(&compressed);
        let footer_start = puffin.len();
        puffin.extend_from_slice(b"PFA1");
        puffin.extend_from_slice(&json);
        puffin.extend_from_slice(&(json.len() as u32).to_le_bytes());
        puffin.extend_from_slice(&[0; 4]);
        puffin.extend_from_slice(b"PFA1");
        let file = json!({"snapshot-id":snapshot, "statistics-path":path,
            "file-size-in-bytes":puffin.len(),"file-footer-size-in-bytes":puffin.len()-footer_start,
            "blob-metadata":[declaration]});
        let mut stale = file.clone();
        stale["snapshot-id"] = json!(snapshot - 1);
        stale["statistics-path"] = json!("never-read.puffin");
        metadata["statistics"] = json!([stale, file]);
        let key = key_for(&format!("{name}.json"));
        objects.insert(path.clone(), bytes::Bytes::from(puffin));
        objects.insert(
            key.clone(),
            bytes::Bytes::from(serde_json::to_vec(&metadata).unwrap()),
        );
        (key, path)
    };
    let (stale_footer, stale_path) = add_file("stale-footer", snapshot - 1);
    let (key, path) = add_file("sketch", snapshot);
    metadata["statistics"][1]["statistics-path"] = json!("unavailable.puffin");
    let bad = key_for("bad.json");
    objects.insert(
        bad.clone(),
        bytes::Bytes::from(serde_json::to_vec(&metadata).unwrap()),
    );

    let store = Arc::new(CountingStore {
        objects,
        ..Default::default()
    });
    let open = |key: &str| {
        IcebergTableSource::open_with_store("t", key, None, store.clone(), Default::default())
            .unwrap()
    };
    let table = open(&key);
    assert!(table.column_stats("id").is_none());
    assert!(table.distinct_estimate("id").is_none());
    let list = metadata["snapshots"][0]["manifest-list"]
        .as_str()
        .unwrap()
        .strip_prefix("file://")
        .unwrap();
    let opened = store.reads.lock().unwrap().clone();
    assert!(opened.iter().all(|(k, _)| k == &key || k == list));
    {
        let _deadline = goose_vector::QueryDeadline::after_ms(Some(0)).enter();
        assert_eq!(
            table.prepare_statistics().unwrap_err().code,
            goose_ir::ErrorCode::Cancelled
        );
    }
    assert_eq!(*store.reads.lock().unwrap(), opened);
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| table.prepare_statistics().unwrap());
        }
    });
    let prepared = store.reads.lock().unwrap().clone();
    assert_eq!(prepared.iter().filter(|(k, _)| k == &path).count(), 3);
    assert_eq!(
        prepared
            .iter()
            .filter(|(k, _)| k.ends_with(".avro") && k != list)
            .count(),
        1
    );
    for _ in 0..64 {
        table.prepare_statistics().unwrap();
        assert_eq!(
            table.distinct_estimate("id"),
            Some(Estimate::Sketch {
                point: 2,
                interval: Some((2, 2)),
                source: Provenance::IcebergTheta { snapshot }
            })
        );
        assert_eq!(table.estimated_distinct_count("id"), Some(2));
        let bounds = table.column_stats("id").unwrap();
        assert_eq!(bounds.min_value, Some(ScalarValue::Int64(7)));
        assert_eq!(bounds.max_value, Some(ScalarValue::Int64(9)));
    }
    assert_eq!(*store.reads.lock().unwrap(), prepared);
    assert!(table.ignored_statistics().is_empty());
    let no_sketch = open(&plain);
    no_sketch.prepare_statistics().unwrap();
    assert_eq!(
        no_sketch.column_stats("id").unwrap().max_value,
        Some(ScalarValue::Int64(9))
    );
    assert!(matches!(
        no_sketch.distinct_estimate("id"),
        Some(Estimate::Upper { .. })
    ));
    let wrong_snapshot = open(&stale_footer);
    wrong_snapshot.prepare_statistics().unwrap();
    assert_eq!(
        wrong_snapshot.ignored_statistics(),
        ["puffin-missing-matching-blob"]
    );
    assert_eq!(
        wrong_snapshot.distinct_estimate("id"),
        no_sketch.distinct_estimate("id")
    );
    assert_eq!(
        store
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| k == &stale_path)
            .count(),
        2
    );
    let unavailable = open(&bad);
    unavailable.prepare_statistics().unwrap();
    assert!(matches!(
        unavailable.distinct_estimate("id"),
        Some(Estimate::Upper { .. })
    ));
    assert_eq!(unavailable.ignored_statistics(), ["puffin-read-failed"]);
    assert!(store
        .reads
        .lock()
        .unwrap()
        .iter()
        .all(|(k, _)| !k.ends_with("never-read.puffin")));
    std::fs::remove_dir_all(dir).unwrap();
}
