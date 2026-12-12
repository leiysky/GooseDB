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

#![cfg(feature = "test-utils")]

#[path = "common/simulated_store.rs"]
mod simulated_store;

use std::time::Duration;

use goose_io::ByteRange;
use goose_io::CoalesceOptions;
use goose_io::ObjectStore;
use goose_io::SimulatedObjectStore;
use goose_io::SimulatedObjectStoreConfig;
use tokio::time::Instant;

fn object(data: &[u8]) -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), data).unwrap();
    file
}

const SEPARATE_GETS: CoalesceOptions = CoalesceOptions {
    max_gap_bytes: 0,
    max_coalesced_bytes: 0,
    stripe_size_bytes: 0,
};

#[tokio::test(start_paused = true)]
async fn repeated_range_skips_both_the_get_and_first_byte_delay() {
    let file = object(b"abcdefgh");
    let key = file.path().to_str().unwrap();
    let store = SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 40.0,
        enable_cache: true,
        ..simulated_store::unthrottled()
    });
    let start = Instant::now();
    assert_eq!(store.get_range(key, 1, 3).await.unwrap().as_ref(), b"bcd");
    assert_eq!(start.elapsed(), Duration::from_millis(40));
    let cached = Instant::now();
    assert_eq!(store.get_range(key, 1, 3).await.unwrap().as_ref(), b"bcd");
    assert_eq!(cached.elapsed(), Duration::ZERO);
    let metrics = store.metrics().unwrap().snapshot();
    assert_eq!((metrics.get_requests, metrics.cache_hits), (1, 1));
    assert_eq!(metrics.bytes_transferred, 3);
}

#[tokio::test(start_paused = true)]
async fn stripes_use_separate_streams_and_reassemble_in_order() {
    // Each of the six 10 kB stripes needs 10 ms at 1 MB/s.
    let data: Vec<_> = (0..60_000).map(|i| (i / 10_000) as u8).collect();
    let file = object(&data);
    let key = file.path().to_str().unwrap();
    let store = SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        per_stream_mb_s: 1.0,
        ..simulated_store::unthrottled()
    });
    let start = Instant::now();
    assert_eq!(store.get_range(key, 0, data.len()).await.unwrap(), data);
    assert_eq!(start.elapsed(), Duration::from_millis(60));
    store.metrics().unwrap().reset();
    let start = Instant::now();
    let output = store
        .get_ranges_coalesced(
            key,
            &[ByteRange::new(0, data.len())],
            CoalesceOptions {
                stripe_size_bytes: 10_000,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(output, [data]);
    assert_eq!(start.elapsed(), Duration::from_millis(10));
    let metrics = store.metrics().unwrap().snapshot();
    assert_eq!((metrics.get_requests, metrics.striped_subrequests), (6, 6));
    assert_eq!(metrics.max_inflight, 6);
    assert_eq!(metrics.inflight_current, 0);
}

#[tokio::test(start_paused = true)]
async fn concurrent_ranges_share_the_total_bandwidth() {
    let file = object(&[1; 8_000]);
    let store = SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        total_bandwidth_mb_s: 0.04,
        ..simulated_store::unthrottled()
    });
    let ranges: Vec<_> = (0..8).map(|i| ByteRange::new(i * 1000, 1000)).collect();
    let start = Instant::now();
    let output = store
        .get_ranges_coalesced(file.path().to_str().unwrap(), &ranges, SEPARATE_GETS)
        .await
        .unwrap();
    assert_eq!(output.len(), 8);
    assert_eq!(start.elapsed(), Duration::from_millis(200));
    let metrics = store.metrics().unwrap().snapshot();
    assert_eq!(metrics.get_requests, 8);
    assert_eq!(metrics.bytes_transferred, 8_000);
    assert_eq!(metrics.inflight_current, 0);
}

#[tokio::test(start_paused = true)]
async fn concurrency_limit_admits_three_requests_per_wave() {
    let file = object(b"abcdefghijkl");
    let store = SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 20.0,
        max_concurrency: 3,
        ..simulated_store::unthrottled()
    });
    let ranges: Vec<_> = (0..12).map(|i| ByteRange::new(i, 1)).collect();
    let start = Instant::now();
    let output = store
        .get_ranges_coalesced(file.path().to_str().unwrap(), &ranges, SEPARATE_GETS)
        .await
        .unwrap();
    assert_eq!(output.concat(), b"abcdefghijkl");
    assert_eq!(start.elapsed(), Duration::from_millis(80));
    let metrics = store.metrics().unwrap().snapshot();
    assert_eq!(metrics.get_requests, 12);
    assert_eq!(metrics.max_inflight, 3);
    assert_eq!(metrics.inflight_current, 0);
}
