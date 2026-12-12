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

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use asyncband::shutdown as async_shutdown;
use goose_io::ObjectStore;
use goose_io::OpenDalObjectStore;
use goose_io::caching::CacheSettings;
use goose_io::caching::CachingObjectStore;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use crate::common::TestDir;

#[tokio::test]
async fn unversioned_http_reads_bypass_cache_and_keep_query_parameters() {
    let cache_dir = TestDir::new("unversioned-http-cache");
    let cache_settings = CacheSettings {
        cache_disk_bytes: 32 << 20,
        cache_l1_bytes: 4 << 20,
        cache_memory_bytes: 96 << 20,
        ..Default::default()
    };
    let unv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let unv_addr = unv_listener.local_addr().unwrap();
    let (unv_shutdown, unv_guard) = async_shutdown::new();
    let unv_rx = unv_guard.watch();
    let unv_phase = Arc::new(AtomicUsize::new(0));
    let unv_phase_bg = Arc::clone(&unv_phase);
    let unv_handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = unv_rx.shutdown_requested() => break,
                Ok((mut sock, _)) = unv_listener.accept() => {
                    let phase = Arc::clone(&unv_phase_bg);
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 4096];
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let first = req.lines().next().unwrap_or("");
                        let mut parts = first.split_whitespace();
                        let method = parts.next().unwrap_or("");
                        let target = parts.next().unwrap_or("/");
                        let payload: &[u8] = if target.contains("?id=2") {
                            b"QUERY_TWO_PAYLOAD"
                        } else if phase.load(Ordering::SeqCst) == 0 {
                            b"AAAA1111"
                        } else {
                            b"BBBB2222"
                        };
                        let resp = if method == "HEAD" {
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                payload.len()
                            )
                        } else {
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                payload.len(),
                                std::str::from_utf8(payload).unwrap()
                            )
                        };
                        let _ = sock.write_all(resp.as_bytes()).await;
                        let _ = sock.shutdown().await;
                    });
                }
            }
        }
    });
    let unv_store = CachingObjectStore::open(
        cache_dir.path(),
        &cache_settings,
        Arc::new(OpenDalObjectStore::new()),
    )
    .await
    .unwrap();
    let unv_url_1 = format!("http://{unv_addr}/mutable?id=1");
    let unv_url_2 = format!("http://{unv_addr}/mutable?id=2");
    assert_eq!(
        unv_store.version(&unv_url_1).await.unwrap(),
        None,
        "Unversioned HTTP object without ETag/Last-Modified must return version=None"
    );
    let read_a = unv_store.get_range(&unv_url_1, 0, 8).await.unwrap();
    assert_eq!(read_a.as_ref(), b"AAAA1111");
    unv_phase.store(1, Ordering::SeqCst);
    let read_b = unv_store.get_range(&unv_url_1, 0, 8).await.unwrap();
    assert_eq!(
        read_b.as_ref(),
        b"BBBB2222",
        "Unversioned HTTP object must bypass persistent cache2"
    );
    let read_q2 = unv_store.get_range(&unv_url_2, 0, 17).await.unwrap();
    assert_eq!(read_q2.as_ref(), b"QUERY_TWO_PAYLOAD");

    unv_shutdown.request_shutdown();
    unv_handle.await.unwrap();
    unv_store.close_warm().await.unwrap();
}
