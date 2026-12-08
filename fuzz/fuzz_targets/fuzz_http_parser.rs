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

//! HTTP request framing and header parsing in the coordinator's HTTP server.
//!
//! The request parser is internal to `goose-control`, so each input is sent as raw bytes over
//! loopback to one long-lived `HttpControlServer`. The client then half-closes the connection and
//! expects the server to answer with an HTTP/1.1 response or close the connection within the
//! timeout. A panic on any server task aborts the process through the fuzzer's panic hook. The
//! seeded counterpart that calls the parser directly is
//! `mutated_requests_parse_or_fail_cleanly` in `crates/goose-control/src/http_protocol.rs`.

#![no_main]

use std::net::SocketAddr;
use std::sync::OnceLock;
use std::time::Duration;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::runtime::Runtime;

/// Longest a single request may take to be answered or closed.
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);

struct Server {
    runtime: Runtime,
    addr: SocketAddr,
}

fn server() -> &'static Server {
    static SERVER: OnceLock<Server> = OnceLock::new();
    SERVER.get_or_init(|| {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("fuzz runtime");
        let addr = runtime.block_on(async {
            let control = ControlPlane::new(ControlPlaneConfig {
                mode: "coordinator".into(),
                num_threads: 1,
                ..Default::default()
            });
            let server = HttpControlServer::bind("127.0.0.1:0", control)
                .await
                .expect("bind loopback HTTP server");
            let addr = server.local_addr();
            let (shutdown, guard) = asyncband::shutdown::new();
            // The server lives for the whole fuzzing process.
            std::mem::forget(shutdown);
            tokio::spawn(server.serve(guard.watch()));
            addr
        });
        Server { runtime, addr }
    })
}

libfuzzer_sys::fuzz_target!(|data: &[u8]| {
    let server = server();
    server.runtime.block_on(async {
        let mut stream = TcpStream::connect(server.addr)
            .await
            .expect("connect to loopback HTTP server");
        // The server may reject a request before reading all of it, so write errors are expected.
        let _ = stream.write_all(data).await;
        let _ = stream.shutdown().await;
        let mut response = Vec::new();
        let read = tokio::time::timeout(RESPONSE_TIMEOUT, stream.read_to_end(&mut response)).await;
        assert!(
            read.is_ok(),
            "server neither answered nor closed the connection"
        );
        assert!(
            response.is_empty() || response.starts_with(b"HTTP/1.1 "),
            "malformed response: {:?}",
            String::from_utf8_lossy(&response[..response.len().min(64)])
        );
    });
});
