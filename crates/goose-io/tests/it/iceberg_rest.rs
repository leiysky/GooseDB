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

use goose_io::LocationPolicy;
use goose_io::iceberg::rest_client::IcebergRestClient;
use goose_io::iceberg::rest_client::RestCatalogAuth;
use goose_io::mounts::MountSpec;
use goose_io::secrets::SecretRegistry;
use goose_ir::ErrorCode;

use super::common::TestDir;

async fn read_headers(sock: &mut tokio::net::TcpStream) -> String {
    use tokio::io::AsyncReadExt;
    let mut request = Vec::new();
    let mut chunk = [0u8; 4096];
    while !request.ends_with(b"\r\n\r\n") {
        let count = sock.read(&mut chunk).await.unwrap();
        assert!(count > 0 && request.len() + count <= 16384);
        request.extend_from_slice(&chunk[..count]);
    }
    String::from_utf8(request).unwrap()
}

async fn send_json(sock: &mut tokio::net::TcpStream, body: &str) {
    use tokio::io::AsyncWriteExt;
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len(),
    );
    sock.write_all(response.as_bytes()).await.unwrap();
    sock.shutdown().await.unwrap();
}

async fn listing_server(
    path: &'static str,
    pages: &'static [(&'static str, &'static str)],
) -> (IcebergRestClient, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = IcebergRestClient::new(format!("http://{}", listener.local_addr().unwrap()))
        .with_prefix("catalog");
    let server = tokio::spawn(async move {
        for (suffix, body) in pages {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_headers(&mut socket).await;
            assert_eq!(
                request.lines().next().unwrap(),
                format!("GET /v1/catalog/namespaces{path}{suffix} HTTP/1.1")
            );
            send_json(&mut socket, body).await;
        }
    });
    (client, server)
}

#[tokio::test]
async fn list_tables_visits_both_pages() {
    let (client, server) = listing_server("/sales/tables", &[
        ("", r#"{"identifiers":[{"namespace":["sales"],"name":"a"}],"next-page-token":"b +/%&?"}"#),
        ("?pageToken=b%20%2B%2F%25%26%3F", r#"{"identifiers":[{"namespace":["sales"],"name":"b"}]}"#),
    ]).await;
    let tables = client.list_tables("sales").await.unwrap();
    assert_eq!(
        tables.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
        ["a", "b"]
    );
    server.await.unwrap();
}

#[tokio::test]
async fn list_namespaces_continues_after_an_empty_page() {
    let (client, server) = listing_server(
        "",
        &[
            ("", r#"{"namespaces":[],"next-page-token":"first"}"#),
            (
                "?pageToken=first",
                r#"{"namespaces":[["db"]],"next-page-token":null}"#,
            ),
        ],
    )
    .await;
    assert_eq!(client.list_namespaces().await.unwrap(), [["db"]]);
    server.await.unwrap();
}

#[tokio::test]
async fn list_namespaces_rejects_token_cycles() {
    let (client, server) = listing_server(
        "",
        &[
            ("", r#"{"namespaces":[],"next-page-token":"a"}"#),
            ("?pageToken=a", r#"{"namespaces":[],"next-page-token":"b"}"#),
            ("?pageToken=b", r#"{"namespaces":[],"next-page-token":"a"}"#),
        ],
    )
    .await;
    assert_eq!(
        client.list_namespaces().await.unwrap_err().code,
        ErrorCode::DataCorruption
    );
    server.await.unwrap();
}

#[tokio::test]
async fn catalog_request_reads_current_token_file() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = TestDir::new("catalog_token");
    let path = dir.path().join("token");
    let client = IcebergRestClient::new(format!("http://{}", listener.local_addr().unwrap()))
        .with_prefix("catalog")
        .with_auth(RestCatalogAuth::BearerFile(path.clone()));
    let server = tokio::spawn(async move {
        for token in ["first-test-token", "second-test-token"] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_headers(&mut socket).await;
            assert!(request.starts_with("GET /v1/catalog/namespaces "));
            assert!(request.lines().any(|line| {
                line.eq_ignore_ascii_case(&format!("Authorization: Bearer {token}"))
            }));
            send_json(&mut socket, r#"{"namespaces":[]}"#).await;
        }
    });
    for token in ["first-test-token", "second-test-token"] {
        std::fs::write(&path, token).unwrap();
        assert!(client.list_namespaces().await.unwrap().is_empty());
    }
    server.await.unwrap();
}

#[tokio::test]
async fn lazily_discovers_and_reuses_catalog_prefix_override() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mount = MountSpec::new(
        format!("http://{}", listener.local_addr().unwrap()),
        Some("lake".into()),
        [("warehouse".into(), "warehouse / archived".into())],
        &LocationPolicy::default(),
    )
    .unwrap();
    let client = mount.rest_client(&SecretRegistry::default()).unwrap();
    let server = tokio::spawn(async move {
        for (path, body) in [
            (
                "/v1/config?warehouse=warehouse%20%2F%20archived",
                r#"{"overrides":{"prefix":"archive/v1"}}"#,
            ),
            (
                "/v1/archive%2Fv1/namespaces",
                r#"{"namespaces":[["events"]]}"#,
            ),
            (
                "/v1/archive%2Fv1/namespaces/events/tables",
                r#"{"identifiers":[]}"#,
            ),
        ] {
            let (mut sock, _) = listener.accept().await.unwrap();
            let request = read_headers(&mut sock).await;
            assert_eq!(
                request.lines().next().unwrap(),
                format!("GET {path} HTTP/1.1")
            );
            send_json(&mut sock, body).await;
        }
    });
    assert_eq!(
        client.list_namespaces().await.unwrap(),
        vec![vec!["events"]]
    );
    assert!(client.list_tables("events").await.unwrap().is_empty());
    server.await.unwrap();
}
