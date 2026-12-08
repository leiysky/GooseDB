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

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;

use serde::Serialize;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::http_server::percent_decode_path;
use crate::http_server::percent_decode_query;
use crate::ControlError;

pub(super) const MAX_HTTP_HEADER_BYTES: usize = 64 * 1024;
const MAX_HTTP_BODY_BYTES: usize = 16 * 1024 * 1024;
/// A declared `Content-Length` reserves at most this much before body bytes arrive. Larger
/// bodies grow as the peer actually sends them, so idle connections cannot claim the body limit.
const INITIAL_HTTP_BODY_CAPACITY: usize = 64 * 1024;

#[derive(Debug)]
pub(super) enum HttpFrameError {
    HeadersTooLarge,
    BodyTooLarge(usize),
    /// A large body arrived without the bearer credential its route requires.
    Unauthorized,
    BadRequest(String),
    Io(String),
}

impl HttpFrameError {
    pub(super) const fn http_status(&self) -> u16 {
        match self {
            Self::HeadersTooLarge => 431,
            Self::BodyTooLarge(_) => 413,
            Self::Unauthorized => 401,
            Self::BadRequest(_) | Self::Io(_) => 400,
        }
    }
}

impl fmt::Display for HttpFrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HeadersTooLarge => f.write_str("HTTP request headers too large"),
            Self::BodyTooLarge(len) => {
                write!(f, "HTTP body too large ({len} > {MAX_HTTP_BODY_BYTES})")
            }
            Self::Unauthorized => f.write_str("Bearer authorization required"),
            Self::BadRequest(msg) | Self::Io(msg) => f.write_str(msg),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Authority<'a> {
    host: &'a str,
    port: Option<u16>,
}

impl<'a> Authority<'a> {
    pub(super) fn parse(value: &'a str) -> Option<Self> {
        let (host, port) = if let Some(ip) = value.strip_prefix('[') {
            let (host, suffix) = ip.split_once(']')?;
            host.parse::<std::net::Ipv6Addr>().ok()?;
            (
                host,
                if suffix.is_empty() {
                    None
                } else {
                    Some(suffix.strip_prefix(':')?)
                },
            )
        } else {
            let (host, port) = value
                .split_once(':')
                .map_or((value, None), |(h, p)| (h, Some(p)));
            let name = host.strip_suffix('.').unwrap_or(host);
            if name.len() > 253
                || !name.split('.').all(|label| {
                    !label.is_empty()
                        && label.len() <= 63
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
            {
                return None;
            }
            (host, port)
        };
        let port = match port {
            Some(raw) if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) => {
                Some(raw.parse().ok()?)
            }
            Some(_) => return None,
            None => None,
        };
        Some(Self { host, port })
    }

    pub(super) fn matches_socket(self, local: std::net::SocketAddr) -> bool {
        if self.port.is_some_and(|port| port != local.port()) {
            return false;
        }
        let ip = local.ip().to_canonical();
        self.host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|host| host.to_canonical() == ip)
            || (ip.is_loopback()
                && (self.host.eq_ignore_ascii_case("localhost")
                    || matches!(self.host, "127.0.0.1" | "::1")))
    }

    pub(super) fn matches_origin(self, origin: &str) -> bool {
        let Some((scheme, authority)) = origin.split_once("://") else {
            return false;
        };
        let port = if scheme.eq_ignore_ascii_case("http") {
            80
        } else if scheme.eq_ignore_ascii_case("https") {
            443
        } else {
            return false;
        };
        Authority::parse(authority).is_some_and(|other| {
            self.host.eq_ignore_ascii_case(other.host)
                && self.port.unwrap_or(port) == other.port.unwrap_or(port)
        })
    }
}

pub(super) struct ParsedHttpRequest {
    pub(crate) method: String,
    pub(crate) path: String,
    pub(crate) query: HashMap<String, String>,
    pub(crate) headers: HashMap<String, String>,
    pub(crate) body: Vec<u8>,
    pub(crate) keep_alive: bool,
    /// HTTP/1.0 peers cannot decode chunked transfer coding.
    pub(crate) http_11: bool,
}

/// Reads one request. `refuses_credential(path, authorization)` reports whether the route
/// rejects the presented credential without further I/O; such requests are refused before a
/// large body is read.
pub(super) async fn read_http_request(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
    refuses_credential: impl FnOnce(&str, Option<&str>) -> bool,
) -> Result<Option<ParsedHttpRequest>, HttpFrameError> {
    let mut tmp = [0u8; 4096];

    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            if pos + 4 > MAX_HTTP_HEADER_BYTES {
                return Err(HttpFrameError::HeadersTooLarge);
            }
            break pos;
        }
        if buf.len() >= MAX_HTTP_HEADER_BYTES {
            return Err(HttpFrameError::HeadersTooLarge);
        }
        let n = stream
            .read(&mut tmp)
            .await
            .map_err(|e| HttpFrameError::Io(format!("HTTP read error: {e}")))?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(HttpFrameError::Io(
                "Unexpected EOF while reading HTTP headers".into(),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    };

    let header_text = std::str::from_utf8(&buf[..header_end])
        .map_err(|_| HttpFrameError::BadRequest("Invalid UTF-8 in HTTP headers".into()))?;
    let mut lines = header_text.split("\r\n");
    let req_line = lines
        .next()
        .ok_or_else(|| HttpFrameError::BadRequest("Missing HTTP request line".into()))?;
    let mut req_parts = req_line.split(' ');
    let method = req_parts
        .next()
        .ok_or_else(|| HttpFrameError::BadRequest("Missing HTTP method".into()))?
        .to_ascii_uppercase();
    let target = req_parts
        .next()
        .ok_or_else(|| HttpFrameError::BadRequest("Missing HTTP target".into()))?;
    let version = req_parts.next();
    let is_http_11 = version == Some("HTTP/1.1");
    if method.is_empty()
        || !method.bytes().all(is_header_name_byte)
        || !target.starts_with('/')
        || !target.bytes().all(|b| b.is_ascii_graphic() && b != b'#')
        || !matches!(version, Some("HTTP/1.0" | "HTTP/1.1"))
        || req_parts.next().is_some()
    {
        return Err(HttpFrameError::BadRequest(
            "Invalid HTTP request line".into(),
        ));
    }

    let (raw_path_str, raw_query_str) = match target.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (target, None),
    };
    let raw_path = raw_path_str.to_owned();

    let path = percent_decode_path(&raw_path);
    let mut query = HashMap::new();
    if let Some(qs) = raw_query_str {
        for pair in qs.split('&') {
            if pair.is_empty() {
                continue;
            }
            match pair.split_once('=') {
                Some((k, v)) => {
                    query.insert(percent_decode_query(k), percent_decode_query(v));
                }
                None => {
                    query.insert(percent_decode_query(pair), String::new());
                }
            }
        }
    }

    let mut headers = HashMap::new();
    for line in lines {
        let (key, val) = line
            .split_once(':')
            .ok_or_else(|| HttpFrameError::BadRequest("Malformed HTTP header".into()))?;
        if key.is_empty()
            || !key.bytes().all(is_header_name_byte)
            || !val.bytes().all(|b| b == b'\t' || (b >= b' ' && b != 127))
        {
            return Err(HttpFrameError::BadRequest("Invalid HTTP header".into()));
        }
        let key = key.to_ascii_lowercase();
        if matches!(
            key.as_str(),
            "authorization" | "host" | "origin" | "content-type" | "content-length"
        ) && headers.contains_key(&key)
        {
            return Err(HttpFrameError::BadRequest(format!("Duplicate HTTP {key}")));
        }
        if matches!(key.as_str(), "x-goose-tenant" | "x-goose-tenant-weight")
            && headers.contains_key(&key)
        {
            return Err(HttpFrameError::BadRequest("Duplicate tenant header".into()));
        }
        headers.insert(key, val.trim().to_string());
    }

    match headers.get("host") {
        Some(host) if Authority::parse(host).is_none() => {
            return Err(HttpFrameError::BadRequest("Invalid Host header".into()))
        }
        None if is_http_11 => return Err(HttpFrameError::BadRequest("Missing Host header".into())),
        _ => {}
    }
    if headers.contains_key("transfer-encoding") {
        return Err(HttpFrameError::BadRequest(
            "HTTP Transfer-Encoding is unsupported".into(),
        ));
    }
    let content_len = match headers.get("content-length") {
        None => 0,
        Some(raw) if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) => raw
            .parse::<usize>()
            .map_err(|_| HttpFrameError::BadRequest("Invalid HTTP Content-Length".into()))?,
        Some(_) => {
            return Err(HttpFrameError::BadRequest(
                "Invalid HTTP Content-Length".into(),
            ))
        }
    };
    if content_len > MAX_HTTP_BODY_BYTES {
        return Err(HttpFrameError::BodyTooLarge(content_len));
    }
    if content_len > INITIAL_HTTP_BODY_CAPACITY
        && refuses_credential(
            path.as_str(),
            headers.get("authorization").map(String::as_str),
        )
    {
        return Err(HttpFrameError::Unauthorized);
    }
    if headers
        .get("expect")
        .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
    {
        stream
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .await
            .map_err(|e| HttpFrameError::Io(e.to_string()))?;
    }

    let body_start = header_end + 4;
    let available = buf.len() - body_start;
    let take_from_buf = available.min(content_len);
    let mut body = body_buffer(content_len, &buf[body_start..body_start + take_from_buf]);
    buf.drain(..body_start + take_from_buf);
    while body.len() < content_len {
        let remaining = content_len - body.len();
        let to_read = remaining.min(tmp.len());
        let n = stream
            .read(&mut tmp[..to_read])
            .await
            .map_err(|e| HttpFrameError::Io(format!("HTTP body read error: {e}")))?;
        if n == 0 {
            return Err(HttpFrameError::Io(
                "Unexpected EOF while reading HTTP body".into(),
            ));
        }
        body.extend_from_slice(&tmp[..n]);
    }
    let conn_hdr = headers.get("connection").map(String::as_str);
    let keep_alive = if is_http_11 {
        !conn_hdr.is_some_and(|v| {
            v.split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("close"))
        })
    } else {
        conn_hdr.is_some_and(|v| {
            v.split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("keep-alive"))
        })
    };

    Ok(Some(ParsedHttpRequest {
        method,

        path,

        query,
        headers,
        body,
        keep_alive,
        http_11: is_http_11,
    }))
}

/// Starts a body of declared length `content_len` with the bytes already received.
fn body_buffer(content_len: usize, received: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(content_len.min(INITIAL_HTTP_BODY_CAPACITY));
    body.extend_from_slice(received);
    body
}

pub(crate) fn is_header_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

pub(crate) struct HttpOut {
    pub(crate) status: u16,
    pub(crate) content_type: Cow<'static, str>,
    pub(crate) body: Vec<u8>,
    pub(crate) extra_headers: Vec<(String, String)>,
    pub(crate) live: Option<crate::jobs::live::LiveBody>,
    pub(crate) stream: Option<crate::jobs::live::Body>,
}

impl HttpOut {
    pub(crate) fn json<T: Serialize>(status: u16, value: &T) -> Self {
        let body = serde_json::to_vec(value)
            .unwrap_or_else(|e| format!(r#"{{"error":"serialize error: {e}"}}"#).into_bytes());
        Self {
            status,
            content_type: Cow::Borrowed("application/json; charset=utf-8"),
            body,
            extra_headers: Vec::new(),
            stream: None,
            live: None,
        }
    }

    pub(super) fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_headers.push((name.into(), value.into()));
        self
    }

    pub(super) fn html(status: u16, content: &str) -> Self {
        Self {
            status,
            content_type: Cow::Borrowed("text/html; charset=utf-8"),
            body: content.as_bytes().to_vec(),
            extra_headers: Vec::new(),
            stream: None,
            live: None,
        }
    }

    pub(super) fn text(status: u16, content: String) -> Self {
        Self {
            status,
            content_type: Cow::Borrowed("text/plain; version=0.0.4; charset=utf-8"),
            body: content.into_bytes(),
            extra_headers: Vec::new(),
            stream: None,
            live: None,
        }
    }

    pub(super) fn error_with_status(status: u16, err: &ControlError) -> Self {
        let mut body = json!({ "error": goose_io::redact_uri_in_text(&err.message), "error_code": err.code.as_str() });
        if let Some(site) = &err.sql_location {
            body["sql_location"] = json!(site);
        }
        Self::json(status, &body)
    }

    pub(crate) fn bad_json(err: impl fmt::Display) -> Self {
        Self::json(400, &json!({ "error": format!("Invalid JSON: {err}") }))
    }

    pub(crate) fn error(err: &ControlError) -> Self {
        Self::error_with_status(err.code.http_status(), err)
    }

    pub(crate) fn empty(status: u16) -> Self {
        Self {
            status,
            content_type: Cow::Borrowed("text/plain; charset=utf-8"),
            body: Vec::new(),
            extra_headers: Vec::new(),
            stream: None,
            live: None,
        }
    }
}

pub(crate) async fn spawn_checked<T: Send + 'static>(
    panic_ctx: &'static str,
    f: impl FnOnce() -> exn::Result<T, ControlError> + Send + 'static,
) -> exn::Result<T, ControlError> {
    crate::spawn_blocking(f)
        .await
        .map_err(|e| exn::Exn::new(ControlError::internal(format!("{panic_ctx}: {e}"))))
        .and_then(|r| r)
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        401 => "Unauthorized",
        409 => "Conflict",
        410 => "Gone",
        204 => "No Content",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        406 => "Not Acceptable",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        413 => "Content Too Large",
        415 => "Unsupported Media Type",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        507 => "Insufficient Storage",
        _ => "OK",
    }
}

async fn write_part(stream: &mut TcpStream, bytes: &[u8]) -> exn::Result<(), ControlError> {
    tokio::time::timeout(super::http_server::HTTP_IO_TIMEOUT, stream.write_all(bytes))
        .await
        .map_err(|_| ControlError::transport("HTTP response write timed out"))?
        .map_err(|e| ControlError::transport(format!("HTTP response write: {e}")).into())
}

async fn write_chunk(stream: &mut TcpStream, bytes: &[u8]) -> exn::Result<(), ControlError> {
    if !bytes.is_empty() {
        write_part(stream, format!("{:x}\r\n", bytes.len()).as_bytes()).await?;
        write_part(stream, bytes).await?;
        write_part(stream, b"\r\n").await?;
    }
    Ok(())
}

/// Writes one response. A streamed body uses chunked coding for an HTTP/1.1 peer. An HTTP/1.0
/// peer cannot decode chunked coding, so its streamed body is delimited by closing the
/// connection; the caller must not reuse the connection afterwards.
pub(super) async fn write_http_response(
    stream: &mut TcpStream,
    mut resp: HttpOut,
    keep_alive: bool,
    chunked: bool,
) -> exn::Result<(), ControlError> {
    let chunked = chunked && resp.stream.is_some();
    let keep_alive = keep_alive && (chunked || resp.stream.is_none());
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let length = if chunked {
        "Transfer-Encoding: chunked\r\n".to_owned()
    } else if resp.stream.is_some() {
        String::new()
    } else {
        format!("Content-Length: {}\r\n", resp.body.len())
    };
    let mut header = format!(
        "HTTP/1.1 {} {}\r\n\
         Content-Type: {}\r\n\
         {length}\
         Connection: {}\r\n",
        resp.status,
        reason_phrase(resp.status),
        resp.content_type,
        conn
    );
    for (k, v) in &resp.extra_headers {
        header.push_str(k);
        header.push_str(": ");
        header.push_str(v);
        header.push_str("\r\n");
    }
    header.push_str("\r\n");
    write_part(stream, header.as_bytes()).await?;
    if let Some(ref mut stream_body) = resp.stream {
        // The request has been read. Notice a remote close even if the next
        // output batch is blocked in a scan, rather than waiting to write it.
        let mut tail = Vec::new();
        let mut monitor = resp.live.is_some();
        let mut byte = [0u8];
        loop {
            let next = if monitor {
                tokio::select! {
                    next = stream_body.recv() => next,
                    read = stream.peek(&mut byte) => match read {
                        // A queued pipelined request remains untouched.
                        Ok(1..) => {monitor = false; continue},
                        _ => return Err(ControlError::transport("Result consumer disconnected").into()),
                    }
                }
            } else {
                stream_body.recv().await
            };
            let Ok(chunk) = next else { break };
            match chunk.map_err(|e| ControlError::transport(e.to_string()))? {
                crate::jobs::live::ResultChunk::Data(bytes) if !chunked => {
                    write_part(stream, &bytes).await?
                }
                crate::jobs::live::ResultChunk::Data(bytes) => write_chunk(stream, &bytes).await?,
                // Only encoder.finish emits these bytes (Arrow EOS, or the final
                // bounded text buffer). Do not expose codec-level success early.
                crate::jobs::live::ResultChunk::Final(bytes) => tail.extend_from_slice(&bytes),
            }
        }
        if resp.live.as_ref().is_some_and(|s| !s.complete()) {
            exn::bail!(ControlError::transport("Incomplete result stream"));
        }
        if chunked {
            write_chunk(stream, &tail).await?;
            write_part(stream, b"0\r\n\r\n").await?;
        } else {
            write_part(stream, &tail).await?;
        }
    } else {
        write_part(stream, &resp.body).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::jobs::format::Format;
    use crate::jobs::live::Attachment;
    use crate::jobs::live::LiveArrow;

    #[tokio::test]
    async fn declared_body_length_is_not_reserved_before_bytes_arrive() {
        assert_eq!(
            body_buffer(MAX_HTTP_BODY_BYTES, b"abc").capacity(),
            INITIAL_HTTP_BODY_CAPACITY
        );
        assert_eq!(body_buffer(3, b"abc").capacity(), 3);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let head = format!(
            "POST /api/v1/jobs HTTP/1.1\r\nHost: localhost\r\nContent-Length: {MAX_HTTP_BODY_BYTES}\r\n"
        );
        for (credential, requires_bearer, status) in [
            ("", true, 401),
            ("Authorization: Bearer \r\n", true, 401),
            ("Authorization: Bearer fixture\r\n", true, 400),
            ("", false, 400),
        ] {
            let mut client = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (mut server, _) = listener.accept().await.unwrap();
            client
                .write_all(format!("{head}{credential}\r\npartial").as_bytes())
                .await
                .unwrap();
            if status == 400 {
                // A credentialed or public request waits for the body; the peer then closes.
                client.shutdown().await.unwrap();
            }
            let error = tokio::time::timeout(
                Duration::from_secs(5),
                read_http_request(&mut server, &mut Vec::new(), |path, authorization| {
                    assert_eq!(path, "/api/v1/jobs");
                    requires_bearer && !authorization.is_some_and(|v| v.ends_with("fixture"))
                }),
            )
            .await
            .expect("an unauthenticated body is refused without waiting for it")
            .err()
            .unwrap();
            assert_eq!(error.http_status(), status);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn arrow_and_http_terminators_require_successful_publication() {
        let mut responses = Vec::new();
        for committed in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let client = TcpStream::connect(listener.local_addr().unwrap());
            let (client, server) = tokio::join!(client, listener.accept());
            let mut client = client.unwrap();
            let (mut server, _) = server.unwrap();
            let stream = Arc::new(LiveArrow::new(Arc::default()));
            let producer = stream.clone();
            let worker = std::thread::spawn(move || {
                producer
                    .start_empty(&goose_ir::Schema::new(vec![]))
                    .unwrap();
                producer.finish_encoder().unwrap();
                producer.publish(committed);
            });
            stream.wait(Duration::from_secs(5)).await;
            let Attachment::Attached(body, guard) = stream.attach(Format::Arrow) else {
                panic!("expected schema")
            };
            let mut out = HttpOut::empty(200);
            out.stream = Some(body);
            out.live = Some(guard);
            assert_eq!(
                write_http_response(&mut server, out, false, true)
                    .await
                    .is_ok(),
                committed
            );
            drop(server);
            worker.join().unwrap();
            let mut bytes = Vec::new();
            client.read_to_end(&mut bytes).await.unwrap();
            assert!(bytes.starts_with(b"HTTP/1.1 200 OK"));
            responses.push(bytes);
        }
        // The schema is identical. Only a committed result adds the complete
        // eight-byte Arrow EOS chunk and the zero-length HTTP terminator.
        assert_eq!(
            responses[1].strip_prefix(responses[0].as_slice()),
            Some(b"8\r\n\xff\xff\xff\xff\0\0\0\0\r\n0\r\n\r\n".as_slice())
        );
    }

    #[test]
    fn socket_authority_validates_literals_and_port() {
        for (host, socket, matches) in [
            ("127.0.0.2:8080", "127.0.0.2:8080", true),
            ("[0:0:0:0:0:0:0:1]:8080", "[::1]:8080", true),
            ("[::ffff:127.0.0.1]", "127.0.0.1:80", true),
            ("127.0.0.1", "[::ffff:127.0.0.1]:80", true),
            ("192.0.2.3:8080", "192.0.2.3:8080", true),
            ("192.0.2.4:8080", "192.0.2.3:8080", false),
            ("127.0.0.2:8081", "127.0.0.2:8080", false),
        ] {
            assert_eq!(
                Authority::parse(host)
                    .unwrap()
                    .matches_socket(socket.parse().unwrap()),
                matches,
                "{host}"
            );
        }
        for invalid in ["", "localhost:", "[::1", "a..b", "localhost:65536"] {
            assert!(Authority::parse(invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn origins_normalize_default_ports() {
        let host = Authority::parse("service.example").unwrap();
        assert!(host.matches_origin("http://SERVICE.example:80"));
        assert!(host.matches_origin("https://service.example:443"));
        assert!(!host.matches_origin("https://service.example:80"));
        let host = Authority::parse("service.example:443").unwrap();
        assert!(host.matches_origin("https://service.example"));
        assert!(!host.matches_origin("http://service.example"));
    }

    /// Seeded byte mutations of well-formed requests: every input must either parse into a
    /// request that satisfies the framing invariants or fail with a client error, without
    /// panicking or waiting for bytes after the peer closes.
    #[tokio::test]
    async fn mutated_requests_parse_or_fail_cleanly() {
        const SEEDS: [&[u8]; 4] = [
            b"GET /api/v1/jobs?limit=5&q=%41+b&flag HTTP/1.1\r\nHost: localhost:8080\r\nConnection: close\r\n\r\n",
            b"POST /api/v1/jobs HTTP/1.1\r\nHost: [::1]:9000\r\nAuthorization: Bearer t\r\nContent-Length: 11\r\n\r\n{\"sql\":\"1\"}",
            b"PUT /a%2Fb%zz HTTP/1.0\r\nOrigin: http://example.com\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
            b"DELETE /metrics HTTP/1.1\r\nHost: goose.internal.\r\nExpect: 100-continue\r\nX-Goose-Tenant: t\r\nContent-Length: 2\r\n\r\nok",
        ];
        const CASES: usize = 1500;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // SplitMix64, so each case is reproducible from its index.
        let mut state = 0x4854_5450_u64;
        let mut next = move || {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (z ^ (z >> 31)) as usize
        };
        for case in 0..CASES {
            let mut input = SEEDS[case % SEEDS.len()].to_vec();
            for _ in 0..1 + next() % 4 {
                let at = next() % (input.len() + 1);
                match next() % 6 {
                    0 if at < input.len() => input[at] ^= 1 << (next() % 8),
                    1 if at < input.len() => {
                        let bytes = b"\r\n :%\0\x7f\xff?=&[";
                        input[at] = bytes[next() % bytes.len()];
                    }
                    2 => input.truncate(at),
                    3 if at < input.len() => {
                        let end = (at + 1 + next() % 8).min(input.len());
                        input.drain(at..end);
                    }
                    4 => {
                        let header: &[u8] = [
                            b"Host: a\r\n".as_slice(),
                            b"Content-Length: 99999999999999999999\r\n",
                            b"Transfer-Encoding: chunked\r\n",
                            b"Content-Length: 3\r\n",
                        ][next() % 4];
                        input.splice(at..at, header.iter().copied());
                    }
                    _ => input.insert(at, next() as u8),
                }
            }
            let mut client = TcpStream::connect(addr).await.unwrap();
            let (mut server, _) = listener.accept().await.unwrap();
            client.write_all(&input).await.unwrap();
            client.shutdown().await.unwrap();
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                read_http_request(&mut server, &mut Vec::new(), |_| false),
            )
            .await
            .unwrap_or_else(|_| panic!("case {case} waited after EOF: {input:?}"));
            match result {
                Ok(Some(request)) => {
                    assert!(
                        !request.method.is_empty()
                            && request.method.bytes().all(is_header_name_byte)
                            && !request.method.bytes().any(|b| b.is_ascii_lowercase()),
                        "case {case}: {input:?}"
                    );
                    assert!(request.headers.keys().all(|key| !key.is_empty()
                        && key
                            .bytes()
                            .all(|b| is_header_name_byte(b) && !b.is_ascii_uppercase())));
                    let declared = request
                        .headers
                        .get("content-length")
                        .map_or(0, |len| len.parse::<usize>().unwrap());
                    assert_eq!(request.body.len(), declared, "case {case}: {input:?}");
                    assert!(!request.headers.contains_key("transfer-encoding"));
                }
                Ok(None) => assert!(input.is_empty(), "case {case}: {input:?}"),
                Err(error) => {
                    assert!(
                        matches!(error.http_status(), 400 | 413 | 431),
                        "case {case}: {error}"
                    );
                }
            }
            if let Some(host) = host_header(&input) {
                if let Some(authority) = Authority::parse(host) {
                    let _ = authority.matches_socket(addr);
                    let _ = authority.matches_origin(&format!("http://{host}"));
                }
            }
        }
    }

    fn host_header(input: &[u8]) -> Option<&str> {
        let text = std::str::from_utf8(input).ok()?;
        text.split("\r\n")
            .find_map(|line| line.strip_prefix("Host: "))
    }
}
