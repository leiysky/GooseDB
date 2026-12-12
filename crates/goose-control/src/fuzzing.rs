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

//! In-memory entry point for fuzzing the HTTP request parser. Not a stable API.
//!
//! [`fuzz_once`] feeds bytes to the same `read_http_request` the server runs on each connection,
//! through an in-memory stream instead of a socket, so a run is deterministic and needs neither a
//! runtime nor a control plane.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::pin::pin;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::ReadBuf;

use crate::http_protocol::Authority;
use crate::http_protocol::is_header_name_byte;
use crate::http_protocol::read_http_request;

/// Requests parsed from one input; later requests use bytes pipelined after earlier ones.
const MAX_PIPELINED_REQUESTS: usize = 4;

/// Parses `data` as a connection's bytes followed by end of stream, then checks every request it
/// accepts. Panics only when the parser breaks one of its framing invariants.
pub fn fuzz_once(data: &[u8]) {
    let mut stream = SliceStream { input: data };
    let mut leftover = Vec::new();
    for index in 0..MAX_PIPELINED_REQUESTS {
        // API routes refuse any credential other than the fixture bearer token.
        let refuses_credential = |path: &str, authorization: Option<&str>| {
            path.starts_with("/api/") && authorization != Some("Bearer fixture")
        };
        let parsed = ready(read_http_request(
            &mut stream,
            &mut leftover,
            refuses_credential,
        ));
        match parsed {
            Ok(Some(request)) => {
                assert!(
                    !request.method.is_empty() && request.method.bytes().all(is_header_name_byte),
                    "accepted method {:?}",
                    request.method
                );
                assert!(
                    request.path.starts_with('/'),
                    "accepted path {:?}",
                    request.path
                );
                assert!(
                    request
                        .headers
                        .keys()
                        .all(|key| !key.is_empty() && key.bytes().all(is_header_name_byte))
                );
                assert!(!request.headers.contains_key("transfer-encoding"));
                let declared = request
                    .headers
                    .get("content-length")
                    .map_or(0, |len| len.parse::<usize>().expect("validated length"));
                assert_eq!(request.body.len(), declared);
                if let Some(host) = request.headers.get("host") {
                    let authority = Authority::parse(host).expect("validated Host header");
                    let _ = authority.matches_socket(([127, 0, 0, 1], 8080).into());
                    let _ = authority.matches_origin(&format!("http://{host}"));
                }
            }
            Ok(None) => {
                assert!(
                    index > 0 || data.is_empty(),
                    "no request in non-empty input"
                );
                return;
            }
            Err(error) => {
                assert!(
                    matches!(error.http_status(), 400 | 401 | 413 | 431),
                    "unexpected status for {error}"
                );
                return;
            }
        }
    }
}

/// Polls a future whose I/O is all in memory, so it completes on its first poll.
fn ready<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => unreachable!("in-memory reads and writes never wait"),
    }
}

/// Reads return the input and then end of stream; writes, such as `100 Continue`, are discarded.
struct SliceStream<'a> {
    input: &'a [u8],
}

impl AsyncRead for SliceStream<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let (head, tail) = self.input.split_at(self.input.len().min(buf.remaining()));
        buf.put_slice(head);
        self.input = tail;
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for SliceStream<'_> {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Well-formed requests covering query strings, bodies, IPv6 hosts, HTTP/1.0 and `Expect`.
pub fn corpus() -> Vec<Vec<u8>> {
    [
        "GET /api/v1/jobs?limit=5&q=%41+b&flag HTTP/1.1\r\nHost: localhost:8080\r\nConnection: close\r\n\r\n",
        "POST /api/v1/jobs HTTP/1.1\r\nHost: [::1]:9000\r\nAuthorization: Bearer t\r\nContent-Length: 11\r\n\r\n{\"sql\":\"1\"}",
        "PUT /a%2Fb%zz HTTP/1.0\r\nOrigin: http://example.com\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
        "DELETE /metrics HTTP/1.1\r\nHost: goose.internal.\r\nExpect: 100-continue\r\nX-Goose-Tenant: t\r\nContent-Length: 2\r\n\r\nok",
        "GET / HTTP/1.1\r\nHost: a\r\n\r\nGET /b HTTP/1.1\r\nHost: b\r\nContent-Length: 1\r\n\r\nx",
    ]
    .iter()
    .map(|request| request.as_bytes().to_vec())
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Seeded byte mutations of the corpus, replayed on every test run.
    #[test]
    fn mutated_requests_parse_or_fail_cleanly() {
        const CASES: usize = 3000;
        let seeds = corpus();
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
            let mut input = seeds[case % seeds.len()].clone();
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
                            b"Content-Length: 70000\r\n",
                        ][next() % 4];
                        input.splice(at..at, header.iter().copied());
                    }
                    _ => input.insert(at, next() as u8),
                }
            }
            fuzz_once(&input);
        }
        fuzz_once(&[]);
    }
}
