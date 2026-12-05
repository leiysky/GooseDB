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

//! Offline short-lived role used by the SQL integration test.
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::Bytes;
use reqsign_core::Context;
use reqsign_core::HttpSend;
use reqsign_core::StaticEnv;

use super::chain::Chain;
use super::chain::Contexts;
use super::chain::Resolver;
use super::chain::Source;
use crate::object_store::BoxFuture;
use crate::object_store::ObjectStore;
use crate::IoError;

const LIFETIME_MS: i64 = 900_000;
const RANGE_TIME_MS: i64 = 360_000;

#[derive(Debug, Default)]
struct Clock {
    elapsed: AtomicI64,
    issued: AtomicUsize,
}
impl HttpSend for ArcClock {
    async fn http_send(
        &self,
        req: http::Request<Bytes>,
    ) -> reqsign_core::Result<http::Response<Bytes>> {
        assert_eq!(req.uri().host(), Some("169.254.170.2"));
        let now = self.0.elapsed.load(Ordering::SeqCst);
        let expiration = chrono::DateTime::from_timestamp_millis(now + LIFETIME_MS)
            .unwrap()
            .to_rfc3339();
        let generation = self.0.issued.fetch_add(1, Ordering::SeqCst) + 1;
        let body = serde_json::json!({"AccessKeyId":format!("fixture-{generation}"),"SecretAccessKey":"fixture","Token":"fixture-session","Expiration":expiration});
        Ok(http::Response::new(Bytes::from(body.to_string())))
    }
}
#[derive(Debug, Clone)]
struct ArcClock(Arc<Clock>);

pub struct RotatingStore {
    data: Bytes,
    clock: Arc<Clock>,
    resolver: Resolver,
}
impl RotatingStore {
    pub fn new(data: Vec<u8>) -> Self {
        let clock = Arc::new(Clock::default());
        let ctx = Context::new()
            .with_http_send(ArcClock(clock.clone()))
            .with_env(StaticEnv {
                envs: [(
                    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI".into(),
                    "/fixture".into(),
                )]
                .into(),
                home_dir: None,
            });
        Self {
            data: data.into(),
            clock,
            resolver: Resolver::new(
                Chain {
                    sources: vec![Source::Container],
                    profile: None,
                    region: "us-east-1".into(),
                    regional_sts: true,
                    role: None,
                    refresh_before_ms: 300_000,
                },
                Contexts {
                    sts: Context::new(),
                    imds: Context::new(),
                    container: ctx,
                },
                goose_ir::GlobalContext::isolated().build(),
            ),
        }
    }
    pub fn issued(&self) -> usize {
        self.clock.issued.load(Ordering::SeqCst)
    }
    pub fn elapsed_ms(&self) -> i64 {
        self.clock.elapsed.load(Ordering::SeqCst)
    }
}
impl ObjectStore for RotatingStore {
    fn file_len<'a>(&'a self, _: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(self.data.len() as u64) })
    }
    fn get_range<'a>(
        &'a self,
        _: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let now = self
                .clock
                .elapsed
                .fetch_add(RANGE_TIME_MS, Ordering::SeqCst)
                + RANGE_TIME_MS;
            let lease = self
                .resolver
                .get_with_clock(|| now)
                .await
                .map_err(|_| IoError::auth_required("fixture credential expired"))?;
            assert!(super::chain::expiry(&lease.value) > now);
            assert_eq!(
                lease.value.access_key_id,
                format!("fixture-{}", lease.generation)
            );
            Ok(self.data.slice(start as usize..start as usize + len))
        })
    }
}
