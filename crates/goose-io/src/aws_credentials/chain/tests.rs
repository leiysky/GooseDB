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

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use reqsign_core::FileRead;
use reqsign_core::HttpSend;
use reqsign_core::StaticEnv;

use super::*;

const EXPIRY: &str = "2100-01-01T00:00:00Z";

#[derive(Clone, Debug)]
struct Mock(Arc<AtomicUsize>);

impl FileRead for Mock {
    async fn file_read(&self, path: &str) -> reqsign_core::Result<Vec<u8>> {
        Ok(match path {
            "/jwt" => b"fixture-jwt".to_vec(),
            "/config" => b"[profile reader]\nrole_arn=arn:aws:iam::123456789012:role/reader\nsource_profile=base\nexternal_id=fixture-external\n".to_vec(),
            "/creds" => b"[base]\naws_access_key_id=profile-id\naws_secret_access_key=fixture-secret\n".to_vec(),
            _ => return Err(Error::config_invalid("unknown mock file")),
        })
    }
}
impl HttpSend for Mock {
    async fn http_send(
        &self,
        req: http::Request<Bytes>,
    ) -> reqsign_core::Result<http::Response<Bytes>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        let payload = match (req.uri().host(), req.uri().path()) {
            (Some("169.254.169.254"), "/latest/api/token") => {
                assert_eq!(req.method(), http::Method::PUT);
                "fixture-imds-session".into()
            }
            (Some("169.254.169.254"), "/latest/meta-data/iam/security-credentials/") => {
                assert_eq!(
                    req.headers()["x-aws-ec2-metadata-token"],
                    "fixture-imds-session"
                );
                "reader".into()
            }
            (Some("169.254.169.254"), "/latest/meta-data/iam/security-credentials/reader")
            | (Some("169.254.170.23"), "/credentials") => {
                if req.uri().host() == Some("169.254.170.23") {
                    assert_eq!(req.headers()["authorization"], "fixture-jwt");
                }
                format!(
                    r#"{{"Code":"Success","AccessKeyId":"node-id","SecretAccessKey":"fixture","Token":"session","Expiration":"{EXPIRY}"}}"#
                )
            }
            (Some("sts.us-east-1.amazonaws.com"), "/") => {
                let action = if req.method() == http::Method::POST {
                    assert!(req.body().windows(11).any(|v| v == b"fixture-jwt"));
                    "AssumeRoleWithWebIdentity"
                } else {
                    assert!(req.headers().contains_key("authorization"));
                    assert!(req
                        .uri()
                        .query()
                        .unwrap()
                        .contains("ExternalId=fixture-external"));
                    "AssumeRole"
                };
                format!("<{action}Response><{action}Result><Credentials><AccessKeyId>sts-id</AccessKeyId><SecretAccessKey>fixture-secret</SecretAccessKey><SessionToken>session</SessionToken><Expiration>{EXPIRY}</Expiration></Credentials></{action}Result></{action}Response>")
            }
            _ => panic!("unexpected identity endpoint in mock"),
        };
        Ok(http::Response::new(Bytes::from(payload)))
    }
}

fn fixture(sources: &[Source]) -> (Resolver, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Mock(calls.clone());
    let ctx = Context::new()
        .with_env(StaticEnv {
            home_dir: None,
            envs: [
                ("AWS_ACCESS_KEY_ID", "env-id"),
                ("AWS_SECRET_ACCESS_KEY", "fixture-secret"),
                ("AWS_PROFILE", "reader"),
                ("AWS_CONFIG_FILE", "/config"),
                ("AWS_SHARED_CREDENTIALS_FILE", "/creds"),
                ("AWS_WEB_IDENTITY_TOKEN_FILE", "/jwt"),
                ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/reader"),
                (
                    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                    "http://169.254.170.23/credentials",
                ),
                ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "/jwt"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect(),
        })
        .with_file_read(mock.clone())
        .with_http_send(mock);
    let resolver = Resolver::new(
        Chain {
            sources: sources.to_vec(),
            region: "us-east-1".into(),
            profile: None,
            role: None,
            refresh_before_ms: 300000,
        },
        Contexts {
            sts: ctx.clone(),
            container: ctx.clone(),
            imds: ctx,
        },
        goose_ir::GlobalContext::isolated().build(),
    );
    (resolver, calls)
}

#[tokio::test]
async fn explicit_order_uses_only_selected_source() {
    for (sources, key, count) in [
        (vec![Source::Env, Source::Imds], "env-id", 0),
        (vec![Source::Imds, Source::Env], "node-id", 3),
        (vec![Source::Container], "node-id", 1),
        (vec![Source::WebIdentity], "sts-id", 1),
        (vec![Source::Profile], "sts-id", 1),
    ] {
        let (resolver, calls) = fixture(&sources);
        assert_eq!(resolver.get().await.unwrap().value.access_key_id, key);
        assert_eq!(calls.load(Ordering::SeqCst), count);
    }
}

#[tokio::test]
async fn concurrent_readers_share_refresh_and_late_rejection_cannot_bust_new_lease() {
    let (resolver, calls) = fixture(&[Source::WebIdentity]);
    let resolver = Arc::new(resolver);
    let mut readers = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let r = resolver.clone();
        readers.spawn(async move { r.get().await.unwrap().generation });
    }
    while let Some(generation) = readers.join_next().await {
        assert_eq!(generation.unwrap(), 1);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    resolver.invalidate(1).await;
    assert_eq!(resolver.get().await.unwrap().generation, 2);
    resolver.invalidate(1).await;
    assert_eq!(resolver.get().await.unwrap().generation, 2);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn metadata_transports_are_disjoint_and_do_not_follow_url_overrides() {
    let imds = "http://169.254.169.254/latest/api/token".parse().unwrap();
    assert!(Target::Imds.permits(&http::Method::PUT, &imds));
    assert!(!Target::Container.permits(&http::Method::GET, &imds));
    for uri in [
        "http://example.org/token",
        "https://sts.example.org/",
        "http://169.254.170.23:8000/a",
        "http://169.254.170.23@other.test/a",
    ] {
        let uri = uri.parse().unwrap();
        assert!(!Target::Container.permits(&http::Method::GET, &uri));
        assert!(!Target::Sts.permits(&http::Method::POST, &uri));
    }
}

#[tokio::test]
async fn proactive_refresh_falls_back_only_until_hard_expiry() {
    let (mut resolver, calls) = fixture(&[Source::Container]);
    let hard = EXPIRY
        .parse::<reqsign_core::time::Timestamp>()
        .unwrap()
        .as_second()
        * 1000;
    let first = resolver.get_with_clock(|| hard - 900_000).await.unwrap();
    assert_eq!(first.generation, 1);
    assert_eq!(
        resolver
            .get_with_clock(|| hard - 300_001)
            .await
            .unwrap()
            .generation,
        1
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        resolver
            .get_with_clock(|| hard - 300_000)
            .await
            .unwrap()
            .generation,
        2
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    resolver.ctx.container = Context::new();
    assert_eq!(
        resolver
            .get_with_clock(|| hard - 1)
            .await
            .unwrap()
            .generation,
        2
    );
    assert!(resolver.get_with_clock(|| hard).await.is_err());
}
