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
        let call = self.0.fetch_add(1, Ordering::SeqCst) + 1;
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
            (Some("100.100.100.200"), "/latest/api/token") => {
                assert_eq!(req.method(), http::Method::PUT);
                "fixture-token".into()
            }
            (Some("100.100.100.200"), path) => {
                assert_eq!(
                    req.headers()["x-aliyun-ecs-metadata-token"],
                    "fixture-token"
                );
                match path {
                    "/latest/meta-data/ram/security-credentials/" => "reader".into(),
                    "/latest/meta-data/ram/security-credentials/reader" => format!(
                        r#"{{"Code":"Success","AccessKeyId":"ram-id","AccessKeySecret":"fixture","SecurityToken":"session-{call}","Expiration":"{EXPIRY}"}}"#
                    ),
                    _ => panic!("unexpected metadata path"),
                }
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
                format!("<{action}Response><{action}Result><Credentials><AccessKeyId>FIXTURESTSACCESS0001</AccessKeyId><SecretAccessKey>fixture-secret</SecretAccessKey><SessionToken>session</SessionToken><Expiration>{EXPIRY}</Expiration></Credentials></{action}Result></{action}Response>")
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
            regional_sts: true,
            profile: None,
            role: None,
            refresh_before_ms: 300000,
        },
        Contexts {
            sts: ctx.clone(),
            container: ctx.clone(),
            aliyun_ecs: ctx.clone(),
            imds: ctx,
        },
        goose_ir::GlobalContext::isolated().build(),
    );
    (resolver, calls)
}

#[tokio::test]
async fn configured_source_errors_stop_before_next_provider() {
    for (source, key, value) in [
        (Source::Env, "AWS_ACCESS_KEY_ID", "fixture"),
        (Source::Env, "AWS_SESSION_TOKEN", "fixture"),
        (Source::Profile, "AWS_CONFIG_FILE", "/unreadable"),
    ] {
        let (mut resolver, calls) = fixture(&[source, Source::Container]);
        resolver.ctx.sts = Context::new().with_env(StaticEnv {
            home_dir: None,
            envs: [(key.into(), value.into())].into(),
        });
        assert!(resolver.get().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn explicit_order_uses_only_selected_source() {
    for (sources, key, count) in [
        (vec![Source::Env, Source::Imds], "env-id", 0),
        (vec![Source::Imds, Source::Env], "node-id", 3),
        (vec![Source::AliyunEcs], "ram-id", 3),
        (vec![Source::Container], "node-id", 1),
        (vec![Source::WebIdentity], "FIXTURESTSACCESS0001", 1),
        (vec![Source::Profile], "FIXTURESTSACCESS0001", 1),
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

#[tokio::test]
async fn aliyun_ecs_refreshes_the_session_before_expiry() {
    let (resolver, calls) = fixture(&[Source::AliyunEcs]);
    let hard = EXPIRY
        .parse::<reqsign_core::time::Timestamp>()
        .unwrap()
        .as_second()
        * 1000;
    let first = resolver.get_with_clock(|| hard - 900_000).await.unwrap();
    assert_eq!(first.value.session_token.as_deref(), Some("session-3"));
    let next = resolver.get_with_clock(|| hard - 300_000).await.unwrap();
    assert_eq!(next.value.session_token.as_deref(), Some("session-6"));
    assert_eq!(calls.load(Ordering::SeqCst), 6);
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

#[tokio::test]
async fn s3_replays_once_only_on_explicit_expiration() {
    use http::Request;
    use http::Response;
    use http::StatusCode;
    use opendal::Buffer;
    use opendal::HttpBody;
    use opendal::HttpTransport;
    use opendal::HttpTransporter;

    use crate::aws_credentials::transport::WorkloadTransport;
    struct Endpoint {
        code: StatusCode,
        xml: &'static str,
        calls: Arc<AtomicUsize>,
    }
    impl HttpTransport for Endpoint {
        async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            assert!(req.headers().contains_key("authorization"));
            assert_eq!(req.body().to_bytes().as_ref(), b"test content");
            self.calls.fetch_add(1, Ordering::SeqCst);
            let body = Buffer::from(self.xml.as_bytes());
            Ok(Response::builder()
                .status(self.code)
                .body(HttpBody::new(
                    crate::aws_credentials::transport::SavedBody(Some(body)),
                    Some(self.xml.len() as u64),
                ))
                .unwrap())
        }
    }
    let expired = "<Error><Code>ExpiredToken</Code></Error>";
    for (code, xml, attempts) in [
        (StatusCode::UNAUTHORIZED, "", 2),
        (StatusCode::BAD_REQUEST, expired, 2),
        (
            StatusCode::BAD_REQUEST,
            "<Error><Code>TokenRefreshRequired</Code></Error>",
            2,
        ),
        (
            StatusCode::BAD_REQUEST,
            r#"{"__type":"com.amazon.coral#TokenRefreshRequired"}"#,
            2,
        ),
        (
            StatusCode::BAD_REQUEST,
            "<Error><Code>InvalidArgument</Code></Error>",
            1,
        ),
        (
            StatusCode::BAD_REQUEST,
            "<Error><Code>InvalidToken</Code></Error>",
            1,
        ),
        (StatusCode::FORBIDDEN, expired, 2),
        (
            StatusCode::FORBIDDEN,
            "<Error><Code>InvalidToken</Code></Error>",
            2,
        ),
        (
            StatusCode::FORBIDDEN,
            "<?xml version=\"1.0\"?><Error><Code>RequestExpired</Code></Error>",
            2,
        ),
        (StatusCode::FORBIDDEN, r#"{"code":"ExpiredToken"}"#, 2),
        (
            StatusCode::FORBIDDEN,
            "<Error><Code>AccessDenied</Code></Error>",
            1,
        ),
        (
            StatusCode::FORBIDDEN,
            "<Error><Code>SignatureDoesNotMatch</Code></Error>",
            1,
        ),
        (StatusCode::FORBIDDEN, "", 1),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let (resolver, identity_calls) = fixture(&[Source::Container]);
        let resolver = Arc::new(resolver);
        let wire = crate::aws_credentials::transport::SigningTransport {
            resolver: resolver.clone(),
            inner: HttpTransporter::new(Endpoint {
                code,
                xml,
                calls: calls.clone(),
            }),
        };
        let transport = WorkloadTransport {
            resolver,
            inner: HttpTransporter::new(wire),
        };
        let req = Request::put("https://example.s3.us-east-1.amazonaws.com/object")
            .body(Buffer::from("test content".as_bytes()))
            .unwrap();
        let mut resp = transport.fetch(req).await.unwrap();
        assert_eq!(resp.status(), code);
        assert_eq!(
            resp.body_mut()
                .to_buffer()
                .await
                .unwrap()
                .to_bytes()
                .as_ref(),
            xml.as_bytes()
        );
        assert_eq!(calls.load(Ordering::SeqCst), attempts);
        assert_eq!(identity_calls.load(Ordering::SeqCst), attempts);
    }
}
