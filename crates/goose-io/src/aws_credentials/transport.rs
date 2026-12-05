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

//! Sign each scoped workload request, including multipart operations opened
//! before a rotation. Only an explicit authentication rejection can replay it.
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;

use futures_core::Stream;
use http::Request;
use http::Response;
use http::StatusCode;
use opendal::raw::oio::ReadStream;
use opendal::Buffer;
use opendal::HttpBody;
use opendal::HttpTransport;
use opendal::HttpTransporter;
use reqsign_core::SignRequest;

use super::chain::Resolver;

pub(crate) struct WorkloadTransport {
    pub inner: HttpTransporter,
    pub resolver: Arc<Resolver>,
}

pub(super) struct SavedBody(pub(super) Option<Buffer>);
impl Stream for SavedBody {
    type Item = opendal::Result<Buffer>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.take().map(Ok))
    }
}

fn auth_failure() -> opendal::Error {
    opendal::Error::new(
        opendal::ErrorKind::PermissionDenied,
        "AWS workload authentication failed",
    )
}

#[derive(Clone, Copy)]
struct SignedGeneration(u64);

pub(crate) struct SigningTransport {
    pub inner: HttpTransporter,
    pub resolver: Arc<Resolver>,
}

impl HttpTransport for SigningTransport {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let lease = self.resolver.get().await.map_err(|_| auth_failure())?;
        let (mut parts, body) = request.into_parts();
        reqsign_aws_v4::RequestSigner::new("s3", &self.resolver.config.region)
            .sign_request(
                &reqsign_core::Context::new(),
                &mut parts,
                Some(&lease.value),
                None,
            )
            .await
            .map_err(|_| auth_failure())?;
        parts.headers.remove(http::header::HOST);
        let mut response = self.inner.fetch(Request::from_parts(parts, body)).await?;
        response
            .extensions_mut()
            .insert(SignedGeneration(lease.generation));
        Ok(response)
    }
}

impl HttpTransport for WorkloadTransport {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        for attempt in 0..2 {
            let mut response = self.inner.fetch(request.clone()).await?;
            if attempt == 1 {
                return Ok(response);
            }
            match response.status() {
                StatusCode::UNAUTHORIZED => (),
                StatusCode::BAD_REQUEST => {
                    #[derive(serde::Deserialize)]
                    struct AwsError {
                        #[serde(rename = "Code")]
                        code: String,
                    }
                    let mut bytes = Vec::new();
                    loop {
                        let chunk = response.body_mut().read().await?;
                        if chunk.is_empty() {
                            break;
                        }
                        if chunk.len() > 64 * 1024 - bytes.len() {
                            return Err(opendal::Error::new(
                                opendal::ErrorKind::Unexpected,
                                "S3 error response exceeds size limit",
                            ));
                        }
                        bytes.extend_from_slice(&chunk.to_bytes());
                    }
                    let expired = quick_xml::de::from_reader::<_, AwsError>(bytes.as_slice())
                        .is_ok_and(|err| err.code == "ExpiredToken");
                    if !expired {
                        let len = bytes.len() as u64;
                        let body = Buffer::from(bytes);
                        return Ok(
                            response.map(|_| HttpBody::new(SavedBody(Some(body)), Some(len)))
                        );
                    }
                }
                _ => return Ok(response),
            }
            let generation = response
                .extensions()
                .get::<SignedGeneration>()
                .ok_or_else(auth_failure)?
                .0;
            drop(response);
            self.resolver.invalidate(generation).await;
        }
        unreachable!("the second attempt returns its response")
    }
}
