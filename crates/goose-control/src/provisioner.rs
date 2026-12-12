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

use std::time::Duration;

use goose_io::BoxFuture;
use serde::Deserialize;
use serde::Serialize;

use crate::ControlError;
use crate::WorkerLifecycleState;

/// A point-in-time view for external controllers. The pool decides when
/// leases have ended and a draining registration can be released.
#[derive(Serialize)]
pub(crate) struct ProvisioningPlan<'a> {
    pub coordinator_id: &'a str,
    pub desired_workers: usize,
    pub min_workers: usize,
    pub max_workers: usize,
    pub workers: Vec<PoolWorker>,
}

#[derive(Serialize)]
pub(crate) struct PoolWorker {
    pub worker_id: String,
    #[serde(with = "crate::cluster::generation_json")]
    pub generation: u64,
    pub state: WorkerLifecycleState,
    pub releasable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesiredPoolState {
    pub desired_workers: usize,
    pub min_workers: usize,
    pub max_workers: usize,
    pub drain_worker_ids: Vec<String>,
    pub coordinator_http_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shuffle_uri: Option<String>,
}

/// Delivers absolute demand. Acceptance does not admit a worker to query
/// execution. Membership and health checks remain the coordinator's job.
pub trait WorkerProvisioner: Send + Sync {
    fn name(&self) -> &'static str;
    /// Optional periodic reconciliation interval (e.g., to reap supervised local children).
    /// Webhook provisioners leave this `None` so idle pools do not spam identical POSTs.
    fn poll_interval(&self) -> Option<Duration> {
        None
    }
    fn reconcile<'a>(
        &'a self,
        desired: &'a DesiredPoolState,
    ) -> BoxFuture<'a, exn::Result<(), ControlError>>;
}

pub struct ManualProvisioner;
impl WorkerProvisioner for ManualProvisioner {
    fn name(&self) -> &'static str {
        "manual"
    }
    fn reconcile<'a>(
        &'a self,
        _: &'a DesiredPoolState,
    ) -> BoxFuture<'a, exn::Result<(), ControlError>> {
        Box::pin(async { Ok(()) })
    }
}

fn response_snippet(text: &str, secrets: &[&str]) -> String {
    let mut safe = goose_io::redact_uri_in_text(text);
    for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
        safe = safe.replace(secret, "[redacted]");
    }
    safe.chars().filter(|c| !c.is_control()).take(256).collect()
}

pub struct WebhookProvisioner {
    url: String,
    token: Option<String>,
}

impl WebhookProvisioner {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            token: None,
        }
    }

    pub fn with_token(url: impl Into<String>, token: Option<String>) -> Self {
        Self {
            url: url.into(),
            token: token.filter(|t| !t.is_empty()),
        }
    }
}

impl WorkerProvisioner for WebhookProvisioner {
    fn name(&self) -> &'static str {
        "webhook"
    }
    fn reconcile<'a>(
        &'a self,
        desired: &'a DesiredPoolState,
    ) -> BoxFuture<'a, exn::Result<(), ControlError>> {
        Box::pin(async move {
            let response = if let Some(ref tok) = self.token {
                let body = serde_json::to_vec(desired)
                    .map_err(|e| ControlError::internal(format!("Webhook encode error: {e}")))?;
                let auth = format!("Bearer {tok}");
                crate::http_request(
                    "POST",
                    &self.url,
                    Some(&body),
                    &[
                        ("Authorization", auth.as_str()),
                        ("Content-Type", "application/json"),
                    ],
                )
                .await
                .map_err(|error| {
                    ControlError::transport(format!(
                        "Pool webhook unavailable: {}",
                        goose_io::redact_uri_in_text(&error.message)
                    ))
                })?
            } else {
                crate::http_post_json(&self.url, desired)
                    .await
                    .map_err(|error| {
                        ControlError::transport(format!(
                            "Pool webhook unavailable: {}",
                            goose_io::redact_uri_in_text(&error.message)
                        ))
                    })?
            };
            if (200..300).contains(&response.status) {
                Ok(())
            } else {
                Err(exn::Exn::new(ControlError::transport(format!(
                    "Pool webhook returned HTTP {}: {}",
                    response.status,
                    response_snippet(
                        &String::from_utf8_lossy(&response.body),
                        &[self.token.as_deref().unwrap_or("")]
                    )
                ))))
            }
        })
    }
}
