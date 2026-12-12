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

use std::io;
use std::io::IsTerminal;
use std::io::Write;

use goose_io::workspace::WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;
use reqwest::Client;
use reqwest::Method;
use reqwest::Url;
use serde_json::Value;
use serde_json::json;

use crate::config::CoordinatorTarget;
use crate::error::CliError;
use crate::repl;

const CATALOG_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);
const CATALOG_BACKOFF_MS: i64 = 5_000;

#[derive(Default)]
enum CatalogCacheState {
    #[default]
    Empty,
    Ready(repl::CatalogSnapshot),
    BackoffUntilMs(i64),
}

pub(crate) struct RemoteCatalogCache {
    pub(crate) remote: Remote,
    runtime: tokio::runtime::Handle,
    timeout: std::time::Duration,
    state: std::cell::RefCell<CatalogCacheState>,
}

impl RemoteCatalogCache {
    pub(crate) fn new(remote: Remote, runtime: &tokio::runtime::Handle) -> Self {
        Self::with_timeout(remote, runtime, CATALOG_TIMEOUT)
    }

    fn with_timeout(
        remote: Remote,
        runtime: &tokio::runtime::Handle,
        timeout: std::time::Duration,
    ) -> Self {
        Self {
            remote,
            runtime: runtime.clone(),
            timeout,
            state: std::cell::RefCell::new(CatalogCacheState::Empty),
        }
    }

    pub(crate) fn snapshot(&self) -> repl::CatalogSnapshot {
        let now_ms = goose_ir::GlobalContext::current().now_unix_millis();
        match &*self.state.borrow() {
            CatalogCacheState::Ready(snapshot) => return snapshot.clone(),
            CatalogCacheState::BackoffUntilMs(until) if now_ms < *until => {
                return repl::CatalogSnapshot::default();
            }
            CatalogCacheState::Empty | CatalogCacheState::BackoffUntilMs(_) => {}
        }
        let fetched = self.runtime.block_on(async {
            tokio::time::timeout(
                self.timeout,
                self.remote.call(Method::GET, "/api/v1/tables", None),
            )
            .await
        });
        match fetched {
            Ok(Ok(response)) => {
                let snapshot = repl::CatalogSnapshot::remote(&response);
                self.state
                    .replace(CatalogCacheState::Ready(snapshot.clone()));
                snapshot
            }
            Ok(Err(_)) | Err(_) => {
                self.state.replace(CatalogCacheState::BackoffUntilMs(
                    now_ms.saturating_add(CATALOG_BACKOFF_MS),
                ));
                repl::CatalogSnapshot::default()
            }
        }
    }

    pub(crate) fn reset(&self) {
        self.state.replace(CatalogCacheState::Empty);
    }
}

const COORDINATOR_HEADER: &str = "X-Goose-Coordinator-Id";

pub(crate) struct JobRef {
    pub id: u64,
    coordinator: Option<String>,
}

impl From<u64> for JobRef {
    fn from(id: u64) -> Self {
        Self {
            id,
            coordinator: None,
        }
    }
}

fn check_affinity(
    response: &reqwest::Response,
    coordinator: Option<&str>,
) -> exn::Result<(), CliError> {
    if let Some(expected) = coordinator
        && let Some(actual) = response.headers().get(COORDINATOR_HEADER)
        && actual != expected
    {
        exn::bail!(CliError::transport(
            "Coordinator changed while accessing a job"
        ));
    }
    Ok(())
}

#[derive(Clone)]
pub struct Remote {
    http: Client,
    base: String,
    token: Option<String>,
    workspace: WorkspaceSpec,
    baseline: WorkspaceSpec,
    layers: goose_io::workspace::SessionSettings,
}

pub(crate) fn coordinator_url(endpoint: &str) -> exn::Result<Url, CliError> {
    let url = Url::parse(endpoint).map_err(|_| CliError::invalid_arg("Invalid coordinator URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(CliError::invalid_arg(
            "Expected an HTTP(S) endpoint without embedded credentials, query, or fragment",
        )
        .into());
    }
    Ok(url)
}

impl Remote {
    pub fn from_target(target: &CoordinatorTarget) -> exn::Result<Self, CliError> {
        Self::from_endpoint_and_token(&target.endpoint, target.token.clone())
    }

    pub fn from_endpoint_and_token(
        endpoint: &str,
        token: Option<String>,
    ) -> exn::Result<Self, CliError> {
        let url = coordinator_url(endpoint)?;
        let http = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(std::time::Duration::from_secs(15))
            .read_timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|e| CliError::transport(e.to_string()))?;
        Ok(Self {
            http,
            base: url.as_str().trim_end_matches('/').into(),
            token,
            workspace: WorkspaceSpec::default(),
            baseline: Default::default(),
            layers: Default::default(),
        })
    }

    pub fn with_workspace(mut self, spec: WorkspaceSpec) -> exn::Result<Self, CliError> {
        spec.validate(WorkspacePosture::RemoteUntrusted)
            .map_err(CliError::from_io)?;
        self.layers.baseline = spec.settings.clone();
        self.baseline = spec.clone();
        self.workspace = spec;
        Ok(self)
    }

    pub(crate) async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> exn::Result<Value, CliError> {
        self.call_on(method, path, body, None).await
    }

    async fn call_on(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        coordinator: Option<&str>,
    ) -> exn::Result<Value, CliError> {
        let mut req = self.http.request(method, format!("{}{path}", self.base));
        if let Some(coordinator) = coordinator {
            req = req.header(COORDINATOR_HEADER, coordinator);
        }
        if let Some(t) = &self.token {
            req = req.bearer_auth(t);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let mut response = req
            .send()
            .await
            .map_err(|error| CliError::transport(error.without_url().to_string()))?;
        check_affinity(&response, coordinator)?;
        let status = response.status();
        let limit = if status.is_success() {
            64 * 1024 * 1024
        } else {
            16 * 1024
        };
        let mut body = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) if chunk.len() <= limit - body.len() => {
                    body.extend_from_slice(&chunk)
                }
                Ok(Some(chunk)) if !status.is_success() => {
                    body.extend_from_slice(&chunk[..limit - body.len()]);
                    break;
                }
                Ok(Some(_)) => exn::bail!(CliError::transport(
                    "Coordinator response exceeds the size limit"
                )),
                Ok(None) => break,
                Err(_) if !status.is_success() => break,
                Err(error) => {
                    return Err(CliError::transport(error.without_url().to_string()).into());
                }
            }
        }
        let json = serde_json::from_slice::<Value>(&body);
        if !status.is_success() {
            return Err(parse_http_error(status, &body, None).into());
        }
        if body.is_empty() && status.as_u16() == 204 {
            return Ok(Value::Null);
        }
        json.map_err(|_| {
            CliError::transport(format!("Invalid JSON response (HTTP {status})")).into()
        })
    }

    fn scan_progress(p: &Value) -> goose_dataframe::ExecutionProgressSnapshot {
        let n = |key: &str| p[key].as_u64().unwrap_or(0);
        goose_dataframe::ExecutionProgressSnapshot {
            cpu: p["cpu_ns"].as_u64().zip(p["cpu_capacity"].as_u64()),
            phase: p["phase"].as_str().unwrap_or("running").to_owned(),
            current_stage: n("current_stage"),
            total_stages: n("total_stages"),
            splits_done: n("splits_done"),
            splits_total: n("splits_total"),
            rows_scanned: n("rows_scanned"),
            bytes_scanned: n("bytes_scanned"),
            spilled_bytes: n("spilled_bytes"),
            completed_scan_bytes: n("completed_scan_bytes"),
            planned_scan_bytes: p["planned_scan_bytes"].as_u64(),
        }
    }

    pub(crate) async fn wait(
        &self,
        reference: &JobRef,
        color: bool,
    ) -> exn::Result<Value, CliError> {
        let mut progress = repl::ProgressLine::new(color);
        let wait_ms = if progress.enabled() { 150 } else { 1000 };
        loop {
            let j = self
                .call_on(
                    Method::GET,
                    &format!("/api/v1/jobs/{}?wait_ms={wait_ms}", reference.id),
                    None,
                    reference.coordinator.as_deref(),
                )
                .await?;
            if j["job_id"].as_u64() != Some(reference.id)
                || reference
                    .coordinator
                    .as_ref()
                    .is_some_and(|c| j["coordinator_id"].as_str() != Some(c))
            {
                exn::bail!(CliError::transport(
                    "Job reference does not match its coordinator"
                ));
            }
            match j["state"].as_str() {
                Some("SUCCEEDED") => {
                    if progress.enabled() {
                        progress.finish(&Self::scan_progress(&j["progress"]));
                    }
                    return Ok(j);
                }
                Some(state @ ("FAILED" | "CANCELLED")) => {
                    let fallback = if state == "CANCELLED" {
                        goose_ir::ErrorCode::Cancelled
                    } else {
                        goose_ir::ErrorCode::Internal
                    };
                    let code = j["error_code"]
                        .as_str()
                        .and_then(goose_ir::ErrorCode::from_str_name)
                        .unwrap_or(fallback);
                    return Err(
                        CliError::new(code, j["error"].as_str().unwrap_or("Job failed"))
                            .with_remote_location(&j)
                            .with_remote_detail(&j)
                            .into(),
                    );
                }
                Some("QUEUED" | "RUNNING" | "PROVISIONING") => {
                    if progress.enabled() {
                        progress.update_remote(
                            &Self::scan_progress(&j["progress"]),
                            j["needed_workers"].as_u64().unwrap_or(0),
                        );
                    }
                }
                _ => return Err(CliError::internal("Unknown job state").into()),
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    }

    pub async fn query(
        &mut self,
        sql: &str,
        options: &repl::ReplSettings,
    ) -> exn::Result<(), CliError> {
        let mut interrupt = repl::Interrupt::new()?;
        let stdout = io::stdout();
        let mut settings = options.clone();
        settings.render.terminal = stdout.is_terminal();
        let mut out = io::BufWriter::with_capacity(64 * 1024, stdout);
        let elapsed = self
            .query_timed(sql, &settings, &mut out, Some(&mut interrupt))
            .await?;
        out.flush().map_err(repl::output_error)?;
        options.report_time(elapsed)
    }

    pub(crate) async fn query_timed(
        &mut self,
        sql: &str,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
        interrupt: Option<&mut repl::Interrupt>,
    ) -> exn::Result<Option<f64>, CliError> {
        let current = self.workspace.clone();
        let mut layers = self.layers.clone();
        let mut proposed = None;
        if crate::workspace::edit(
            sql,
            &current,
            &self.baseline,
            &mut layers,
            WorkspacePosture::RemoteUntrusted,
            out,
            |spec| {
                proposed = Some(spec);
                Ok(())
            },
        )? {
            if let Some(key) = sql
                .trim()
                .trim_end_matches(';')
                .trim_end()
                .strip_prefix(".settings")
                && matches!(key.trim(), "" | "stage_execution_mode")
                && !current.settings.contains_key("stage_execution_mode")
            {
                let validated = self
                    .call(
                        Method::POST,
                        "/api/v1/jobs/validate-workspace",
                        Some(&json!(&current)),
                    )
                    .await?;
                let mode = validated["default_stage_execution_mode"]
                    .as_str()
                    .unwrap_or("(unspecified)");
                writeln!(out, "stage_execution_mode = {mode} (coordinator)")
                    .map_err(crate::repl::output_error)?;
            }
            if let Some(spec) = proposed {
                self.call(
                    Method::POST,
                    "/api/v1/jobs/validate-workspace",
                    Some(&json!(&spec)),
                )
                .await?;
                self.workspace = spec;
                self.layers = layers;
            }
            return Ok(None);
        }
        self.run_query(sql, settings, out, interrupt).await
    }

    pub(crate) async fn submit(&self, sql: &str) -> exn::Result<JobRef, CliError> {
        let body = json!({"sql": sql, "workspace": self.workspace, "wait_ms": 0});
        let record = self.call(Method::POST, "/api/v1/jobs", Some(&body)).await?;
        Ok(JobRef {
            id: record["job_id"]
                .as_u64()
                .ok_or_else(|| CliError::internal("Missing job ID"))?,
            coordinator: record["coordinator_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
        })
    }

    async fn run_query(
        &self,
        sql: &str,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
        interrupt: Option<&mut repl::Interrupt>,
    ) -> exn::Result<Option<f64>, CliError> {
        let submitted = self.submit(sql);
        tokio::pin!(submitted);
        let Some(interrupt) = interrupt else {
            let reference = submitted.await?;
            return self
                .render_waited_job(&reference, Some(sql), settings, out)
                .await;
        };
        let reference = tokio::select! {
            biased;
            received = interrupt.recv() => {
                received?;
                // Reservation can already have reached the server. Give the immediate
                // submission response time to deliver its ID so the job can be cancelled.
                if let Ok(Ok(reference)) = tokio::time::timeout(
                    std::time::Duration::from_secs(2), &mut submitted
                ).await {
                    self.cancel_interrupted_job(&reference).await;
                }
                exn::bail!(CliError::interrupted());
            }
            response = &mut submitted => response?,
        };

        tokio::select! {
            biased;
            received = interrupt.recv() => {
                received?;
                self.cancel_interrupted_job(&reference).await;
                exn::bail!(CliError::interrupted());
            }
            result = self.render_waited_job(&reference, Some(sql), settings, out) => result,
        }
    }

    async fn cancel_interrupted_job(&self, reference: &JobRef) {
        let path = format!("/api/v1/jobs/{}", reference.id);
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            self.call_on(
                Method::DELETE,
                &path,
                None,
                reference.coordinator.as_deref(),
            ),
        )
        .await;
    }

    pub(crate) async fn render_waited_job(
        &self,
        reference: &JobRef,
        submitted_sql: Option<&str>,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
    ) -> exn::Result<Option<f64>, CliError> {
        let mut job: goose_control::JobRecord =
            serde_json::from_value(self.wait(reference, settings.editor.color).await?)
                .map_err(|e| CliError::transport(format!("Invalid job metadata: {e}")))?;
        let mut request = self
            .http
            .get(format!(
                "{}/api/v1/jobs/{}/results",
                self.base, reference.id
            ))
            .header("Accept", "application/vnd.apache.arrow.stream");
        let coordinator = (!job.coordinator_id.is_empty()).then_some(job.coordinator_id.as_str());
        if let Some(id) = coordinator {
            request = request.header(COORDINATOR_HEADER, id);
        }
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let mut response = request
            .send()
            .await
            .map_err(|e| CliError::transport(e.without_url().to_string()))?;
        check_affinity(&response, coordinator)?;
        if !response.status().is_success() {
            let status = response.status();
            let mut err_body = Vec::new();
            while let Ok(Some(chunk)) = response.chunk().await {
                let remaining = (64 * 1024usize).saturating_sub(err_body.len());
                if remaining == 0 {
                    break;
                }
                err_body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            }
            let fallback = if status == reqwest::StatusCode::GONE {
                "Job results expired"
            } else {
                "Cannot fetch job results"
            };
            let mut err = parse_http_error(status, &err_body, Some(fallback));
            if status == reqwest::StatusCode::GONE && !err.message.contains("Job results expired") {
                err.message = format!("Job results expired ({})", err.message);
            }
            return Err(err.into());
        }
        // Bridge the asynchronous HTTP body to the blocking Arrow reader with bounded backpressure.
        let bridge = std::sync::Arc::new(BodyBridge::new(2));
        let reader_bridge = std::sync::Arc::clone(&bridge);
        let decode = tokio::task::spawn_blocking(move || {
            struct CloseOnDrop(std::sync::Arc<BodyBridge>);
            impl Drop for CloseOnDrop {
                fn drop(&mut self) {
                    self.0.close();
                }
            }
            let _guard = CloseOnDrop(std::sync::Arc::clone(&reader_bridge));
            goose_io::arrow_ipc::decode_batches_from_arrow_ipc(BodyReader {
                bridge: reader_bridge,
                chunk: std::io::Cursor::new(Vec::new()),
            })
        });
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| CliError::transport(e.without_url().to_string()))?
        {
            if !bridge.push(chunk.to_vec()).await {
                break;
            }
        }
        bridge.close();
        let (schema, batches) = decode
            .await
            .map_err(|e| CliError::internal(e.to_string()))?
            .map_err(CliError::from_io)?;
        let stored_sql = std::mem::take(&mut job.sql);
        let result = crate::output::QueryOutput::from(job.into_query_response(schema, batches));
        crate::output::render_sql_output(
            &result,
            &settings.render,
            settings.explain,
            settings.profile,
            out,
            &mut io::stderr().lock(),
        )
        .map_err(repl::output_error)?;
        settings
            .render
            .export_profile(
                &result,
                submitted_sql.unwrap_or(&stored_sql),
                settings.profile,
            )
            .map_err(repl::output_error)?;
        Ok(Some(result.wall_ms))
    }

    pub(crate) fn label(&self) -> &str {
        self.base
            .split_once("://")
            .map_or(&self.base, |(_, host)| host)
    }

    pub(crate) fn workspace(&self) -> &WorkspaceSpec {
        &self.workspace
    }

    pub(crate) async fn check_connection(&self) -> exn::Result<(), CliError> {
        self.call(Method::GET, "/api/v1/jobs?limit=1", None).await?;
        Ok(())
    }
}

type BodyQueue = (
    std::collections::VecDeque<(Vec<u8>, asyncband::semaphore::OwnedSemaphorePermit)>,
    bool,
);

struct BodyBridge {
    slots: std::sync::Arc<asyncband::semaphore::Semaphore>,
    closed: asyncband::event::ManualResetEvent,
    queue: parking_lot::Mutex<BodyQueue>,
    ready: parking_lot::Condvar,
}

impl BodyBridge {
    fn new(capacity: usize) -> Self {
        Self {
            slots: std::sync::Arc::new(asyncband::semaphore::Semaphore::new(capacity)),
            closed: asyncband::event::ManualResetEvent::new(),
            queue: parking_lot::Mutex::new((std::collections::VecDeque::new(), false)),
            ready: parking_lot::Condvar::new(),
        }
    }

    async fn push(&self, chunk: Vec<u8>) -> bool {
        let permit = tokio::select! {
            biased;
            () = self.closed.wait() => return false,
            p = std::sync::Arc::clone(&self.slots).acquire_owned(1) => p,
        };
        let mut guard = self.queue.lock();
        if guard.1 {
            return false;
        }
        guard.0.push_back((chunk, permit));
        drop(guard);
        self.ready.notify_one();
        true
    }

    fn close(&self) {
        self.queue.lock().1 = true;
        self.closed.set();
        self.ready.notify_all();
    }

    fn pop_blocking(&self) -> Option<Vec<u8>> {
        let mut guard = self.queue.lock();
        loop {
            if let Some((chunk, permit)) = guard.0.pop_front() {
                drop(guard);
                drop(permit);
                return Some(chunk);
            }
            if guard.1 {
                return None;
            }
            self.ready.wait(&mut guard);
        }
    }
}

struct BodyReader {
    bridge: std::sync::Arc<BodyBridge>,
    chunk: std::io::Cursor<Vec<u8>>,
}
impl io::Read for BodyReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let n = self.chunk.read(buf)?;
            if n > 0 {
                return Ok(n);
            }
            let Some(chunk) = self.bridge.pop_blocking() else {
                return Ok(0);
            };
            self.chunk = std::io::Cursor::new(chunk);
        }
    }
}

fn parse_http_error(status: reqwest::StatusCode, body: &[u8], fallback: Option<&str>) -> CliError {
    const MAX_HTTP_ERROR_SNIPPET_CHARS: usize = 2048;
    let parsed = serde_json::from_slice::<Value>(body).ok();
    let code = parsed
        .as_ref()
        .and_then(|value| value["error_code"].as_str());
    let detail = parsed.as_ref().and_then(|value| value["error"].as_str());
    let raw = String::from_utf8_lossy(body);
    let detail = detail.unwrap_or(raw.trim());
    let detail = goose_io::redact_uri_in_text(detail);
    let snippet: String = detail
        .chars()
        .filter(|ch| !ch.is_control())
        .take(MAX_HTTP_ERROR_SNIPPET_CHARS)
        .collect();
    let message = if !snippet.is_empty() {
        format!("HTTP {status}: {snippet}")
    } else if let Some(fallback) = fallback {
        fallback.to_owned()
    } else {
        format!("HTTP {status}")
    };
    let mut err = CliError::from_code_or_status(code, status.as_u16(), message);
    if let Some(body) = parsed.as_ref() {
        err = err.with_remote_location(body).with_remote_detail(body);
    }
    err
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    use super::*;

    #[test]
    fn remote_catalog_cache_times_out_applies_backoff_and_resets() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let attempts = Arc::new(AtomicUsize::new(0));
        let respond_ok = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let server_attempts = attempts.clone();
        let server_respond_ok = respond_ok.clone();
        runtime.spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                server_attempts.fetch_add(1, Ordering::SeqCst);
                let ok = server_respond_ok.load(Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = [0u8; 512];
                    let _ = stream.read(&mut buf).await;
                    if ok {
                        let body = r#"{"catalogs":{"c1":{}},"tables":[{"name":"c1.orders","schema_fields":[{"name":"id"}]}]}"#;
                        let reply = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = stream.write_all(reply.as_bytes()).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                });
            }
        });

        let remote = Remote::from_endpoint_and_token(&format!("http://{addr}"), None).unwrap();
        let cache = RemoteCatalogCache::with_timeout(
            remote,
            runtime.handle(),
            std::time::Duration::from_millis(80),
        );

        let t0 = goose_ir::GlobalContext::isolated()
            .unix_micros(1_000_000)
            .build();
        {
            let _ctx = t0.enter();
            assert!(cache.snapshot().tables.is_empty());
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
        }

        // Within the 5s backoff window, repeated Tab completion does not hit the server.
        let t1 = goose_ir::GlobalContext::isolated()
            .unix_micros(3_000_000)
            .build();
        {
            let _ctx = t1.enter();
            assert!(cache.snapshot().tables.is_empty());
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
        }

        respond_ok.store(true, Ordering::SeqCst);
        // Past the 5s backoff window, the next snapshot refreshes automatically.
        let t2 = goose_ir::GlobalContext::isolated()
            .unix_micros(6_500_000)
            .build();
        {
            let _ctx = t2.enter();
            let snap = cache.snapshot();
            assert_eq!(snap.tables, ["c1.orders"]);
            assert_eq!(attempts.load(Ordering::SeqCst), 2);
            // Subsequent calls hit the warm cache without issuing a request.
            assert_eq!(cache.snapshot().tables, ["c1.orders"]);
            assert_eq!(attempts.load(Ordering::SeqCst), 2);
        }

        cache.reset();
        let _ctx = t2.enter();
        assert_eq!(cache.snapshot().tables, ["c1.orders"]);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }
}

#[cfg(test)]
mod workspace_edits {
    use tokio::io::AsyncBufReadExt;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::io::BufReader;

    use super::*;

    #[tokio::test]
    async fn polling_and_cancellation_pin_the_submitting_coordinator() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for method in ["GET", "DELETE"] {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                stream.read_line(&mut line).await.unwrap();
                assert!(line.starts_with(&format!("{method} /api/v1/jobs/7")));
                let mut pinned = false;
                loop {
                    line.clear();
                    assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    pinned |= line
                        .trim()
                        .eq_ignore_ascii_case("x-goose-coordinator-id: one");
                }
                assert!(pinned);
                stream.get_mut().write_all(
                    b"HTTP/1.1 200 OK\r\nX-Goose-Coordinator-Id: two\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
                ).await.unwrap();
            }
        });
        let remote = Remote::from_endpoint_and_token(&format!("http://{address}"), None).unwrap();
        let reference = JobRef {
            id: 7,
            coordinator: Some("one".into()),
        };
        let error = remote.wait(&reference, false).await.unwrap_err();
        assert!(error.to_string().contains("Coordinator changed"));
        remote.cancel_interrupted_job(&reference).await;
        server.await.unwrap();
    }

    #[tokio::test]
    async fn remote_submissions_snapshot_settings_and_rejected_edits_leave_no_trace() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut submissions = Vec::new();
            for _ in 0..6 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut first = String::new();
                stream.read_line(&mut first).await.unwrap();
                let mut size = None;
                loop {
                    let mut line = String::new();
                    stream.read_line(&mut line).await.unwrap();
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((key, value)) = line.split_once(':')
                        && key.eq_ignore_ascii_case("content-length")
                    {
                        size = Some(value.trim().parse::<usize>().unwrap());
                    }
                }
                let mut body = vec![0; size.unwrap()];
                stream.read_exact(&mut body).await.unwrap();
                let body: Value = serde_json::from_slice(&body).unwrap();
                let (status, response) = if first.contains("/validate-workspace ") {
                    if body["settings"]["stage_execution_mode"] == "auto" {
                        (
                            "400 Bad Request",
                            json!({"error":"stage_execution_mode rejected by coordinator"}),
                        )
                    } else {
                        ("200 OK", json!({"declarations":0}))
                    }
                } else {
                    assert!(first.starts_with("POST /api/v1/jobs "));
                    submissions.push(body["workspace"]["settings"]["stage_execution_mode"].clone());
                    ("200 OK", json!({"job_id":submissions.len()}))
                };
                let reply = response.to_string();
                let wire = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                );
                stream.get_mut().write_all(wire.as_bytes()).await.unwrap();
            }
            submissions
        });
        let mut base = WorkspaceSpec::default();
        base.settings
            .insert("stage_execution_mode".into(), json!("interactive"));
        let mut remote = Remote::from_endpoint_and_token(&format!("http://{address}"), None)
            .unwrap()
            .with_workspace(base)
            .unwrap();
        let settings =
            repl::ReplSettings::new(crate::cli::OutputFormat::Table, false, false, false);
        let mut out = Vec::new();
        remote.submit("select 1").await.unwrap();
        assert!(
            remote
                .query_timed(
                    "set stage_execution_mode = \"auto\"",
                    &settings,
                    &mut out,
                    None
                )
                .await
                .is_err()
        );
        remote
            .query_timed(".settings stage_execution_mode", &settings, &mut out, None)
            .await
            .unwrap();
        assert_eq!(
            String::from_utf8(out.clone()).unwrap(),
            "stage_execution_mode = \"interactive\" (Goosefile)\n"
        );
        remote
            .query_timed(
                "set stage_execution_mode = \"batch\"",
                &settings,
                &mut out,
                None,
            )
            .await
            .unwrap();
        remote.submit("select 2").await.unwrap();
        remote
            .query_timed("unset stage_execution_mode", &settings, &mut out, None)
            .await
            .unwrap();
        remote.submit("select 3").await.unwrap();
        assert_eq!(
            server.await.unwrap(),
            vec![json!("interactive"), json!("batch"), json!("interactive")]
        );
    }

    #[test]
    fn parse_http_error_preserves_long_messages_and_error_detail() {
        let long_msg = format!("Division by zero in expression: {}", "x".repeat(600));
        let payload = serde_json::to_vec(&json!({
            "error": long_msg,
            "error_code": "division_by_zero",
            "error_detail": {
                "category": "user",
                "retryable": false,
                "context": {
                    "query_id": "42",
                    "stage_id": 1,
                    "worker_id": "worker-0"
                },
                "causes": [
                    {
                        "code": "division_by_zero",
                        "message": "Division by zero",
                        "location": "crates/goose-vector/src/kernels/arith.rs:445"
                    }
                ],
                "truncated": false
            }
        }))
        .unwrap();

        let err = parse_http_error(
            reqwest::StatusCode::BAD_REQUEST,
            &payload,
            Some("Cannot fetch job results"),
        );
        assert_eq!(err.code, goose_ir::ErrorCode::DivisionByZero);
        assert!(
            err.message.len() > 600,
            "error message should not be truncated at 256 chars: len={}",
            err.message.len()
        );
        let detail = err.detail.as_deref().expect("error_detail parsed");
        assert_eq!(detail.category, "user");
        assert!(!detail.retryable);
        assert_eq!(
            detail.context.as_ref().and_then(|c| c.worker_id.as_deref()),
            Some("worker-0")
        );
        let trace = err.format_trace();
        assert!(trace.contains("query=42"));
        assert!(trace.contains("worker=worker-0"));
        assert!(trace.contains("crates/goose-vector/src/kernels/arith.rs:445"));

        // Empty body falls back to the caller-supplied fallback message.
        let empty_err =
            parse_http_error(reqwest::StatusCode::GONE, b"", Some("Job results expired"));
        assert_eq!(empty_err.code, goose_ir::ErrorCode::Expired);
        assert_eq!(empty_err.message, "Job results expired");
    }
}
