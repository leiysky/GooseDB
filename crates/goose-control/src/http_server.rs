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

#[cfg(test)]
use std::collections::HashMap;
use std::net::SocketAddr;
#[cfg(test)]
use std::sync::Arc;
use std::time::Duration;

use asyncband::semaphore::Semaphore;
use asyncband::shutdown::ShutdownWatch;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use crate::http_protocol::read_http_request;
use crate::http_protocol::spawn_checked;
use crate::http_protocol::write_http_response;
use crate::http_protocol::Authority;
pub(crate) use crate::http_protocol::HttpOut;
use crate::http_protocol::ParsedHttpRequest;
use crate::ControlError;
use crate::ControlPlane;

/// Self-contained Console bundle, also used for offline query profiles.
pub const CONSOLE_HTML: &str = include_str!("../assets/console.html");
pub(super) const HTTP_IO_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CONNECTIONS: usize = 256;
/// Pause after a failed accept. A pending connection that cannot be accepted (for example at
/// the descriptor limit) keeps the listener readable, so retrying at once would spin.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

#[derive(Serialize)]
struct ClusterResponse {
    #[serde(flatten)]
    cluster: crate::ClusterSnapshot,
    sandbox: SandboxPosture,
}

#[derive(Serialize)]
struct SandboxPosture {
    local_path_confinement: bool,
    auth_required: bool,
    memory_limit_bytes: Option<usize>,
    default_max_scan_bytes: Option<u64>,
    default_timeout_ms: Option<u64>,
    scratch_enabled: bool,
    object_cache_enabled: bool,
    max_cell_input_rows: usize,
    max_cell_input_bytes: usize,
    notebooks_enabled: bool,
}

impl SandboxPosture {
    fn from_control(control: &ControlPlane) -> Self {
        let _global = control.global_context().enter();
        let session = control.catalog.read_session();
        let job = &control.jobs.options;
        Self {
            local_path_confinement: matches!(
                session.location_policy().local,
                goose_io::LocalPathPolicy::Confined { .. }
            ),
            auth_required: job.requires_auth(),
            memory_limit_bytes: session.config().memory_limit_bytes,
            default_max_scan_bytes: job.default_max_scan_bytes,
            default_timeout_ms: job.default_timeout_ms,
            scratch_enabled: control.spill_dir.is_some(),
            object_cache_enabled: goose_io::caching::process_cache().is_some(),
            max_cell_input_rows: job.max_input_rows,
            max_cell_input_bytes: job.max_input_bytes,
            notebooks_enabled: job.notebooks_dir.is_some(),
        }
    }
}

/// Async HTTP/1.1 Control Plane API + Embedded White-Box Web Console server.
pub struct HttpControlServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    control: ControlPlane,
}

impl HttpControlServer {
    pub async fn bind(bind_addr: &str, control: ControlPlane) -> exn::Result<Self, ControlError> {
        let listener = TcpListener::bind(bind_addr)
            .await
            .map_err(|e| ControlError::transport(format!("HTTP bind error on {bind_addr}: {e}")))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| ControlError::transport(format!("HTTP local_addr error: {e}")))?;
        if !local_addr.ip().to_canonical().is_loopback()
            && !control.jobs.options.requires_auth()
            && !control.jobs.options.insecure_no_auth
        {
            return Err(ControlError::auth_required("Non-loopback HTTP requires [auth], --token-file, --dev-token or explicit --insecure-no-auth").into());
        }
        Ok(Self {
            listener,
            local_addr,
            control,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn serve(self, shutdown: ShutdownWatch) -> exn::Result<(), ControlError> {
        let mut handlers = tokio::task::JoinSet::new();
        let connections = std::sync::Arc::new(Semaphore::new(MAX_CONNECTIONS));
        loop {
            tokio::select! {
                biased;
                _ = shutdown.shutdown_requested() => {
                    break;
                }
                _ = handlers.join_next(), if !handlers.is_empty() => {}
                accept_res = self.listener.accept() => {
                    match accept_res {
                        Ok((stream, peer)) => {
                            let _ = stream.set_nodelay(true);
                            let Some(permit) = std::sync::Arc::clone(&connections).try_acquire_owned(1) else {
                                log::warn!("HTTP connection limit reached; rejecting connection from {peer}");
                                continue;
                            };
                            let ctrl = self.control.clone();
                            let global = ctrl.global.clone();
                            handlers.spawn(global.scope(async move {
                                let _permit = permit;
                                if let Err(e) = handle_http_connection(stream, ctrl).await {
                                    log::warn!("HTTP connection error from {peer}: {e}");
                                }
                            }));
                        }
                        // A failed accept concerns one pending connection or a transient
                        // resource limit such as the descriptor limit. The listener stays
                        // usable, so back off briefly instead of stopping the coordinator.
                        Err(e) => {
                            log::warn!("HTTP accept error: {e}");
                            tokio::time::sleep(ACCEPT_ERROR_BACKOFF).await;
                        }
                    }
                }
            }
        }
        handlers.shutdown().await;
        Ok(())
    }
}

async fn handle_http_connection(
    mut stream: TcpStream,
    control: ControlPlane,
) -> exn::Result<(), ControlError> {
    let local = stream
        .local_addr()
        .map_err(|e| ControlError::transport(format!("HTTP socket address: {e}")))?;
    let mut leftover = Vec::with_capacity(4096);
    let mut first = true;
    let options = &control.jobs.options;
    let refuses_credential = |path: &str, authorization: Option<&str>| {
        let internal = path.starts_with("/api/v1/internal/worker/");
        let requires_bearer = if internal {
            options.cluster_auth.is_some() || options.requires_auth()
        } else {
            options.requires_auth() && (path.starts_with("/api/v1/") || path == "/metrics")
        };
        requires_bearer && !options.may_authenticate(internal, authorization)
    };
    loop {
        let (resp, keep_alive, chunked) = match tokio::time::timeout(
            HTTP_IO_TIMEOUT,
            read_http_request(&mut stream, &mut leftover, refuses_credential),
        )
        .await
        {
            Ok(Ok(Some(req))) => {
                let ka = req.keep_alive;
                let chunked = req.http_11;
                let abandon = crate::notebooks::abandons_on_disconnect(&req);
                let route = route_request(req, local, &control);
                let response = if abandon {
                    match route_unless_disconnected(&stream, route).await {
                        Some(response) => response,
                        None => return Ok(()),
                    }
                } else {
                    route.await
                };
                (response, ka, chunked)
            }
            Ok(Ok(None)) => return Ok(()),
            Ok(Err(e @ crate::http_protocol::HttpFrameError::Unauthorized)) => (
                HttpOut::json(e.http_status(), &json!({ "error": e.to_string() }))
                    .with_header("WWW-Authenticate", "Bearer"),
                false,
                true,
            ),
            Ok(Err(e)) => (
                HttpOut::json(e.http_status(), &json!({ "error": e.to_string() })),
                false,
                true,
            ),
            Err(_) if !first && leftover.is_empty() => return Ok(()),
            Err(_) => (
                HttpOut::json(408, &json!({ "error": "HTTP request deadline expired" })),
                false,
                true,
            ),
        };
        first = false;
        // A close-delimited HTTP/1.0 stream also ends the connection.
        let keep_alive = keep_alive && (chunked || resp.stream.is_none());
        write_http_response(&mut stream, resp, keep_alive, chunked).await?;
        if !keep_alive {
            return Ok(());
        }
    }
}

/// Drives `route` until it completes or the peer closes its side of the connection. A dropped
/// route releases its request-scoped work; the caller then closes the connection.
async fn route_unless_disconnected(
    stream: &TcpStream,
    route: impl std::future::Future<Output = HttpOut>,
) -> Option<HttpOut> {
    let mut route = std::pin::pin!(route);
    let mut probe = [0u8; 1];
    tokio::select! {
        response = &mut route => return Some(response),
        // Pipelined bytes are the next request, not a disconnect.
        peeked = stream.peek(&mut probe) => {
            if !matches!(peeked, Ok(n) if n > 0) {
                return None;
            }
        }
    }
    Some(route.await)
}

#[derive(Deserialize)]
struct RegisterWorkerRequest {
    instance_id: Option<u64>,
    worker_id: String,
    rpc_addr: String,
    #[serde(default)]
    http_addr: Option<String>,
    #[serde(default = "default_cores")]
    cpu_cores: usize,
}

fn default_cores() -> usize {
    goose_ir::GlobalContext::current().available_parallelism()
}

#[derive(Deserialize)]
struct HeartbeatRequest {
    cache: Option<goose_io::caching::CacheStats>,
    worker_id: String,
    #[serde(deserialize_with = "crate::cluster::generation_json::deserialize")]
    generation: u64,
    #[serde(default)]
    active_tasks: usize,
    #[serde(default)]
    cpu_cores: Option<usize>,
}

#[path = "http_jobs.rs"]
mod jobs;

pub(crate) async fn route_request(
    req: ParsedHttpRequest,
    local: SocketAddr,
    control: &ControlPlane,
) -> HttpOut {
    let is_job = req.path == "/api/v1/jobs" || req.path.starts_with("/api/v1/jobs/");
    let response = route_with_cors(req, local, control).await;
    if is_job {
        response.with_header("X-Goose-Coordinator-Id", &control.jobs.coordinator_id)
    } else {
        response
    }
}

async fn route_with_cors(
    req: ParsedHttpRequest,
    local: SocketAddr,
    control: &ControlPlane,
) -> HttpOut {
    let authority = req.headers.get("host").and_then(|v| Authority::parse(v));
    let internal = req.path.starts_with("/api/v1/internal/worker/");
    let public_without_auth = if internal {
        control.jobs.options.cluster_auth.is_none()
    } else {
        !control.jobs.options.requires_auth()
    };
    if public_without_auth
        && !control.jobs.options.insecure_no_auth
        && !authority.is_some_and(|host| host.matches_socket(local))
    {
        return HttpOut::error(&ControlError::access_denied(
            "Host does not match the local HTTP endpoint",
        ));
    }
    let origin = req
        .headers
        .get("origin")
        .filter(|origin| {
            control.cors_allow_origins.contains(origin)
                && origin.as_str() != "*"
                && !origin.eq_ignore_ascii_case("null")
        })
        .cloned();
    if matches!(req.method.as_str(), "POST" | "DELETE" | "PUT" | "PATCH")
        && origin.is_none()
        && req
            .headers
            .get("origin")
            .is_some_and(|value| !authority.is_some_and(|host| host.matches_origin(value)))
    {
        return HttpOut::error(&ControlError::access_denied(
            "Origin is not allowed for this request",
        ));
    }
    let response = if req.method == "OPTIONS" {
        HttpOut::empty(if origin.is_some() { 204 } else { 403 })
    } else {
        route_authorized_request(req, local, control).await
    };
    if let Some(origin) = origin {
        response
            .with_header("Access-Control-Allow-Origin", origin)
            .with_header("Vary", "Origin")
            .with_header("Access-Control-Expose-Headers", "X-Goose-Coordinator-Id")
            .with_header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
            .with_header(
                "Access-Control-Allow-Headers",
                "Authorization, Content-Type, X-Goose-Tenant, X-Goose-Tenant-Weight, X-Goose-Timeout-Ms",
            )
    } else {
        response
    }
}

async fn route_authorized_request(
    req: ParsedHttpRequest,
    local: SocketAddr,
    control: &ControlPlane,
) -> HttpOut {
    let options = &control.jobs.options;
    let header = req.headers.get("authorization").map(String::as_str);
    let internal = req.path.starts_with("/api/v1/internal/worker/");
    let principal = if internal {
        options
            .cluster_auth
            .as_ref()
            .map_or(!options.requires_auth(), |token| token.authenticate(header))
            .then(|| (goose_io::auth::Principal::operator(), None))
    } else if req.path.starts_with("/api/v1/") || req.path == "/metrics" {
        options.caller(header).await
    } else {
        Some((goose_io::auth::Principal::operator(), None))
    };
    let Some((mut principal, caller)) = principal else {
        return HttpOut::error(&ControlError::auth_required(
            "Bearer authorization required",
        ))
        .with_header("WWW-Authenticate", "Bearer");
    };

    let json_route = matches!(
        req.path.as_str(),
        "/api/v1/jobs"
            | "/api/v1/jobs/validate-workspace"
            | "/api/v1/notebooks/check-versions"
            | "/api/v1/internal/worker/register"
            | "/api/v1/internal/worker/heartbeat"
    ) || (req.path.starts_with("/api/v1/jobs/")
        && (req.path.ends_with("/results") || req.path.ends_with("/column-stats")))
        || ((!req.body.is_empty() || req.headers.contains_key("content-type"))
            && (req.path.starts_with("/api/v1/internal/worker/")
                || req.path.starts_with("/api/v1/admin/workers/"))
            && req.path.ends_with("/drain"));
    if req.method == "POST"
        && json_route
        && !req.headers.get("content-type").is_some_and(|value| {
            value
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .eq_ignore_ascii_case("application/json")
        })
    {
        return HttpOut::error_with_status(
            415,
            &ControlError::invalid_sql("Expected Content-Type application/json"),
        );
    }
    let mut tenant = control.tenant();
    let explicit_tenant = req.headers.get("x-goose-tenant").map(String::as_str);
    if req.path.starts_with("/api/v1/") {
        let id = explicit_tenant;
        let weight = req.headers.get("x-goose-tenant-weight").map(String::as_str);
        if options.requires_auth()
            && !principal.scopes.contains("cluster:admin")
            && (id.is_some_and(|id| id != principal.tenant) || weight.is_some())
        {
            return HttpOut::error(&ControlError::access_denied(
                "Tenant override requires cluster:admin",
            ));
        }
        if id.is_some() || weight.is_some() || options.requires_auth() {
            tenant = match crate::parse_tenant(id.or(Some(&principal.tenant)), weight) {
                Ok(t) => t,
                Err(e) => return HttpOut::error(&e),
            };
        }
    }
    let job_route = req.path == "/api/v1/jobs" || req.path.starts_with("/api/v1/jobs/");
    let admin = principal.scopes.contains("cluster:admin");
    if job_route {
        let query =
            principal.scopes.contains("query:read") || principal.scopes.contains("query:write");
        if !query && (!admin || (req.method == "POST" && req.path == "/api/v1/jobs")) {
            return HttpOut::error(&ControlError::access_denied(
                "Job access requires a compute scope",
            ));
        }
    }
    let notebook_route =
        req.path == "/api/v1/notebooks" || req.path.starts_with("/api/v1/notebooks/");
    let maintenance_table = req
        .path
        .strip_prefix("/api/v1/tables/")
        .and_then(|path| path.strip_suffix("/maintenance"))
        .filter(|name| !name.is_empty() && !name.contains('/'));
    if !internal && !job_route && (req.path.starts_with("/api/v1/") || req.path == "/metrics") {
        let scope = if notebook_route {
            match req.method.as_str() {
                "GET" => "query:read",
                "POST" if req.path == "/api/v1/notebooks/check-versions" => "query:read",
                "PUT" | "DELETE" => "query:write",
                _ => "query:read",
            }
        } else if req.method == "GET"
            && (req.path == "/api/v1/tables" || (maintenance_table.is_some() && !admin))
        {
            "query:read"
        } else {
            "cluster:admin"
        };
        if !principal.scopes.contains(scope) {
            return HttpOut::error(&ControlError::access_denied(format!("Requires {scope}")));
        }
    }
    principal.tenant = tenant.id().into();
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") | ("GET", "/index.html") => return HttpOut::html(200, CONSOLE_HTML),
        ("GET", "/metrics") => return HttpOut::text(200, control.prometheus_metrics()),
        ("GET", "/healthz") => {
            return HttpOut::json(
                200,
                &json!({"status":"ok", "draining":control.is_draining()}),
            );
        }
        ("GET", "/api/v1/internal/worker/bootstrap") => {
            return HttpOut::json(200, &control.worker_bootstrap());
        }
        ("GET", "/readyz") => {
            let draining = control.is_draining();
            return HttpOut::json(
                if draining { 503 } else { 200 },
                &json!({"status": if draining { "draining" } else { "ok" }, "draining": draining}),
            );
        }
        _ => {}
    }

    if req.path.starts_with("/api/v1/") {
        if req
            .headers
            .get("x-goose-timeout-ms")
            .is_some_and(|raw| raw.parse::<u64>().is_err())
        {
            return HttpOut::error(&ControlError::invalid_sql("Invalid X-Goose-Timeout-Ms"));
        }
        if req
            .query
            .get("limit")
            .is_some_and(|raw| raw.parse::<usize>().is_err())
        {
            return HttpOut::error(&ControlError::invalid_sql("Invalid limit"));
        }
    }

    if control.is_draining()
        && req.method == "POST"
        && matches!(
            req.path.as_str(),
            "/api/v1/jobs" | "/api/v1/internal/worker/register"
        )
    {
        return HttpOut::json(503, &json!({"error": "Coordinator is draining"}));
    }
    control.cluster.touch_activity();
    let request_control = || {
        let mut scoped = control.clone().with_tenant(tenant.clone());
        scoped.caller = caller;
        scoped.principal = std::sync::Arc::new(principal);
        scoped
    };
    match (req.method.as_str(), req.path.as_str()) {
        (_, path) if path == "/api/v1/notebooks" || path.starts_with("/api/v1/notebooks/") => {
            let scoped = request_control();
            crate::notebooks::route(&req, local, &scoped).await
        }
        (_, path) if path == "/api/v1/jobs" || path.starts_with("/api/v1/jobs/") => {
            let scoped = request_control();
            jobs::route(
                &req,
                &scoped,
                tenant.clone(),
                if admin {
                    explicit_tenant
                } else {
                    Some(tenant.id())
                },
            )
            .await
        }
        ("GET", path) if path == "/api/v1/tables" || maintenance_table.is_some() => {
            let ctrl = request_control();
            let table = maintenance_table.map(str::to_owned);
            let timeout = request_timeout_ms(&req, None);
            match spawn_checked("Catalog inspection failed", move || {
                let _context = ctrl.global.enter();
                let _tenant = ctrl.enter_tenant();
                let _limits = ctrl.enter_inspection_limits(timeout);
                let check_time = || {
                    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                        Err(ControlError::cancelled("Catalog inspection timed out"))
                    } else {
                        Ok(())
                    }
                };
                check_time()?;
                let response = match table {
                    Some(name) => HttpOut::json(200, &ctrl.catalog_maintenance(&name)?),
                    None => HttpOut::json(200, &ctrl.catalog_view()),
                };
                check_time()?;
                Ok(response)
            })
            .await
            {
                Ok(response) => response,
                Err(error) => HttpOut::error(&error),
            }
        }
        ("GET", "/api/v1/queries") => {
            let limit = req
                .query
                .get("limit")
                .and_then(|s| s.parse::<usize>().ok())
                .unwrap_or(50)
                .clamp(1, 500);
            let queries = control.history.list_for_tenant(limit, explicit_tenant);
            HttpOut::json(200, &json!({ "queries": queries }))
        }
        ("GET", "/api/v1/cluster/worker-slots") => {
            let Some(id) = req.query.get("worker_id") else {
                return HttpOut::error(&ControlError::invalid_sql("worker_id is required"));
            };
            let Some(worker) = control.cluster.registration_snapshot(id) else {
                return HttpOut::error(&ControlError::new(
                    goose_ir::ErrorCode::TableNotFound,
                    "Unknown worker",
                ));
            };
            let after = match req.query.get("after").map(|s| s.parse::<u64>()).transpose() {
                Ok(seq) => seq.unwrap_or(0),
                Err(_) => {
                    return HttpOut::error(&ControlError::invalid_sql("Invalid slot event cursor"))
                }
            };
            let auth = control.cluster.rpc_auth();
            let result = spawn_checked("Read worker slot counters", move || {
                use goose_exec::distributed::{protocol::WireMessage, transport};
                let _auth = transport::RpcAuthScope::enter(auth.as_ref());
                match transport::send_rpc(&worker.rpc_addr, &WireMessage::ReadWorkerSlots { after }).map_err(ControlError::from_distributed)? {
                    WireMessage::WorkerSlots { instance_id, snapshot } if instance_id == worker.instance_id => {
                        let drivers: Vec<_> = snapshot.drivers.into_iter().map(|d| json!({
                            "tenant":d.tenant, "weight":d.weight, "service_ns":d.service_ns, "runnable":d.runnable
                        })).collect();
                        let events: Vec<_> = snapshot.events.into_iter().map(|e| json!({
                            "sequence": e.sequence, "elapsed_ns": e.elapsed_ns, "ticket": e.ticket,
                            "job": e.job, "stage":e.stage, "tenant": e.tenant, "action": e.action as u8, "occupied": e.occupied, "pending": e.pending,
                        })).collect();
                        Ok(json!({"worker_id":worker.worker_id, "instance_id": instance_id, "capacity": snapshot.capacity, "occupied": snapshot.occupied, "pending": snapshot.pending,
                                  "drivers":drivers, "thread_cpu_clock":snapshot.thread_cpu_clock, "remote_payload_bytes":snapshot.remote_payload_bytes, "remote_read_ns":snapshot.remote_read_ns, "elapsed_ns":snapshot.elapsed_ns, "peak": snapshot.peak, "weight_conflicts": snapshot.conflicts, "events": events}))
                    }
                    WireMessage::Error {
                        code,
                        message,
                        report,
                    } => {
                        let mut err = ControlError::new(code, message);
                        if let Some(rep) = report {
                            err = err.with_report(*rep);
                        }
                        Err(err.into())
                    }
                    _ => Err(ControlError::transport("Worker changed during slot sampling").into())
                }
            }).await;
            match result {
                Ok(data) => HttpOut::json(200, &data),
                Err(e) => HttpOut::error(&e),
            }
        }
        ("GET", "/api/v1/cluster") => HttpOut::json(
            200,
            &ClusterResponse {
                cluster: control.cluster.snapshot(&control.mode),
                sandbox: SandboxPosture::from_control(control),
            },
        ),
        ("POST", "/api/v1/internal/worker/register") => {
            let parsed: RegisterWorkerRequest = match parse_json(&req.body) {
                Ok(v) => v,
                Err(resp) => return resp,
            };
            let ctrl = control.clone();
            let worker_id = parsed.worker_id;
            let log_id = worker_id.clone();
            let res = spawn_checked("Join error", move || {
                ctrl.register_worker_instance(
                    worker_id,
                    parsed.rpc_addr,
                    parsed.http_addr,
                    parsed.cpu_cores,
                    parsed.instance_id,
                )
            })
            .await;
            match res {
                Ok(entry) => HttpOut::json(200, &entry),
                Err(e) => {
                    let response = HttpOut::error(&e);
                    goose_io::execution_log::warning("registration_failed", || {
                        // Omit malformed identifiers and never log the request body.
                        let id = crate::ClusterState::valid_worker_id(&log_id).then_some(&log_id);
                        json!({"role":"serve","worker_id":id,"http_status":response.status,
                            "error_code":e.code.as_str(),"errno":goose_io::execution_log::os_errno(&e.message)})
                    });
                    response
                }
            }
        }
        ("POST", "/api/v1/internal/worker/heartbeat") => {
            let parsed: HeartbeatRequest = match parse_json(&req.body) {
                Ok(v) => v,
                Err(resp) => return resp,
            };
            match control.cluster.heartbeat_with_cache(
                &parsed.worker_id,
                Some(parsed.generation),
                parsed.active_tasks,
                parsed.cpu_cores,
                parsed.cache,
            ) {
                Ok(entry) => HttpOut::json(200, &entry),
                Err(e) => HttpOut::error(&e),
            }
        }
        ("GET", "/api/v1/cache" | "/api/v1/cache/stats") => {
            HttpOut::json(200, &control.cache_stats())
        }
        ("GET", "/api/v1/autoscaler/metrics") => {
            let m = control.cluster.autoscaler_metrics();
            HttpOut::json(200, &m)
        }
        (method, path) => {
            route_dynamic_path(method, path, &req.body, control, explicit_tenant).await
        }
    }
}

fn parse_json<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, HttpOut> {
    serde_json::from_slice(body).map_err(HttpOut::bad_json)
}

fn request_timeout_ms(req: &ParsedHttpRequest, body: Option<u64>) -> Option<u64> {
    let header = req
        .headers
        .get("x-goose-timeout-ms")
        .and_then(|v| v.parse::<u64>().ok());
    header.into_iter().chain(body).min()
}

async fn route_dynamic_path(
    method: &str,
    path: &str,
    body: &[u8],
    control: &ControlPlane,
    explicit_tenant: Option<&str>,
) -> HttpOut {
    if method == "GET" {
        // GET /api/v1/queries/{id}
        if let Some(id_str) = path.strip_prefix("/api/v1/queries/") {
            if let Ok(id) = id_str.parse::<u64>() {
                return match control
                    .history
                    .get(id)
                    .filter(|r| explicit_tenant.is_none_or(|id| id == r.tenant_id))
                {
                    Some(rec) => HttpOut::json(200, &rec),
                    None => {
                        HttpOut::json(404, &json!({ "error": format!("Query {id} not found") }))
                    }
                };
            }
        }
    }

    // POST /api/v1/internal/worker/{id}/drain
    if method == "POST" {
        if let Some(rest) = path
            .strip_prefix("/api/v1/internal/worker/")
            .or_else(|| path.strip_prefix("/api/v1/admin/workers/"))
        {
            if let Some(worker_id) = rest.strip_suffix("/drain") {
                if !worker_id.is_empty() && !worker_id.contains('/') {
                    #[derive(Default, Deserialize)]
                    struct DrainRequest {
                        #[serde(
                            default,
                            deserialize_with = "crate::cluster::generation_json::optional"
                        )]
                        generation: Option<u64>,
                    }
                    let request: DrainRequest = if body.is_empty() {
                        DrainRequest::default()
                    } else {
                        match parse_json(body) {
                            Ok(request) => request,
                            Err(resp) => return resp,
                        }
                    };
                    return match control
                        .cluster
                        .drain_worker_generation(worker_id, request.generation)
                    {
                        Ok(entry) => HttpOut::json(200, &entry),
                        Err(e) => HttpOut::error(&e),
                    };
                }
            }
        }
    }

    HttpOut::json(
        404,
        &json!({ "error": format!("Route not found: {method} {path}") }),
    )
}

#[cfg(test)]
mod deadline_tests {
    async fn test_request(mut req: ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
        req.headers.insert("host".into(), "localhost".into());
        req.headers
            .insert("content-type".into(), "application/json".into());
        route_request(req, ([127, 0, 0, 1], 80).into(), control).await
    }

    #[tokio::test]
    async fn authenticated_requests_check_origin_and_json_media_type() {
        let control = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(crate::MemoryJobStore::new(4)),
                crate::JobOptions {
                    auth: Some(crate::BearerToken::new("fixture".into()).unwrap()),
                    cluster_auth: Some(crate::BearerToken::new("worker-fixture".into()).unwrap()),
                    ..Default::default()
                },
            )
            .unwrap();
        for (method, path, credential, extra, status) in [
            ("POST", "/api/v1/jobs", "fixture", None, 415),
            (
                "DELETE",
                "/api/v1/jobs/1",
                "fixture",
                Some(("origin", "https://ui.invalid")),
                403,
            ),
            (
                "POST",
                "/api/v1/internal/worker/test/drain",
                "worker-fixture",
                Some(("content-type", "text/plain")),
                415,
            ),
            (
                "POST",
                "/api/v1/internal/worker/test/drain",
                "fixture",
                None,
                401,
            ),
        ] {
            let mut headers = HashMap::from([
                ("host".into(), "localhost".into()),
                ("authorization".into(), format!("Bearer {credential}")),
            ]);
            if let Some((key, value)) = extra {
                headers.insert(key.into(), value.into());
            }
            let req = ParsedHttpRequest {
                method: method.into(),
                path: path.into(),
                query: Default::default(),
                headers,
                body: Vec::new(),
                keep_alive: false,
                http_11: true,
            };
            assert_eq!(
                route_request(req, ([127, 0, 0, 1], 80).into(), &control)
                    .await
                    .status,
                status
            );
        }
    }

    #[tokio::test]
    async fn api_validates_numeric_values() {
        let control = ControlPlane::new(Default::default());
        let request = |method: &str, path: &str, query, headers| ParsedHttpRequest {
            method: method.into(),
            path: path.into(),
            query,
            headers,
            body: Vec::new(),
            keep_alive: false,
            http_11: true,
        };
        let reply = test_request(
            request(
                "POST",
                "/api/v1/jobs",
                HashMap::new(),
                HashMap::from([("x-goose-timeout-ms".into(), "invalid".into())]),
            ),
            &control,
        )
        .await;
        assert_eq!(reply.status, 400);
        let error: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(error["error_code"], "invalid_sql");
        assert_eq!(error["error_detail"]["category"], "user");
        assert_eq!(error["error_detail"]["retryable"], false);
    }

    #[tokio::test]
    async fn http_error_and_failed_job_emit_redacted_error_detail() {
        let secret_err = ControlError::transport(
            "failed reading s3://user:supersecret@bucket/path?X-Amz-Signature=deadbeef",
        )
        .with_report(
            goose_ir::ErrorReport::new(
                goose_ir::ErrorCode::Transport,
                "failed reading s3://user:supersecret@bucket/path?X-Amz-Signature=deadbeef",
            )
            .with_context(goose_ir::ErrorContext {
                query_id: Some("q-7".into()),
                stage_id: Some(2),
                attempt: Some(1),
                worker_id: Some("worker-1".into()),
                operator: Some("ParquetScan".into()),
            }),
        );
        let out = HttpOut::error(&secret_err);
        assert_eq!(out.status, 500);
        let body: serde_json::Value = serde_json::from_slice(&out.body).unwrap();
        assert_eq!(body["error_code"], "transport");
        assert_eq!(body["error_detail"]["category"], "transient");
        assert_eq!(body["error_detail"]["retryable"], true);
        assert_eq!(body["error_detail"]["context"]["worker_id"], "worker-1");
        let serialized = body.to_string();
        assert!(
            !serialized.contains("supersecret") && !serialized.contains("deadbeef"),
            "credentials must be redacted from HTTP error payload: {serialized}"
        );

        let control = ControlPlane::new(Default::default());
        // Async /api/v1/jobs persists error_detail with query_id on the failed JobRecord.
        let submit = ParsedHttpRequest {
            method: "POST".into(),
            path: "/api/v1/jobs".into(),
            query: HashMap::new(),
            headers: HashMap::new(),
            body: serde_json::to_vec(&json!({ "sql": "SELECT 1 / 0" })).unwrap(),
            keep_alive: false,
            http_11: true,
        };
        let reply = test_request(submit, &control).await;
        assert_eq!(reply.status, 200);
        let submitted: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let job_id = submitted["job_id"].as_u64().expect("job_id");
        let poll = ParsedHttpRequest {
            method: "GET".into(),
            path: format!("/api/v1/jobs/{job_id}"),
            query: HashMap::from([("wait_ms".into(), "2000".into())]),
            headers: HashMap::new(),
            body: Vec::new(),
            keep_alive: false,
            http_11: true,
        };
        let polled = test_request(poll, &control).await;
        assert_eq!(polled.status, 200);
        let record: serde_json::Value = serde_json::from_slice(&polled.body).unwrap();
        assert_eq!(record["state"], "FAILED");
        assert_eq!(record["error_code"], "division_by_zero");
        assert_eq!(record["error_detail"]["category"], "user");
        assert_eq!(record["error_detail"]["retryable"], false);
        assert_eq!(
            record["error_detail"]["context"]["query_id"],
            job_id.to_string()
        );
    }

    use super::*;

    #[tokio::test]
    async fn trusted_headers_bind_job_records_and_live_telemetry() {
        let plain = ControlPlane::new(Default::default());
        let secured = ControlPlane::new(Default::default())
            .with_job_store(
                Arc::new(crate::MemoryJobStore::new(64)),
                crate::JobOptions {
                    auth: Some(crate::BearerToken::new("fixture".into()).unwrap()),
                    ..Default::default()
                },
            )
            .unwrap();
        let request =
            |path: &str, id: &str, weight: &str, body: serde_json::Value| ParsedHttpRequest {
                method: "POST".into(),
                path: path.into(),
                query: Default::default(),
                headers: HashMap::from([
                    ("authorization".into(), "Bearer fixture".into()),
                    ("x-goose-tenant".into(), id.into()),
                    ("x-goose-tenant-weight".into(), weight.into()),
                ]),
                body: serde_json::to_vec(&body).unwrap(),
                keep_alive: false,
                http_11: true,
            };
        let mut tables = request("/api/v1/tables", "acme", "300", json!(null));
        tables.method = "GET".into();
        tables
            .headers
            .insert("x-goose-timeout-ms".into(), "0".into());
        let response = test_request(tables, &secured).await;
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["error_code"],
            "cancelled"
        );
        let sql = json!({"sql":"SELECT 1"});
        assert_eq!(
            test_request(request("/api/v1/jobs", "acme", "300", sql.clone()), &plain)
                .await
                .status,
            200
        );
        for (id, w) in [("acme", "0"), ("bad name", "300"), ("acme", "1.0")] {
            assert_eq!(
                test_request(request("/api/v1/jobs", id, w, sql.clone()), &secured)
                    .await
                    .status,
                400
            );
        }
        let resp = test_request(request("/api/v1/jobs", "acme", "300", sql), &secured).await;
        assert_eq!(resp.status, 200);
        let body: serde_json::Value = serde_json::from_slice(&resp.body).unwrap();
        assert_eq!(body["tenant_id"], "acme");
        assert_eq!(body["tenant_weight"], 300);
        let rec = &secured.history.list(1)[0];
        assert_eq!((&*rec.tenant_id, rec.tenant_weight), ("acme", 300));
        let metrics = secured.prometheus_metrics();
        assert!(metrics.contains(r#"goose_tenant_queries_total{tenant="acme"} 1"#));
        assert!(metrics.contains(r#"goose_tenant_active_queries{tenant="acme"} 0"#));
        for id in ["acme", "second"] {
            let body = json!({"sql":"SELECT 19","tenant":{"id":"forged","weight":9900},"tenant_id":"forged","idempotency_key":"same"});
            let resp = test_request(request("/api/v1/jobs", id, "300", body), &secured).await;
            assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));
        }
        for id in ["acme", "second"] {
            let record = secured.jobs.store.find_for_tenant(id, "same").unwrap();
            assert_eq!((record.tenant_id.as_str(), record.tenant_weight), (id, 300));
        }
        let job = secured
            .jobs
            .store
            .find_for_tenant("acme", "same")
            .unwrap()
            .job_id;
        let qid = secured.history.list_for_tenant(1, Some("acme"))[0].query_id;
        for (method, path) in [
            ("GET", format!("/api/v1/jobs/{job}")),
            ("GET", format!("/api/v1/jobs/{job}/results")),
            ("DELETE", format!("/api/v1/jobs/{job}")),
            ("GET", format!("/api/v1/queries/{qid}")),
        ] {
            let mut get = request(&path, "second", "300", json!({}));
            get.method = method.into();
            assert_eq!(test_request(get, &secured).await.status, 404);
        }
        for key in ["queries", "jobs"] {
            let mut get = request(&format!("/api/v1/{key}"), "second", "300", json!({}));
            get.method = "GET".into();
            let response = test_request(get, &secured).await;
            assert_eq!(response.status, 200);
            let page: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
            let rows = page[key].as_array().unwrap();
            assert!(!rows.is_empty());
            assert!(rows.iter().all(|r| r["tenant_id"] == "second"));
        }
    }

    #[tokio::test]
    async fn duplicate_tenant_headers_are_bad_requests() {
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        for name in ["X-Goose-Tenant", "X-Goose-Tenant-Weight"] {
            let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let (mut socket, _) = listener.accept().await.unwrap();
            client
                .write_all(
                    format!("GET /api/v1/queries HTTP/1.1\r\n{name}: 100\r\n{name}: 100\r\n\r\n")
                        .as_bytes(),
                )
                .await
                .unwrap();
            let error = read_http_request(&mut socket, &mut Vec::new(), |_, _| false)
                .await
                .err()
                .unwrap();
            assert_eq!(error.http_status(), 400);
        }
    }

    #[test]
    fn utilization_is_live_and_releases_refs_on_errors_and_cancellation() {
        let host = goose_ir::GlobalContext::isolated().build();
        host.set_extension(Arc::new(
            goose_exec::ExecGlobalContext::with_morsel_threads(1),
        ));
        let control = ControlPlane::new(Default::default()).with_global_context(host.clone());
        let _host = host.enter();
        let a = goose_ir::TenantTag::new("a", 100).unwrap();
        let b = goose_ir::TenantTag::new("b", 300).unwrap();
        let hold = |tag: &goose_ir::TenantTag| {
            let _t = tag.enter();
            control.cluster.begin_query()
        };
        let active = (hold(&a), hold(&b));
        let rows = crate::metrics::tenant_utilizations(&control.cluster);
        assert_eq!(
            rows.iter()
                .map(|r| r.effective_share_pct)
                .collect::<Vec<_>>(),
            [25.0, 75.0]
        );
        drop(active);
        let ctrl = control.with_tenant(a.clone());
        assert!(ctrl.execute_sql("SELECT missing_column", None).is_err());
        assert_eq!(
            ctrl.execute_sql_with_cancel(
                "SELECT SUM(generate_series) FROM generate_series(1, 16)",
                None,
                Arc::new(std::sync::atomic::AtomicBool::new(true))
            )
            .unwrap_err()
            .code,
            goose_ir::ErrorCode::Cancelled
        );
        assert!(crate::metrics::tenant_utilizations(&ctrl.cluster)
            .iter()
            .all(|r| r.active_queries == 0));
        let _ambient = b.enter();
        let default = ctrl.with_tenant(goose_ir::TenantTag::default());
        default.execute_sql("SELECT 1", None).unwrap();
        assert_eq!(default.history.list(1)[0].tenant_id, "default");
    }

    #[tokio::test]
    async fn cors_is_opt_in_and_health_exposes_only_probe_fields() {
        let make_request = |method: &str, origin: &str| ParsedHttpRequest {
            method: method.into(),

            path: "/healthz".into(),

            query: Default::default(),
            headers: HashMap::from([("origin".into(), origin.into())]),
            body: vec![],
            keep_alive: false,
            http_11: true,
        };
        let default = ControlPlane::new(Default::default());
        let response = test_request(make_request("OPTIONS", "https://ui.example"), &default).await;
        assert_eq!(response.status, 403);
        assert!(response.extra_headers.is_empty());
        let configured = ControlPlane::new(crate::ControlPlaneConfig {
            cors_allow_origins: vec!["https://ui.example".into()],
            ..Default::default()
        });
        let response = test_request(
            make_request("OPTIONS", "https://other.example"),
            &configured,
        )
        .await;
        assert_eq!(response.status, 403);
        assert!(response.extra_headers.is_empty());
        let response =
            test_request(make_request("OPTIONS", "https://ui.example"), &configured).await;
        assert_eq!(response.status, 204);
        assert!(response
            .extra_headers
            .contains(&("Vary".into(), "Origin".into())));
        assert!(response.extra_headers.contains(&(
            "Access-Control-Expose-Headers".into(),
            "X-Goose-Coordinator-Id".into()
        )));
        assert!(response.extra_headers.contains(&(
            "Access-Control-Allow-Origin".into(),
            "https://ui.example".into()
        )));
        let response =
            test_request(make_request("GET", "https://other.example"), &configured).await;
        let health: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(health, json!({"status":"ok", "draining":false}));
        assert!(response.extra_headers.is_empty());
    }

    #[tokio::test]
    async fn server_ingress_enforces_local_and_http_location_policy() {
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir(&dir).unwrap();
        let csv = dir.join("data.csv");
        std::fs::write(&csv, "x\n1\n").unwrap();
        let path = csv.to_str().unwrap();
        let default = ControlPlane::new(Default::default());
        assert!(default.inspect_source(path).is_err());
        let control = ControlPlane::new(crate::ControlPlaneConfig {
            allowed_local_roots: vec![csv.clone()],
            ..Default::default()
        });
        assert!(control.inspect_source(path).is_ok());
        assert!(control
            .execute_sql(&format!("SELECT * FROM read_csv('{path}')"), None)
            .is_ok());
        let req = |sql: &str| ParsedHttpRequest {
            method: "POST".into(),
            path: "/api/v1/jobs".into(),
            query: Default::default(),
            headers: Default::default(),
            body: serde_json::to_vec(&json!({"sql": sql})).unwrap(),
            keep_alive: false,
            http_11: true,
        };
        let allowed =
            test_request(req(&format!("SELECT * FROM read_csv('{path}')")), &control).await;
        assert_eq!(allowed.status, 200);
        for sql in [
            format!("ATTACH '{}' AS parent", dir.display()),
            "ATTACH 'http://localhost' AS outside".to_owned(),
        ] {
            assert_eq!(test_request(req(&sql), &control).await.status, 400);
        }
        let output = dir.join("out.csv");
        assert!(control
            .execute_sql(&format!("COPY (SELECT 1) TO '{}'", output.display()), None)
            .is_err());
        assert!(!output.exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn job_rejects_retired_workspace_sql_before_reservation() {
        let control = ControlPlane::new(Default::default());
        for sql in [
            "ATTACH 'example' AS a",
            "DETACH a",
            "CREATE SECRET s (TYPE bearer)",
            "DROP SECRET s",
            "SHOW SECRETS",
            "USE main",
            "SET nested=true",
        ] {
            let request = ParsedHttpRequest {
                method: "POST".into(),
                path: "/api/v1/jobs".into(),
                query: Default::default(),
                headers: Default::default(),
                body: serde_json::to_vec(&json!({"sql":sql})).unwrap(),
                keep_alive: false,
                http_11: true,
            };
            let response = test_request(request, &control).await;
            assert_eq!(response.status, 400, "{sql}");
        }
        assert!(control.jobs.store.list(None, 100).is_empty());
    }

    #[test]
    fn header_and_body_share_the_shortest_request_timeout() {
        let req = ParsedHttpRequest {
            method: "POST".into(),

            path: String::new(),

            query: Default::default(),
            headers: HashMap::from([("x-goose-timeout-ms".into(), "7".into())]),
            body: vec![],
            keep_alive: false,
            http_11: true,
        };
        assert_eq!(request_timeout_ms(&req, Some(2500)), Some(7));
        assert_eq!(request_timeout_ms(&req, Some(2)), Some(2));
    }
}
