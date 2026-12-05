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

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;
use std::time::SystemTime;

use asyncband::semaphore::Semaphore;
use futures_core::Stream;
use goose_ir::TenantTag;
use http::Request;
use http::Response;
use opendal::Buffer;
use opendal::HttpBody;
use opendal::HttpTransport;
use opendal::HttpTransporter;
use tokio::time::Instant;

use crate::io_scheduler::acquire_wire;
use crate::io_scheduler::inherited_read;
use crate::io_scheduler::AdmittedRead;
use crate::io_scheduler::ObjectIoPermit;
use crate::io_scheduler::WeightedIoLimiter;

pub(super) fn retry_after(headers: &http::HeaderMap) -> Option<Duration> {
    let text = headers
        .get(http::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
        return Some(Duration::from_secs(text.parse().unwrap_or(u64::MAX)));
    }
    let date = chrono::DateTime::parse_from_rfc2822(text).ok()?;
    Some(
        SystemTime::from(date)
            .duration_since(goose_ir::GlobalContext::current().now_system_time())
            .unwrap_or_default(),
    )
}

// One instance per logical operation; unrelated requests can use this object's quota
// while OpenDAL sleeps. Its normal RetryLayer still decides whether each operation is replayable.
pub(super) struct ScheduledTransport {
    shuffle_observer: Option<goose_vector::source::ShuffleRequestObserver>,
    inner: HttpTransporter,
    deadline: goose_vector::QueryDeadline,
    queue: Arc<WeightedIoLimiter>,
    slots: Arc<Semaphore>,
    tenant: TenantTag,
    metrics: Arc<crate::ObjectStoreMetrics>,
    wire_reads: Arc<crate::object_store::WireReads>,
    read_limits: [Option<Arc<WeightedIoLimiter>>; 2],
    expiry: Option<i64>,
    inherited: Option<Arc<AdmittedRead>>,
    wait: Mutex<Option<RetryWindow>>,
    cleanup_wait: Mutex<Option<RetryWindow>>,
    upload: Option<Arc<AtomicBool>>,
    previous_throttle: std::sync::atomic::AtomicU16,
    probe_allowed: Option<Arc<std::sync::atomic::AtomicBool>>,
}
#[derive(Copy, Clone)]
enum RetryWindow {
    Until(Instant),
    Exhausted,
}
impl ScheduledTransport {
    pub(super) fn new(
        inner: HttpTransporter,
        store: &super::OpenDalObjectStore,
        store_scope: &str,
        probe_allowed: Option<Arc<std::sync::atomic::AtomicBool>>,
        expiry: Option<i64>,
    ) -> Self {
        Self {
            inner,
            shuffle_observer: crate::shuffle_store::SHUFFLE_OBSERVER
                .try_with(Clone::clone)
                .ok(),
            deadline: crate::object_store::io_deadline(),
            tenant: TenantTag::current(),
            metrics: store.metrics.clone(),
            wire_reads: store.wire_reads.clone(),
            read_limits: crate::object_store::query_scan().read_limiters(store_scope),
            inherited: inherited_read(&store.queue),
            queue: store.queue.clone(),
            slots: store.slots.clone(),
            wait: Mutex::new(None),
            cleanup_wait: Mutex::new(None),
            upload: crate::shuffle_store::UPLOAD_CANCEL
                .try_with(Clone::clone)
                .ok(),
            previous_throttle: Default::default(),
            probe_allowed,
            expiry,
        }
    }
}
fn deadline_expired() -> opendal::Error {
    opendal::Error::new(opendal::ErrorKind::Unexpected, "Storage deadline expired").set_source(
        crate::IoError::new(goose_ir::ErrorCode::Cancelled, "Storage deadline expired"),
    )
}

impl ScheduledTransport {
    fn retry_at(wait: &Mutex<Option<RetryWindow>>) -> opendal::Result<Option<Instant>> {
        match *wait.lock().unwrap_or_else(|e| e.into_inner()) {
            Some(RetryWindow::Exhausted) => Err(opendal::Error::new(
                opendal::ErrorKind::RateLimited,
                "Retry-After exceeds the storage request budget",
            )),
            Some(RetryWindow::Until(t)) if t > Instant::now() => Ok(Some(t)),
            _ => Ok(None),
        }
    }
    async fn reserve(
        &self,
        estimate: u64,
        is_read: bool,
        wait: &Mutex<Option<RetryWindow>>,
    ) -> opendal::Result<ObjectIoPermit> {
        loop {
            if let Some(until) = Self::retry_at(wait)? {
                tokio::time::sleep_until(until).await;
                continue;
            }
            let permit = acquire_wire(
                &self.queue,
                &self.slots,
                &self.tenant,
                estimate,
                self.inherited.as_deref(),
                if is_read {
                    &self.read_limits
                } else {
                    &[None, None]
                },
            )
            .await;
            if Self::retry_at(wait)?.is_none() {
                return Ok(permit);
            }
            // Another part of this operation was throttled while this one queued.
            drop(permit);
        }
    }
}
type Interrupted = Pin<Box<dyn Future<Output = opendal::Error> + Send + Sync>>;

fn interruption(
    cancel: Option<Arc<AtomicBool>>,
    deadline: goose_vector::QueryDeadline,
) -> Option<Interrupted> {
    let remaining = deadline.remaining_ms();
    if cancel.is_none() && remaining.is_none() {
        return None;
    }
    Some(Box::pin(async move {
        let cancelled = async {
            let Some(flag) = cancel else {
                return std::future::pending().await;
            };
            crate::object_store::wait_for_cancellation(&flag).await;
            opendal::Error::new(
                opendal::ErrorKind::Unexpected,
                "Object shuffle job cancelled",
            )
            .set_source(crate::IoError::new(
                goose_ir::ErrorCode::Cancelled,
                "Object shuffle job cancelled",
            ))
        };
        if let Some(ms) = remaining {
            if ms == 0 {
                return deadline_expired();
            }
            tokio::select! { e = cancelled => e, () = tokio::time::sleep(Duration::from_millis(ms)) => deadline_expired() }
        } else {
            cancelled.await
        }
    }))
}

async fn stopped(stop: &mut Option<Interrupted>) -> opendal::Error {
    match stop {
        Some(future) => future.await,
        None => std::future::pending().await,
    }
}

impl HttpTransport for ScheduledTransport {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let sent = req.body().len() as u64;
        let bounds = req
            .headers()
            .get(http::header::RANGE)
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.strip_prefix("bytes="))
            .and_then(|s| s.split_once('-'))
            .and_then(|(lo, hi)| {
                Some((
                    lo.parse::<u64>().ok()?,
                    if hi.is_empty() {
                        None
                    } else {
                        Some(hi.parse::<u64>().ok()?.checked_add(1)?)
                    },
                ))
            });
        let is_get = req.method() == http::Method::GET;
        let estimated = bounds.and_then(|(lo, hi)| hi?.checked_sub(lo)).unwrap_or(0);
        let cleanup = (req.method() == http::Method::DELETE)
            .then(|| crate::shuffle_store::ABORT_DEADLINE.try_with(|d| *d).ok())
            .flatten();
        let deadline = cleanup.unwrap_or_else(|| {
            [self.deadline, crate::object_store::io_deadline()]
                .into_iter()
                .min_by_key(|d| d.remaining_ms().unwrap_or(u64::MAX))
                .unwrap()
        });
        let wait = if cleanup.is_some() {
            &self.cleanup_wait
        } else {
            &self.wait
        };
        let mut stop = interruption(
            if cleanup.is_some() {
                None
            } else {
                self.upload.clone()
            },
            deadline,
        );
        let mut permit = tokio::select! {
            biased;
            e = stopped(&mut stop) => return Err(e),
            p = self.reserve(sent.max(estimated), is_get || req.method() == http::Method::HEAD, wait) => p?,
        };
        // Once multipart initiation is dispatched, obtain its upload ID before reporting
        // cancellation so the writer can abort it. The normal transfer timeout still applies.
        if self.upload.is_some()
            && req.method() == http::Method::POST
            && req
                .uri()
                .query()
                .is_some_and(|q| q.split('&').any(|v| matches!(v, "uploads" | "uploads=")))
        {
            stop = interruption(
                None,
                goose_vector::QueryDeadline::after_ms(Some(
                    super::DEFAULT_OP_TIMEOUT.as_millis() as u64
                )),
            );
        }
        if self
            .expiry
            .is_some_and(|expiry| expiry <= crate::credentials::current_epoch_ms())
        {
            return Err(opendal::Error::new(
                opendal::ErrorKind::PermissionDenied,
                "Scoped storage credential expired before HTTP attempt",
            ));
        }
        permit.transferred(sent);
        let is_head = req.method() == http::Method::HEAD;
        let inflight = (req.method() == http::Method::GET).then(|| {
            crate::object_store::InflightGuard::wire(
                self.metrics.clone(),
                &self.wire_reads,
                (estimated > 0).then_some(estimated),
            )
        });
        let retry_safe = is_head || is_get;
        let timeout = if is_get {
            super::DEFAULT_IO_TIMEOUT
        } else {
            super::DEFAULT_OP_TIMEOUT
        };
        if retry_safe {
            let counter = match self
                .previous_throttle
                .swap(0, std::sync::atomic::Ordering::Relaxed)
            {
                503 => Some(&self.metrics.retries_after_503),
                429 => Some(&self.metrics.retries_after_429),
                _ => None,
            };
            if let Some(counter) = counter {
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        // Scope starts after admission. A dropped attempt (including a losing hedge)
        // still contributes an attempted request and its consumed bytes.
        let mut sample = self
            .shuffle_observer
            .as_ref()
            .filter(|_| is_get || req.method() == http::Method::PUT)
            .map(|observe| ShuffleHttpSample {
                observe: observe.clone(),
                get: is_get,
                start: fastant::Instant::now(),
                bytes: if is_get { 0 } else { sent },
                success: false,
            });
        let response = tokio::select! {
            biased;
            e = stopped(&mut stop) => return Err(e),
            res = tokio::time::timeout(timeout, self.inner.fetch(req)) => res.map_err(|_| transfer_timeout(retry_safe))?,
        }
            .map_err(|e| if retry_safe { e } else { e.set_permanent() })?;
        let status = response.status().as_u16();
        if matches!(status, 503 | 429) {
            let counter = if status == 503 {
                &self.metrics.service_unavailable
            } else {
                &self.metrics.too_many_requests
            };
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if retry_safe {
                self.previous_throttle
                    .store(status, std::sync::atomic::Ordering::Relaxed);
            }
            let delay = retry_after(response.headers())
                .unwrap_or_default()
                .max(Duration::from_secs(1));
            let now = crate::credentials::current_epoch_ms().max(0) as u64;
            self.metrics.hedge_cooldown_until_ms.fetch_max(
                now.saturating_add(u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)),
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        if is_get && response.status() == http::StatusCode::PARTIAL_CONTENT {
            let validate = || -> exn::Result<(), crate::IoError> {
                let reply = super::http_range::RangeReply::parse(response.headers())?;
                match bounds {
                    Some((lo, Some(hi))) => reply.require_span(lo, hi),
                    Some((lo, None)) => reply.require_from(lo),
                    None => {
                        Err(crate::IoError::transport("Unrequested HTTP partial response").into())
                    }
                }
            };
            validate().map_err(|e| {
                opendal::Error::new(opendal::ErrorKind::Unexpected, e.message.clone())
            })?;
        }
        if is_get
            && response.status() == http::StatusCode::OK
            && bounds.is_some_and(|(lo, _)| lo != 0)
        {
            return Err(opendal::Error::new(
                opendal::ErrorKind::Unexpected,
                "Object server ignored a nonzero byte offset",
            ));
        }
        if is_head {
            if let Some(flag) = &self.probe_allowed {
                flag.store(
                    matches!(response.status().as_u16(), 403 | 405 | 501),
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
        }
        if let Some(delay) = retry_after(response.headers())
            .filter(|_| response.status().is_client_error() || response.status().is_server_error())
        {
            let mut wait = wait.lock().unwrap_or_else(|e| e.into_inner());
            if deadline
                .remaining_ms()
                .is_some_and(|ms| delay >= Duration::from_millis(ms))
            {
                return Err(deadline_expired());
            }
            let until = Instant::now().checked_add(delay);
            if deadline.remaining_ms().is_none() && delay > super::DEFAULT_OP_TIMEOUT
                || until.is_none()
            {
                *wait = Some(RetryWindow::Exhausted);
            } else if let Some(until) =
                until.filter(|_| !matches!(*wait, Some(RetryWindow::Exhausted)))
            {
                if !matches!(*wait,Some(RetryWindow::Until(old)) if old>=until) {
                    *wait = Some(RetryWindow::Until(until));
                }
            }
        }
        let successful = response.status().is_success();
        let expected_bytes = response
            .headers()
            .get(http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
        if !is_get || expected_bytes == Some(0) {
            if let Some(sample) = &mut sample {
                sample.success = successful;
            }
            drop(sample.take());
        }
        Ok(response.map(|body| {
            body.map_inner(|stream| {
                Box::new(AdmittedBody {
                    sample,
                    successful,
                    expected_bytes,
                    stop,
                    stream,
                    inflight,
                    retry_safe,
                    timeout,
                    idle: None,
                    permit: Some(permit),
                    bytes: sent,
                })
            })
        }))
    }
}

fn transfer_timeout(retry_safe: bool) -> opendal::Error {
    let error = opendal::Error::new(
        opendal::ErrorKind::Unexpected,
        "Object storage HTTP transfer timed out",
    );
    if retry_safe {
        error.set_temporary()
    } else {
        error
    }
}
struct ShuffleHttpSample {
    observe: goose_vector::source::ShuffleRequestObserver,
    get: bool,
    start: fastant::Instant,
    bytes: u64,
    success: bool,
}
impl Drop for ShuffleHttpSample {
    fn drop(&mut self) {
        (self.observe)(self.get, self.bytes, self.start.elapsed(), self.success);
    }
}
struct AdmittedBody<S> {
    sample: Option<ShuffleHttpSample>,
    successful: bool,
    expected_bytes: Option<u64>,
    stop: Option<Interrupted>,
    retry_safe: bool,
    timeout: Duration,
    inflight: Option<crate::object_store::InflightGuard<Arc<crate::ObjectStoreMetrics>>>,
    idle: Option<Pin<Box<tokio::time::Sleep>>>,
    stream: S,
    permit: Option<ObjectIoPermit>,
    bytes: u64,
}
impl<S: Stream<Item = opendal::Result<Buffer>> + Unpin> Stream for AdmittedBody<S> {
    type Item = opendal::Result<Buffer>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.permit.is_none() {
            return Poll::Ready(None);
        }
        if let Some(stop) = self.stop.as_mut() {
            if let Poll::Ready(error) = stop.as_mut().poll(cx) {
                self.inflight.take();
                self.permit.take();
                return Poll::Ready(Some(Err(error)));
            }
        }
        let next = Pin::new(&mut self.stream).poll_next(cx);
        match &next {
            Poll::Pending => {
                let timeout = self.timeout;
                let idle = self
                    .idle
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
                if std::future::Future::poll(idle.as_mut(), cx).is_pending() {
                    return Poll::Pending;
                }
                self.inflight.take();
                self.permit.take();
                return Poll::Ready(Some(Err(transfer_timeout(self.retry_safe))));
            }
            Poll::Ready(Some(Ok(buffer))) => {
                let expected = self.expected_bytes;
                let successful = self.successful;
                if let Some(sample) = &mut self.sample {
                    sample.bytes = sample.bytes.saturating_add(buffer.len() as u64);
                    if expected == Some(sample.bytes) && successful {
                        sample.success = true;
                        self.sample.take();
                    }
                }
                self.bytes = self.bytes.saturating_add(buffer.len() as u64);
                let bytes = self.bytes;
                if let Some(permit) = &mut self.permit {
                    permit.transferred(bytes);
                }
            }
            Poll::Ready(_) => {
                let ok = matches!(next, Poll::Ready(None)) && self.successful;
                if let Some(mut sample) = self.sample.take() {
                    sample.success =
                        ok && self.expected_bytes.is_none_or(|len| len == sample.bytes);
                }
                self.inflight.take();
                self.permit.take();
            }
        }
        self.idle = None;
        match next {
            Poll::Ready(Some(Err(e))) if !self.retry_safe => {
                Poll::Ready(Some(Err(e.set_permanent())))
            }
            other => other,
        }
    }
}
