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

use goose_io::execution_log::TARGET;
use goose_io::execution_log::event;
use logforth::filter::rustlog::RustLogFilterBuilder;
use serde_json::json;

#[derive(Debug)]
struct DaemonLayout;

impl logforth::Layout for DaemonLayout {
    fn format(
        &self,
        record: &logforth::record::Record,
        diags: &[Box<dyn logforth::Diagnostic>],
    ) -> Result<Vec<u8>, logforth::Error> {
        if record.target() == TARGET {
            return Ok(record.payload().to_string().into_bytes());
        }
        logforth::layout::PlainTextLayout::default().format(record, diags)
    }
}

pub(super) fn install() {
    let _ = logforth::starter_log::stderr()
        .layout(DaemonLayout)
        .filter(RustLogFilterBuilder::from_default_env_or("warn,goose_execution=info").build())
        .try_apply();
}

pub(super) struct StartupMemory {
    pub limit: Option<usize>,
    pub stage: Option<usize>,
    pub shuffle: Option<usize>,
    pub worker_pool: Option<usize>,
    pub slot_capacity: Option<usize>,
}

pub(super) fn startup(
    role: &str,
    worker: Option<&str>,
    threads: usize,
    memory: impl FnOnce() -> StartupMemory,
    scratch: Option<&std::path::Path>,
) {
    event("startup", || {
        #[cfg(unix)]
        let limits = {
            let mut limits = std::mem::MaybeUninit::<libc::rlimit>::uninit();
            // SAFETY: getrlimit initializes the provided struct on success.
            unsafe {
                (libc::getrlimit(libc::RLIMIT_NOFILE, limits.as_mut_ptr()) == 0).then(|| {
                    let limit = limits.assume_init();
                    [limit.rlim_cur, limit.rlim_max]
                })
            }
        };
        #[cfg(not(unix))]
        let limits: Option<[u64; 2]> = None;
        let memory = memory();
        json!({"role": role, "version":env!("CARGO_PKG_VERSION"), "scratch_configured":scratch.is_some(), "slot_capacity":memory.slot_capacity,
            "scratch_free_bytes":scratch.and_then(free_bytes), "worker_id":worker, "pid":std::process::id(), "threads":threads,
            "memory_limit_bytes":memory.limit,"stage_memory_limit_bytes":memory.stage,
            "shuffle_pool_limit_bytes":memory.shuffle,"worker_pool_limit_bytes":memory.worker_pool,"fd_soft_limit":limits.map(|v| v[0]),"fd_hard_limit":limits.map(|v| v[1])})
    });
}

#[cfg(unix)]
fn free_bytes(path: &std::path::Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    // The configured directory can be created lazily on first spill.
    let root = path
        .ancestors()
        .find(|p| p.exists())
        .unwrap_or(std::path::Path::new("."));
    let path = std::ffi::CString::new(root.as_os_str().as_bytes()).ok()?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path is NUL terminated; statvfs initializes stat on success.
    let stat = unsafe {
        if libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) != 0 {
            return None;
        }
        stat.assume_init()
    };
    u64::try_from(u128::from(stat.f_bavail) * u128::from(stat.f_frsize)).ok()
}

#[cfg(not(unix))]
fn free_bytes(_: &std::path::Path) -> Option<u64> {
    None
}

/// Linux exposes the current descriptor count as the size of /proc/self/fd.
/// Sample once per process and update only currently active fragments.
#[cfg(target_os = "linux")]
type FdPeak = std::sync::Arc<std::sync::atomic::AtomicU64>;

#[cfg(target_os = "linux")]
fn count_fds() -> u64 {
    let path = "/proc/self/fd";
    let size = std::fs::metadata(path).map_or(0, |info| info.len());
    if size > 0 {
        return size;
    }
    // Older kernels return zero for st_size. Exclude read_dir's own descriptor.
    std::fs::read_dir(path)
        .and_then(|mut entries| entries.try_fold(0u64, |n, entry| entry.map(|_| n + 1)))
        .map_or(0, |n| n.saturating_sub(1))
}

#[cfg(target_os = "linux")]
fn start_fd_sampler()
-> std::io::Result<std::sync::mpsc::Sender<std::sync::Weak<std::sync::atomic::AtomicU64>>> {
    use std::sync::atomic::Ordering;
    use std::sync::mpsc::RecvTimeoutError;
    use std::sync::mpsc::channel;
    let (sender, receiver) = channel::<std::sync::Weak<std::sync::atomic::AtomicU64>>();
    std::thread::Builder::new()
        .name("goose-fd-samples".into())
        .spawn(move || {
            let mut active = Vec::new();
            loop {
                if active.is_empty() {
                    let Ok(peak) = receiver.recv() else { return };
                    active.push(peak);
                }
                let until = fastant::Instant::now() + std::time::Duration::from_millis(100);
                loop {
                    match receiver
                        .recv_timeout(until.saturating_duration_since(fastant::Instant::now()))
                    {
                        Ok(peak) => active.push(peak),
                        Err(RecvTimeoutError::Timeout) => break,
                        Err(RecvTimeoutError::Disconnected) => return,
                    }
                    if fastant::Instant::now() >= until {
                        break;
                    }
                }
                let count = count_fds();
                active.retain(|weak| {
                    if let Some(peak) = weak.upgrade() {
                        peak.fetch_max(count, Ordering::Relaxed);
                        true
                    } else {
                        false
                    }
                });
            }
        })?;
    Ok(sender)
}

pub(super) fn observe(worker: String) -> goose_exec::distributed::cluster::FragmentObserver {
    use goose_exec::distributed::protocol::WireMessage;
    #[cfg(target_os = "linux")]
    let samples = start_fd_sampler().ok();
    Box::new(move |ctx| {
        let worker = worker.clone();
        let start = fastant::Instant::now();
        #[cfg(target_os = "linux")]
        let fd = samples.as_ref().and_then(|sender| {
            let peak = FdPeak::new(std::sync::atomic::AtomicU64::new(count_fds()));
            sender.send(std::sync::Arc::downgrade(&peak)).ok()?;
            Some(peak)
        });
        let fields = move || {
            json!({"worker_id":worker, "execution_id":ctx.execution, "stage":ctx.stage,
            "fragment":ctx.fragment,"attempt":ctx.attempt,
            "context":{
                "dispatched_bytes":ctx.dispatched_bytes,
                "worker_limit_bytes":ctx.worker_limit_bytes,
                "worker_pool_bytes":ctx.worker_pool_bytes,
                "slot_capacity":ctx.slot_capacity
            }})
        };
        event("fragment_started", &fields);
        Box::new(move |reply| {
            event("fragment_finished", || {
                let mut fields = fields();
                fields["elapsed_us"] = json!(start.elapsed().as_micros() as u64);
                #[cfg(target_os = "linux")]
                let peak = fd
                    .map(|p| {
                        p.load(std::sync::atomic::Ordering::Relaxed)
                            .max(count_fds())
                    })
                    .filter(|count| *count > 0);
                #[cfg(not(target_os = "linux"))]
                let peak: Option<u64> = None;
                fields["sampled_process_fd_peak"] = json!(peak);
                match reply {
                    WireMessage::StageResult {
                        profile,
                        peak_memory_bytes,
                        effective_memory_limit_bytes,
                        ..
                    }
                    | WireMessage::SinkStageResult {
                        profile,
                        peak_memory_bytes,
                        effective_memory_limit_bytes,
                        ..
                    } => {
                        fields["outcome"] = json!("completed");
                        // Use the actual stage pool reported by the executor, even
                        // when it differs from the ceiling sent by the coordinator.
                        fields["context"]["effective_bytes"] = json!(effective_memory_limit_bytes);
                        fields["context"]["limit_source"] =
                            json!(match *effective_memory_limit_bytes {
                                None => "unbounded",
                                Some(n) if Some(n) == ctx.dispatched_bytes => "dispatch",
                                Some(n) if Some(n) == ctx.worker_limit_bytes.map(|v| v as u64) =>
                                    "worker_limit",
                                Some(n) if Some(n) == ctx.worker_pool_bytes.map(|v| v as u64) =>
                                    "worker_pool",
                                Some(_) => "other",
                            });
                        fields["rows_out"] = json!(profile.metrics.rows_out);
                        fields["output_bytes"] = json!(profile.metrics.output_bytes);
                        fields["spilled_bytes"] =
                            json!(profile.sum_metric(|node| node.metrics.spilled_bytes));
                        fields["bytes_scanned"] =
                            json!(profile.sum_metric(|node| node.metrics.bytes_scanned));
                        fields["peak_memory_bytes"] = json!(peak_memory_bytes);
                        let reads = &profile.metrics.fragment_reads;
                        if reads.recorded() {
                            fields["fragment_reads"] = json!({
                                "get_requests": reads.get_requests, "get_bytes": reads.get_bytes,
                                "get_ns": reads.get_ns, "stat_requests": reads.stat_requests,
                                "stat_ns": reads.stat_ns,
                            });
                            let footers = reads.parquet_footers;
                            if footers.opens != 0 {
                                fields["fragment_reads"]["parquet_footers"] = json!({
                                    "opens": footers.opens, "ranges": footers.ranges, "bytes": footers.bytes,
                                });
                            }
                        }
                        let intervals =
                            profile.sum_metric(|n| n.metrics.scan_timing.read_intervals);
                        if intervals > 0 {
                            fields["scan_timing"] = json!({
                                "planned_row_groups": profile.sum_metric(|n| n.metrics.scan_timing.planned_row_groups),
                                "morsels_processed": profile.sum_scan_metric(|m| m.morsels_processed),
                                "read_intervals": intervals,
                                "cpu_samples": profile.sum_metric(|n| n.metrics.scan_timing.cpu_samples),
                                "sampled_source_cpu_ns": profile.sum_metric(|n| n.metrics.scan_timing.sampled_cpu_ns),
                                "sampled_source_wall_ns": profile.sum_metric(|n| n.metrics.scan_timing.sampled_wall_ns),
                            });
                        }
                    }
                    WireMessage::Error { code, message, .. } => {
                        fields["outcome"] = json!("failed");
                        fields["error_code"] = json!(code.as_str());
                        fields["errno"] = json!(goose_io::execution_log::os_errno(message));
                        fields["file_category"] = json!(
                            ["sender_retained_frame", "receiver_batch", "operator_spill"]
                                .into_iter()
                                .find(
                                    |category| message.ends_with(&format!("[resource={category}]"))
                                )
                        );
                    }
                    _ => fields["outcome"] = json!("unexpected_reply"),
                }
                fields
            })
        })
    })
}
