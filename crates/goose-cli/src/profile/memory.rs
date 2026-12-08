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

//! Periodic process RSS and jemalloc statistics sampling for `goose profile --memory`.
//!
//! When `GOOSE_PROFILE_MEMORY` is unset, `Sampler::start` returns `None` immediately without
//! spawning a thread, reading `/proc`, or calling `mallctl`.

use std::fs::File;
use std::io::BufWriter;
use std::io::Write;
use std::io::{self};
use std::path::Path;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::thread::JoinHandle;
use std::time::Duration;

use fastant::Instant;
use serde::Deserialize;
use serde::Serialize;

pub(super) const ENABLE_ENV: &str = "GOOSE_PROFILE_MEMORY";
pub(super) const INTERVAL_MS_ENV: &str = "GOOSE_PROFILE_MEMORY_INTERVAL_MS";
pub(super) const DEFAULT_INTERVAL_MS: u64 = 15;
const MIN_INTERVAL_MS: u64 = 5;
const MAX_INTERVAL_MS: u64 = 1_000;
const MAX_SAMPLES: usize = 100_000;
pub(super) const HEAP_PEAK_FILENAME: &str = "heap-peak.prof";
#[cfg(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
const HEAP_DUMP_MIN_BYTES: u64 = 16 * 1024 * 1024;
#[cfg(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
const HEAP_DUMP_COOLDOWN_NS: u64 = 100_000_000;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct HeapDumpInfo {
    pub(super) file: String,
    pub(super) t_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) allocated_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) resident_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) rss_bytes: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct MemorySample {
    pub(super) t_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) rss_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) allocated_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) active_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) resident_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) retained_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) mapped_bytes: Option<u64>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(super) struct MemoryCapture {
    pub(super) pid: u64,
    pub(super) interval_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) vm_hwm_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) heap_dump: Option<HeapDumpInfo>,
    pub(super) samples: Vec<MemorySample>,
}

#[derive(Clone, Copy, Debug, Default)]
struct JemallocStats {
    allocated: u64,
    active: u64,
    resident: u64,
    retained: u64,
    mapped: u64,
}

pub(super) struct Sampler {
    origin: Instant,
    interval_ms: u64,
    stop: Arc<(Mutex<bool>, Condvar)>,
    handle: JoinHandle<(Vec<MemorySample>, Option<HeapDumpInfo>)>,
}

impl Sampler {
    pub(super) fn start(origin: Instant) -> io::Result<Option<Self>> {
        let global = goose_ir::GlobalContext::current();
        if global.env_var(ENABLE_ENV).as_deref() != Some("1") {
            return Ok(None);
        }
        let interval_ms = global
            .env_var(INTERVAL_MS_ENV)
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_INTERVAL_MS)
            .clamp(MIN_INTERVAL_MS, MAX_INTERVAL_MS);
        let capture_dir = super::capture_path();
        let prof_enabled = prof_enable();
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let stop_bg = Arc::clone(&stop);
        let initial = sample_now(origin);
        let interval = Duration::from_millis(interval_ms);
        let handle = std::thread::Builder::new()
            .name("goose-mem-sampler".into())
            .spawn(move || {
                let mut samples = Vec::with_capacity(256);
                samples.push(initial);
                let mut heap_dump: Option<HeapDumpInfo> = None;
                let mut last_dump_allocated: u64 = 0;
                let mut last_dump_ns: u64 = 0;
                let (lock, cvar) = &*stop_bg;
                let mut stopped = lock.lock().unwrap();
                while !*stopped {
                    let (guard, _) = cvar.wait_timeout(stopped, interval).unwrap();
                    stopped = guard;
                    if *stopped {
                        break;
                    }
                    drop(stopped);
                    let s = sample_now(origin);
                    if prof_enabled {
                        if let Some(dir) = capture_dir.as_deref() {
                            if let Some(info) = maybe_dump_peak_heap(
                                dir,
                                &s,
                                &mut last_dump_allocated,
                                &mut last_dump_ns,
                            ) {
                                heap_dump = Some(info);
                            }
                        }
                    }
                    if samples.len() < MAX_SAMPLES {
                        samples.push(s);
                    }
                    stopped = lock.lock().unwrap();
                }
                (samples, heap_dump)
            })?;
        Ok(Some(Self {
            origin,
            interval_ms,
            stop,
            handle,
        }))
    }

    pub(super) fn finish(self, dir: &Path) -> io::Result<()> {
        let (lock, cvar) = &*self.stop;
        {
            let mut stopped = lock.lock().unwrap();
            *stopped = true;
            cvar.notify_one();
        }
        let (mut samples, mut heap_dump) = self
            .handle
            .join()
            .map_err(|_| io::Error::other("memory sampler thread panicked"))?;
        let final_sample = sample_now(self.origin);
        if heap_dump.is_none() {
            heap_dump = force_dump_heap(dir, &final_sample);
        }
        prof_disable();
        if samples.len() < MAX_SAMPLES {
            samples.push(final_sample);
        }
        let capture = MemoryCapture {
            pid: u64::from(std::process::id()),
            interval_ms: self.interval_ms,
            vm_hwm_bytes: read_vm_hwm_bytes(),
            heap_dump,
            samples,
        };
        let mut out = BufWriter::new(File::create(dir.join("memory.json"))?);
        serde_json::to_writer(&mut out, &capture)?;
        out.flush()
    }
}

fn sample_now(origin: Instant) -> MemorySample {
    let t_ns = origin.elapsed().as_nanos() as u64;
    let rss_bytes = read_rss_bytes();
    let jem = read_jemalloc_stats();
    MemorySample {
        t_ns,
        rss_bytes,
        allocated_bytes: jem.map(|j| j.allocated),
        active_bytes: jem.map(|j| j.active),
        resident_bytes: jem.map(|j| j.resident),
        retained_bytes: jem.map(|j| j.retained),
        mapped_bytes: jem.map(|j| j.mapped),
    }
}

#[cfg(target_os = "linux")]
fn page_size() -> u64 {
    static PAGE_SIZE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *PAGE_SIZE.get_or_init(|| {
        // SAFETY: `sysconf(_SC_PAGESIZE)` has no preconditions and returns a constant positive
        // page size on Linux.
        let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if size > 0 {
            size as u64
        } else {
            4096
        }
    })
}

#[cfg(target_os = "linux")]
fn parse_statm_rss_bytes(statm: &str, page_bytes: u64) -> Option<u64> {
    let mut parts = statm.split_ascii_whitespace();
    let _size_pages = parts.next()?;
    let rss_pages: u64 = parts.next()?.parse().ok()?;
    rss_pages.checked_mul(page_bytes)
}

#[cfg(target_os = "linux")]
fn read_rss_bytes() -> Option<u64> {
    use std::io::Read;
    let mut file = File::open("/proc/self/statm").ok()?;
    let mut buf = [0u8; 128];
    let n = file.read(&mut buf).ok()?;
    let text = std::str::from_utf8(&buf[..n]).ok()?;
    parse_statm_rss_bytes(text, page_size())
}

#[cfg(target_os = "linux")]
fn parse_status_vm_hwm_bytes(status: &str) -> Option<u64> {
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let kib: u64 = rest.split_ascii_whitespace().next()?.parse().ok()?;
            return kib.checked_mul(1024);
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn read_vm_hwm_bytes() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/self/status").ok()?;
    parse_status_vm_hwm_bytes(&text)
}

#[cfg(target_os = "macos")]
fn read_rss_bytes() -> Option<u64> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage_info_v4>::uninit();
    // SAFETY: `RUSAGE_INFO_V4` matches `libc::rusage_info_v4`; kernel initializes the buffer
    // before returning 0.
    let usage = unsafe {
        if libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V4,
            usage.as_mut_ptr().cast(),
        ) != 0
        {
            return None;
        }
        usage.assume_init()
    };
    Some(usage.ri_phys_footprint)
}

#[cfg(target_os = "macos")]
fn read_vm_hwm_bytes() -> Option<u64> {
    None
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn read_rss_bytes() -> Option<u64> {
    None
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn read_vm_hwm_bytes() -> Option<u64> {
    None
}

#[cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn read_jemalloc_stats() -> Option<JemallocStats> {
    use std::ffi::CStr;
    use std::ptr;

    fn read_usize(name: &CStr) -> Option<u64> {
        let mut value: usize = 0;
        let mut len = std::mem::size_of::<usize>();
        // SAFETY: `name` is NUL-terminated; `value` is aligned and writable with exact `len`;
        // null new-value pointer makes this a read-only mallctl query.
        let rc = unsafe {
            tikv_jemalloc_sys::mallctl(
                name.as_ptr(),
                (&mut value as *mut usize).cast(),
                &mut len,
                ptr::null_mut(),
                0,
            )
        };
        if rc == 0 && len == std::mem::size_of::<usize>() {
            Some(value as u64)
        } else {
            None
        }
    }

    // Advance jemalloc's epoch to refresh cached stats before reading.
    let mut epoch: u64 = 1;
    let mut len = std::mem::size_of::<u64>();
    // SAFETY: `c"epoch"` is NUL-terminated; `epoch` is valid for read+write of `size_of::<u64>()`.
    let rc = unsafe {
        tikv_jemalloc_sys::mallctl(
            c"epoch".as_ptr(),
            (&mut epoch as *mut u64).cast(),
            &mut len,
            (&mut epoch as *mut u64).cast(),
            std::mem::size_of::<u64>(),
        )
    };
    if rc != 0 {
        return None;
    }

    Some(JemallocStats {
        allocated: read_usize(c"stats.allocated")?,
        active: read_usize(c"stats.active")?,
        resident: read_usize(c"stats.resident")?,
        retained: read_usize(c"stats.retained")?,
        mapped: read_usize(c"stats.mapped")?,
    })
}

#[cfg(not(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn read_jemalloc_stats() -> Option<JemallocStats> {
    None
}

#[cfg(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn prof_enable() -> bool {
    use std::ptr;

    let mut active: bool = true;
    // SAFETY: `prof.reset` takes no input/output pointers; `prof.active` accepts a `bool` pointer
    // of length `size_of::<bool>()`.
    unsafe {
        let _ = tikv_jemalloc_sys::mallctl(
            c"prof.reset".as_ptr(),
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            0,
        );
        tikv_jemalloc_sys::mallctl(
            c"prof.active".as_ptr(),
            ptr::null_mut(),
            ptr::null_mut(),
            (&mut active as *mut bool).cast(),
            std::mem::size_of::<bool>(),
        ) == 0
    }
}

#[cfg(not(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn prof_enable() -> bool {
    false
}

#[cfg(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn prof_disable() {
    use std::ptr;

    let mut active: bool = false;
    // SAFETY: `prof.active` accepts a `bool` pointer of length `size_of::<bool>()`.
    unsafe {
        let _ = tikv_jemalloc_sys::mallctl(
            c"prof.active".as_ptr(),
            ptr::null_mut(),
            ptr::null_mut(),
            (&mut active as *mut bool).cast(),
            std::mem::size_of::<bool>(),
        );
    }
}

#[cfg(not(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn prof_disable() {}

#[cfg(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn prof_dump_to(dir: &Path) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::ptr;

    let tmp_path = dir.join("heap-peak.prof.tmp");
    let Ok(c_path) = CString::new(tmp_path.as_os_str().as_bytes()) else {
        return false;
    };
    let mut path_ptr = c_path.as_ptr();
    // SAFETY: `prof.dump` expects a pointer to a `const char*` NUL-terminated path with length
    // `size_of::<*const c_char>()`. `c_path` remains alive across the synchronous call.
    let rc = unsafe {
        tikv_jemalloc_sys::mallctl(
            c"prof.dump".as_ptr(),
            ptr::null_mut(),
            ptr::null_mut(),
            (&mut path_ptr as *mut *const libc::c_char).cast(),
            std::mem::size_of::<*const libc::c_char>(),
        )
    };
    if rc == 0 {
        std::fs::rename(&tmp_path, dir.join(HEAP_PEAK_FILENAME)).is_ok()
    } else {
        let _ = std::fs::remove_file(&tmp_path);
        false
    }
}

#[cfg(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn maybe_dump_peak_heap(
    dir: &Path,
    sample: &MemorySample,
    last_dump_allocated: &mut u64,
    last_dump_ns: &mut u64,
) -> Option<HeapDumpInfo> {
    let alloc = sample.allocated_bytes?;
    if alloc < HEAP_DUMP_MIN_BYTES {
        return None;
    }
    let crossed = if *last_dump_allocated == 0 {
        true
    } else {
        let step = (*last_dump_allocated / 10).max(HEAP_DUMP_MIN_BYTES);
        alloc >= last_dump_allocated.saturating_add(step)
            && sample.t_ns.saturating_sub(*last_dump_ns) >= HEAP_DUMP_COOLDOWN_NS
    };
    if !crossed || !prof_dump_to(dir) {
        return None;
    }
    *last_dump_allocated = alloc;
    *last_dump_ns = sample.t_ns;
    Some(HeapDumpInfo {
        file: HEAP_PEAK_FILENAME.to_owned(),
        t_ns: sample.t_ns,
        allocated_bytes: sample.allocated_bytes,
        resident_bytes: sample.resident_bytes,
        rss_bytes: sample.rss_bytes,
    })
}

#[cfg(not(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn maybe_dump_peak_heap(
    _dir: &Path,
    _sample: &MemorySample,
    _last_dump_allocated: &mut u64,
    _last_dump_ns: &mut u64,
) -> Option<HeapDumpInfo> {
    None
}

#[cfg(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn force_dump_heap(dir: &Path, sample: &MemorySample) -> Option<HeapDumpInfo> {
    if !prof_dump_to(dir) {
        return None;
    }
    Some(HeapDumpInfo {
        file: HEAP_PEAK_FILENAME.to_owned(),
        t_ns: sample.t_ns,
        allocated_bytes: sample.allocated_bytes,
        resident_bytes: sample.resident_bytes,
        rss_bytes: sample.rss_bytes,
    })
}

#[cfg(not(all(
    feature = "jemalloc-profiling",
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
fn force_dump_heap(_dir: &Path, _sample: &MemorySample) -> Option<HeapDumpInfo> {
    None
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn parses_proc_statm_and_status_fields() {
        assert_eq!(
            parse_statm_rss_bytes("12345 2048 100 10 0 500 0\n", 4096),
            Some(2048 * 4096)
        );
        assert_eq!(parse_statm_rss_bytes("12345", 4096), None);
        let status = "Name:\tgoose\nVmPeak:\t100000 kB\nVmHWM:\t  65536 kB\nVmRSS:\t 32768 kB\n";
        assert_eq!(parse_status_vm_hwm_bytes(status), Some(65536 * 1024));
        assert_eq!(parse_status_vm_hwm_bytes("Name:\tgoose\n"), None);
    }

    #[cfg(all(
        target_os = "linux",
        target_env = "gnu",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    #[test]
    fn jemalloc_stats_track_global_allocator_instance() {
        // Isolate from concurrent tests so `stats.allocated` deltas reflect only this allocation.
        const CHILD: &str = "GOOSE_TEST_JEMALLOC_STATS_ISOLATED";
        if goose_ir::GlobalContext::current()
            .env_var_os(CHILD)
            .is_none()
        {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "profile::memory::tests::jemalloc_stats_track_global_allocator_instance",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }

        let before = read_jemalloc_stats().expect("jemalloc stats available on linux gnu");
        assert!(before.resident >= before.active);
        assert!(before.active >= before.allocated);

        // Allocate 8 MiB via Rust's global allocator and touch pages so both jemalloc
        // `stats.allocated` and OS RSS observe the same allocator instance.
        let buf = std::hint::black_box(vec![0x5Au8; 8 * 1024 * 1024]);
        let during = read_jemalloc_stats().expect("jemalloc stats during allocation");
        assert!(
            during.allocated >= before.allocated.saturating_add(7 * 1024 * 1024),
            "expected stats.allocated to reflect 8 MiB Vec allocation (before={}, during={})",
            before.allocated,
            during.allocated
        );
        drop(buf);
        let after = read_jemalloc_stats().expect("jemalloc stats after drop");
        assert!(
            after.allocated <= during.allocated.saturating_sub(7 * 1024 * 1024),
            "expected stats.allocated to drop after freeing 8 MiB Vec (during={}, after={})",
            during.allocated,
            after.allocated
        );
    }
}
