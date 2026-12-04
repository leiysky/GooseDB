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

//! Correlate one SQL execution with a system sampler and Linux scheduler accounting.
use std::collections::BTreeMap;

use serde::Serialize;

#[derive(Clone, Copy, Serialize)]
pub(super) struct Clock {
    monotonic_ns: Option<u64>,
    pub unix_ns: u64,
}

impl Clock {
    pub(super) fn now() -> Self {
        Self {
            monotonic_ns: monotonic_ns(),
            unix_ns: goose_ir::GlobalContext::current()
                .now_unix_nanos()
                .try_into()
                .unwrap_or_default(),
        }
    }
}

#[cfg(unix)]
fn monotonic_ns() -> Option<u64> {
    let mut ts = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: the kernel initializes this timespec on success.
    let ts = unsafe {
        if libc::clock_gettime(libc::CLOCK_MONOTONIC, ts.as_mut_ptr()) != 0 {
            return None;
        }
        ts.assume_init()
    };
    u64::try_from(ts.tv_sec)
        .ok()?
        .checked_mul(1_000_000_000)?
        .checked_add(ts.tv_nsec.try_into().ok()?)
}
#[cfg(not(unix))]
fn monotonic_ns() -> Option<u64> {
    None
}

#[cfg(target_os = "linux")]
pub(super) fn tid() -> Option<u64> {
    // SAFETY: gettid has no pointer arguments.
    u64::try_from(unsafe { libc::syscall(libc::SYS_gettid) }).ok()
}
#[cfg(target_os = "macos")]
pub(super) fn tid() -> Option<u64> {
    let mut id = 0;
    // SAFETY: pthread_self returns the live calling thread and id points to writable memory.
    (unsafe { libc::pthread_threadid_np(libc::pthread_self(), &mut id) } == 0).then_some(id)
}
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub(super) fn tid() -> Option<u64> {
    None
}

#[derive(Clone, Copy, Default, Serialize)]
pub(super) struct Scheduling {
    pub cpu_ns: u64,
    pub runqueue_ns: u64,
}
pub(super) type Snapshot = BTreeMap<u64, Option<Scheduling>>;

#[cfg(target_os = "linux")]
pub(super) fn scheduler() -> Option<Snapshot> {
    let mut snapshot = Snapshot::new();
    for entry in std::fs::read_dir("/proc/self/task").ok()? {
        let entry = entry.ok()?;
        let tid = entry.file_name().to_str()?.parse().ok()?;
        let counts = goose_ir::GlobalContext::current()
            .read_host_to_string(entry.path().join("schedstat"))
            .ok()
            .and_then(|line| {
                let mut fields = line.split_whitespace();
                Some(Scheduling {
                    cpu_ns: fields.next()?.parse().ok()?,
                    runqueue_ns: fields.next()?.parse().ok()?,
                })
            });
        snapshot.insert(tid, counts);
    }
    Some(snapshot)
}
#[cfg(not(target_os = "linux"))]
pub(super) fn scheduler() -> Option<Snapshot> {
    None
}

pub(super) fn delta(
    start: Option<&Snapshot>,
    end: Option<&Snapshot>,
    tid: Option<u64>,
) -> Option<Scheduling> {
    let tid = tid?;
    // A new thread has accumulated all its CPU in this window. An existing
    // unreadable or exited thread has unknown counters.
    let before = start?
        .get(&tid)
        .copied()
        .unwrap_or(Some(Scheduling::default()))?;
    let after = end?.get(&tid).copied().flatten()?;
    Some(Scheduling {
        cpu_ns: after.cpu_ns.checked_sub(before.cpu_ns)?,
        runqueue_ns: after.runqueue_ns.checked_sub(before.runqueue_ns)?,
    })
}
