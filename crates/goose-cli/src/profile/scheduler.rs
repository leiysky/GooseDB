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

//! Linux scheduler and VM counters sampled at the boundaries of a query.
use std::collections::BTreeMap;

use serde::Serialize;

#[derive(Clone, Copy, Default, Serialize)]
pub(super) struct ThreadCounts {
    cpu_ns: Option<u64>,
    runqueue_ns: Option<u64>,
    voluntary_switches: Option<u64>,
    involuntary_switches: Option<u64>,
    major_faults: Option<u64>,
}

impl ThreadCounts {
    fn since(self, before: Option<Self>) -> Self {
        // A thread created inside the capture starts with zero counters. For
        // an existing thread a missing measurement stays unknown.
        let delta = |get: fn(Self) -> Option<u64>| {
            let now = get(self)?;
            before.map_or(Some(now), |old| now.checked_sub(get(old)?))
        };
        Self {
            cpu_ns: delta(|c| c.cpu_ns),
            runqueue_ns: delta(|c| c.runqueue_ns),
            voluntary_switches: delta(|c| c.voluntary_switches),
            involuntary_switches: delta(|c| c.involuntary_switches),
            major_faults: delta(|c| c.major_faults),
        }
    }
}

struct Thread {
    start_ticks: Option<u64>,
    counts: ThreadCounts,
}

#[derive(Default)]
pub(super) struct Snapshot {
    threads: Option<BTreeMap<u64, Thread>>,
    steal_ticks: Option<BTreeMap<u32, u64>>,
    ticks_per_second: Option<u64>,
}

#[derive(Serialize)]
pub(super) struct VcpuSteal {
    ticks_per_second: u64,
    ticks_by_cpu: BTreeMap<u32, Option<u64>>,
}

impl Snapshot {
    pub(super) fn thread_since(&self, before: &Self, tid: Option<u64>) -> Option<ThreadCounts> {
        let tid = tid?;
        let after = self.threads.as_ref()?.get(&tid)?;
        let start_ticks = after.start_ticks?;
        let before = before.threads.as_ref()?.get(&tid);
        if before.is_some_and(|old| old.start_ticks != Some(start_ticks)) {
            return None;
        }
        Some(after.counts.since(before.map(|old| old.counts)))
    }

    pub(super) fn steal_since(&self, before: &Self) -> Option<VcpuSteal> {
        let after = self.steal_ticks.as_ref()?;
        let before = before.steal_ticks.as_ref()?;
        if before.keys().ne(after.keys()) {
            return None;
        }
        let ticks_by_cpu = after
            .iter()
            .map(|(cpu, ticks)| (*cpu, ticks.checked_sub(before[cpu])))
            .collect();
        Some(VcpuSteal {
            ticks_per_second: self.ticks_per_second?,
            ticks_by_cpu,
        })
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) fn read() -> Self {
        Self::default()
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use std::collections::BTreeMap;

    use goose_ir::GlobalContext;

    use super::Snapshot;
    use super::Thread;
    use super::ThreadCounts;

    fn field<'a>(status: &'a str, key: &str) -> Option<&'a str> {
        status
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .map(str::trim)
    }

    fn thread(stat: &str, status: &str, schedstat: &str) -> Thread {
        // proc_pid_stat(5): comm may contain both spaces and closing parentheses.
        // After comm, state is field 3, majflt is 12 and starttime is 22.
        let mut fields = stat
            .rsplit_once(')')
            .map(|(_, tail)| tail)
            .unwrap_or("")
            .split_whitespace();
        let major_faults = fields.nth(12 - 3).and_then(|v| v.parse().ok());
        let start_ticks = fields.nth(22 - 12 - 1).and_then(|v| v.parse().ok());
        let mut times = schedstat.split_whitespace();
        Thread {
            start_ticks,
            counts: ThreadCounts {
                cpu_ns: times.next().and_then(|v| v.parse().ok()),
                runqueue_ns: times.next().and_then(|v| v.parse().ok()),
                voluntary_switches: field(status, "voluntary_ctxt_switches:")
                    .and_then(|v| v.parse().ok()),
                involuntary_switches: field(status, "nonvoluntary_ctxt_switches:")
                    .and_then(|v| v.parse().ok()),
                major_faults,
            },
        }
    }

    fn threads() -> Option<BTreeMap<u64, Thread>> {
        let mut collected = BTreeMap::new();
        for entry in std::fs::read_dir("/proc/self/task").ok()? {
            let entry = entry.ok()?;
            let tid = entry.file_name().to_str()?.parse().ok()?;
            let dir = entry.path();
            let read = |name: &str| {
                GlobalContext::current()
                    .read_host_to_string(dir.join(name))
                    .unwrap_or_default()
            };
            collected.insert(
                tid,
                thread(&read("stat"), &read("status"), &read("schedstat")),
            );
        }
        Some(collected)
    }

    fn steal(status: &str, stat: &str) -> Option<BTreeMap<u32, u64>> {
        let mut ticks = BTreeMap::new();
        let cpus = field(status, "Cpus_allowed_list:")?;
        let mut allowed = Vec::new();
        for part in cpus.split(',') {
            let (lo, hi) = part.split_once('-').unwrap_or((part, part));
            let lo: u32 = lo.parse().ok()?;
            let hi: u32 = hi.parse().ok()?;
            if hi < lo {
                return None;
            }
            allowed.push(lo..=hi);
        }
        for line in stat.lines() {
            let mut fields = line.split_whitespace();
            let Some(cpu) = fields
                .next()
                .and_then(|v| v.strip_prefix("cpu"))
                .and_then(|v| v.parse::<u32>().ok())
            else {
                continue;
            };
            if allowed.iter().any(|range| range.contains(&cpu)) {
                // proc_stat(5) names steal as the eighth CPU time, in USER_HZ ticks.
                ticks.insert(cpu, fields.nth(7)?.parse().ok()?);
            }
        }
        let expected: u64 = allowed
            .iter()
            .map(|range| u64::from(*range.end()) - u64::from(*range.start()) + 1)
            .sum();
        (ticks.len() as u64 == expected).then_some(ticks)
    }

    impl Snapshot {
        pub(in crate::profile) fn read() -> Self {
            let read = |path: &str| GlobalContext::current().read_host_to_string(path).ok();
            let steal_ticks = read("/proc/self/status")
                .zip(read("/proc/stat"))
                .and_then(|(status, stat)| steal(&status, &stat));
            // SAFETY: sysconf reads a process configuration value without pointers.
            let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
            Self {
                threads: threads(),
                steal_ticks,
                ticks_per_second: u64::try_from(hz).ok().filter(|v| *v > 0),
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn counters_preserve_identity_and_availability() {
            let stat = "7 (odd ) name) R 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22";
            let sample = |stat: &str, status: &str, sched: &str| Snapshot {
                threads: Some(BTreeMap::from([(7, thread(stat, status, sched))])),
                ..Snapshot::default()
            };
            let a = sample(stat, "voluntary_ctxt_switches:\t40", "18 4 1");
            let b = sample(
                stat,
                "voluntary_ctxt_switches:\t44\nnonvoluntary_ctxt_switches:\t2",
                "29 6 2",
            );
            let diff = b.thread_since(&a, Some(7)).unwrap();
            assert_eq!((diff.cpu_ns, diff.runqueue_ns), (Some(11), Some(2)));
            assert_eq!(
                (diff.voluntary_switches, diff.involuntary_switches),
                (Some(4), None)
            );
            let empty = Snapshot {
                threads: Some(BTreeMap::new()),
                ..Snapshot::default()
            };
            assert_eq!(
                b.thread_since(&empty, Some(7)).unwrap().major_faults,
                Some(12)
            );
            assert!(empty.thread_since(&b, Some(7)).is_none());
            assert!(
                sample("", "", "29 6 2")
                    .thread_since(&empty, Some(7))
                    .is_none()
            );
            assert!(
                sample(&stat.replace("21 22", "21 23"), "", "")
                    .thread_since(&b, Some(7))
                    .is_none()
            );
        }

        #[test]
        fn steal_is_reported_only_for_the_observed_affinity() {
            let stat = "cpu 0 0 0 0 0 0 0 99\ncpu0 0 0 0 0 0 0 0 40\ncpu1 0 0 0 0 0 0 0 41\ncpu2 0 0 0 0 0 0 0 42\ncpu3 0 0 0 0 0 0 0 43";
            let sample = |mask, stat: &str| Snapshot {
                steal_ticks: steal(&format!("Cpus_allowed_list:\t{mask}"), stat),
                ticks_per_second: Some(100),
                ..Snapshot::default()
            };
            let start = sample("0,2-3", stat);
            let end = sample("0,2-3", &stat.replace("0 42", "0 49"));
            assert_eq!(
                end.steal_since(&start).unwrap().ticks_by_cpu,
                BTreeMap::from([(0, Some(0)), (2, Some(7)), (3, Some(0))])
            );
            assert!(sample("0-3", stat).steal_since(&start).is_none());
            assert!(sample("0-4", stat).steal_ticks.is_none());
        }
    }
}
