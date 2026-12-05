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

//! A CPU clock for a live executor thread, readable from the progress observer.
use super::GlobalContext;
use super::HostMode;

#[derive(Clone, Copy, Debug)]
pub struct ThreadCpuClock(i32);

impl GlobalContext {
    pub fn executor_thread_clock(&self) -> Option<ThreadCpuClock> {
        if matches!(self.host, HostMode::Hermetic) {
            return None;
        }
        thread_local! { static CLOCK: Option<ThreadCpuClock> = ThreadCpuClock::current(); }
        CLOCK.with(|clock| *clock)
    }
}

impl ThreadCpuClock {
    fn current() -> Option<Self> {
        #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
        {
            unsafe extern "C" {
                fn pthread_self() -> usize;
                fn pthread_getcpuclockid(thread: usize, id: *mut i32) -> i32;
            }
            let mut clock = 0;
            // SAFETY: the calling thread exists and clock points to a writable clockid_t.
            (unsafe { pthread_getcpuclockid(pthread_self(), &mut clock) } == 0)
                .then_some(ThreadCpuClock(clock))
        }
        #[cfg(target_os = "macos")]
        {
            unsafe extern "C" {
                fn pthread_self() -> *mut std::ffi::c_void;
                fn pthread_mach_thread_np(thread: *mut std::ffi::c_void) -> u32;
            }
            // SAFETY: pthread_self returns a live pthread. Its borrowed port stays
            // registered in the accounting ledger only while the thread is in the task.
            let port = unsafe { pthread_mach_thread_np(pthread_self()) };
            (port != 0).then_some(ThreadCpuClock(port as i32))
        }
        #[cfg(not(any(
            all(target_os = "linux", target_pointer_width = "64"),
            target_os = "macos"
        )))]
        {
            None
        }
    }
}

impl ThreadCpuClock {
    pub fn nanos(self) -> Option<u64> {
        #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
        {
            super::native_clock_ns(self.0)
        }
        #[cfg(target_os = "macos")]
        {
            unsafe extern "C" {
                fn thread_info(port: u32, flavor: u32, data: *mut i32, count: *mut u32) -> i32;
            }
            // THREAD_BASIC_INFO begins with two time_value_t fields (user, system).
            let mut info = [0i32; 10];
            let mut count = info.len() as u32;
            // SAFETY: count bounds writes to the live ten-word thread_basic_info buffer.
            (unsafe { thread_info(self.0 as u32, 3, info.as_mut_ptr(), &mut count) } == 0
                && count >= 4)
                .then(|| {
                    (info[0] as u64 + info[2] as u64) * 1_000_000_000
                        + (info[1] as u64 + info[3] as u64) * 1000
                })
        }
        #[cfg(not(any(
            all(target_os = "linux", target_pointer_width = "64"),
            target_os = "macos"
        )))]
        {
            let _ = self.0;
            None
        }
    }
}
