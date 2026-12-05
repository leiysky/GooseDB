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

//! Exclusive timing on a fragment service path. A parallel scope transfers
//! observation to a single logical driver until its caller resumes.
use std::cell::Cell;
use std::marker::PhantomData;
use std::rc::Rc;

#[derive(Clone, Copy)]
pub enum Wait {
    Input,
    Credit,
    Spill,
}

#[derive(Clone, Copy)]
enum State {
    Running,
    Waiting(Wait),
}

#[derive(Clone, Copy)]
struct Clock {
    state: State,
    now_ns: fn() -> u64,
    since: u64,
    cpu: Option<u64>,
    times: [u64; 4],
}
thread_local! {static CLOCK: Cell<Option<Clock>> = const { Cell::new(None) };}

fn clock_cpu() -> Option<u64> {
    crate::GlobalContext::current().thread_cpu_time_ns()
}
impl Clock {
    fn tick(&mut self, next: State) {
        let now = (self.now_ns)();
        let elapsed = now.saturating_sub(self.since);
        let cpu = clock_cpu();
        let (idx, amount) = match self.state {
            State::Running => (
                0,
                self.cpu
                    .zip(cpu)
                    .map_or(0, |(a, b)| b.saturating_sub(a).min(elapsed)),
            ),
            State::Waiting(Wait::Input) => (1, elapsed),
            State::Waiting(Wait::Credit) => (2, elapsed),
            State::Waiting(Wait::Spill) => (3, elapsed),
        };
        self.times[idx] += amount;
        self.since = now;
        self.cpu = cpu;
        self.state = next;
    }
}

pub struct Attempt(Option<Clock>, PhantomData<Rc<()>>);
impl Attempt {
    pub fn begin(now_ns: fn() -> u64) -> Self {
        Self(
            CLOCK.replace(Some(Clock {
                state: State::Running,
                now_ns,
                since: now_ns(),
                cpu: clock_cpu(),
                times: [0; 4],
            })),
            PhantomData,
        )
    }
    pub fn finish(self) -> [u64; 4] {
        let mut clock = CLOCK.get().expect("active attempt clock");
        clock.tick(State::Running);
        clock.times
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        CLOCK.set(self.0);
    }
}

/// Classify a synchronous interval only while this thread services a profiled fragment.
#[must_use]
pub struct Interval(Option<State>, PhantomData<Rc<()>>);
#[inline]
pub fn wait(reason: Wait) -> Interval {
    let prior = CLOCK.get().map(|mut c| {
        let prior = c.state;
        c.tick(State::Waiting(reason));
        CLOCK.set(Some(c));
        prior
    });
    Interval(prior, PhantomData)
}
impl Drop for Interval {
    #[inline]
    fn drop(&mut self) {
        if let (Some(prior), Some(mut c)) = (self.0, CLOCK.get()) {
            c.tick(prior);
            CLOCK.set(Some(c));
        }
    }
}

/// A synchronous fork/join detaches its outer clock. Only driver zero follows
/// the recorded path, even when its quanta migrate between pool threads.
pub struct Fork {
    outer: Option<Clock>,
    measured: std::sync::Mutex<[u64; 4]>,
    // The outer clock must be restored on the thread that detached it.
    same_thread: PhantomData<*mut ()>,
}

pub struct Branch<'a> {
    now: Option<fn() -> u64>,
    measured: &'a std::sync::Mutex<[u64; 4]>,
}
impl Fork {
    pub fn detach() -> Self {
        let outer = CLOCK.take().map(|mut c| {
            c.tick(c.state);
            c
        });
        Self {
            outer,
            measured: Default::default(),
            same_thread: PhantomData,
        }
    }
    pub fn branch(&self) -> Branch<'_> {
        Branch {
            now: self.outer.map(|c| c.now_ns),
            measured: &self.measured,
        }
    }
}
impl Branch<'_> {
    pub fn run<T>(&self, driver: usize, work: impl FnOnce() -> T) -> T {
        if driver != 0 {
            return work();
        }
        let Some(now) = self.now else {
            return work();
        };
        let scope = Attempt::begin(now);
        let result = work();
        let durations = scope.finish();
        let mut total = self.measured.lock().unwrap_or_else(|p| p.into_inner());
        for (sum, ns) in total.iter_mut().zip(durations) {
            *sum += ns;
        }
        result
    }
}
impl Drop for Fork {
    fn drop(&mut self) {
        if let Some(mut c) = self.outer {
            let sums = self.measured.get_mut().unwrap_or_else(|p| p.into_inner());
            for (total, measured) in c.times.iter_mut().zip(*sums) {
                *total += measured;
            }
            c.since = (c.now_ns)();
            c.cpu = clock_cpu();
            CLOCK.set(Some(c));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;

    use super::*;
    #[test]
    fn nested_waits_and_parallel_quanta_count_only_one_path() {
        static NOW: AtomicU64 = AtomicU64::new(0);
        fn clock() -> u64 {
            NOW.load(Ordering::Relaxed)
        }
        fn step(n: u64) {
            NOW.fetch_add(n, Ordering::Relaxed);
        }
        let attempt = Attempt::begin(clock);
        let input = wait(Wait::Input);
        step(10);
        {
            let spill = wait(Wait::Spill);
            step(4);
            drop(spill);
            let fork = Fork::detach();
            let branch = fork.branch();
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        branch.run(0, || {
                            let _credit = wait(Wait::Credit);
                            step(9);
                        })
                    })
                    .join()
                    .unwrap();
                scope
                    .spawn(|| {
                        branch.run(1, || {
                            let _credit = wait(Wait::Credit);
                            step(80);
                        })
                    })
                    .join()
                    .unwrap();
            });
        }
        step(6);
        drop(input);
        let times = attempt.finish();
        assert_eq!(times[1..], [16, 9, 4]);
        assert!(CLOCK.get().is_none());
    }
}
