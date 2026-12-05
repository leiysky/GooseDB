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

/// First-to-last completion spread of one parallel scope. Driver IDs are local to that scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DriverSkew {
    pub span_ns: u64,
    pub last_driver: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sample {
    /// Execution CPU, input wait, credit wait and spill wait on the sampled path.
    pub phases: [u64; 4],
    /// Exclusive time after driver zero completes, summed over observed scopes.
    pub driver_tail_ns: u64,
    /// Widest complete scope on the sampled path.
    pub skew: Option<DriverSkew>,
}

impl Sample {
    fn merge(&mut self, other: Self) {
        for (total, ns) in self.phases.iter_mut().zip(other.phases) {
            *total += ns;
        }
        self.driver_tail_ns += other.driver_tail_ns;
        if let Some(skew) = other.skew {
            if self.skew.is_none_or(|old| old.span_ns < skew.span_ns) {
                self.skew = Some(skew);
            }
        }
    }
}

#[derive(Clone, Copy)]
struct Clock {
    state: State,
    now_ns: fn() -> u64,
    since: u64,
    cpu: Option<u64>,
    sample: Sample,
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
        self.sample.phases[idx] += amount;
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
                sample: Sample::default(),
            })),
            PhantomData,
        )
    }
    pub fn finish(self) -> Sample {
        let mut clock = CLOCK.get().expect("active attempt clock");
        clock.tick(State::Running);
        clock.sample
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

#[derive(Default)]
struct ScopeMeasurement {
    sample: Sample,
    completed: usize,
    first: Option<u64>,
    zero: Option<u64>,
    last: Option<(u64, usize)>,
}

impl ScopeMeasurement {
    fn complete(&mut self, driver: usize, now: u64) {
        self.completed += 1;
        self.first = Some(self.first.map_or(now, |first| first.min(now)));
        if driver == 0 {
            self.zero = Some(now);
        }
        if self
            .last
            .is_none_or(|(last, prior)| now > last || (now == last && driver < prior))
        {
            self.last = Some((now, driver));
        }
    }

    fn sample(&self, drivers: usize) -> Sample {
        let mut result = self.sample;
        if drivers > 1 && self.completed == drivers {
            if let (Some(first), Some(zero), Some((last, driver))) =
                (self.first, self.zero, self.last)
            {
                result.merge(Sample {
                    driver_tail_ns: last - zero,
                    skew: Some(DriverSkew {
                        span_ns: last - first,
                        last_driver: driver as u64,
                    }),
                    ..Default::default()
                });
            }
        }
        result
    }
}

/// A synchronous fork/join detaches its outer clock. Only driver zero follows
/// the recorded path, even when its quanta migrate between pool threads.
pub struct Fork {
    outer: Option<Clock>,
    drivers: usize,
    measured: std::sync::Mutex<ScopeMeasurement>,
    // The outer clock must be restored on the thread that detached it.
    same_thread: PhantomData<*mut ()>,
}

pub struct Branch<'a> {
    now: Option<fn() -> u64>,
    drivers: usize,
    measured: &'a std::sync::Mutex<ScopeMeasurement>,
}
impl Fork {
    pub fn detach(drivers: usize) -> Self {
        let outer = CLOCK.take().map(|mut c| {
            c.tick(c.state);
            c
        });
        Self {
            outer,
            drivers,
            measured: Default::default(),
            same_thread: PhantomData,
        }
    }
    pub fn branch(&self) -> Branch<'_> {
        Branch {
            now: self.outer.map(|c| c.now_ns),
            drivers: self.drivers,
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
        total.sample.merge(durations);
        result
    }

    /// A yield or park leaves the logical driver live and does not count as completion.
    pub fn completed(&self, driver: usize) {
        if self.drivers > 1 {
            if let Some(now) = self.now {
                let timestamp = now();
                self.measured
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .complete(driver, timestamp);
            }
        }
    }
}
impl Drop for Fork {
    fn drop(&mut self) {
        if let Some(mut c) = self.outer {
            let sums = self.measured.get_mut().unwrap_or_else(|p| p.into_inner());
            c.sample.merge(sums.sample(self.drivers));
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
    fn completion_spread_and_exclusive_tail_have_different_boundaries() {
        let mut scope = ScopeMeasurement::default();
        scope.complete(2, 20);
        scope.complete(0, 30);
        assert_eq!(scope.sample(3), Sample::default());
        scope.complete(1, 50);
        let sample = scope.sample(3);
        assert_eq!(sample.driver_tail_ns, 20);
        assert_eq!(
            sample.skew,
            Some(DriverSkew {
                span_ns: 30,
                last_driver: 1
            })
        );

        let mut outer = ScopeMeasurement {
            sample,
            ..Default::default()
        };
        outer.complete(0, 90);
        outer.complete(1, 40);
        let nested = outer.sample(2);
        assert_eq!(nested.driver_tail_ns, 20);
        assert_eq!(
            nested.skew,
            Some(DriverSkew {
                span_ns: 50,
                last_driver: 0
            })
        );
    }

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
            let fork = Fork::detach(2);
            let branch = fork.branch();
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        branch.run(0, || {
                            let _credit = wait(Wait::Credit);
                            step(9);
                        });
                        branch.completed(0);
                    })
                    .join()
                    .unwrap();
                scope
                    .spawn(|| {
                        branch.run(1, || {
                            let _credit = wait(Wait::Credit);
                            step(80);
                        });
                        branch.completed(1);
                    })
                    .join()
                    .unwrap();
            });
        }
        step(6);
        drop(input);
        let times = attempt.finish();
        assert_eq!(times.driver_tail_ns, 80);
        assert_eq!(times.skew.unwrap().last_driver, 1);
        assert_eq!(times.phases[1..], [16, 9, 4]);
        assert!(CLOCK.get().is_none());
    }
}
