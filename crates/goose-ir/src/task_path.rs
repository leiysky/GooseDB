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
use std::sync::Arc;
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    Input,
    Credit,
    Spill,
    StageSetup,
    ScanIo,
    PoolQueue,
    ExchangeFinish,
}

#[derive(Clone, Copy, PartialEq, Eq)]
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

/// Disjoint breakdown of the residual `rest` (`phase_ns[4]`) bucket on a stage task attempt.
///
/// Field notes:
/// - `pool_queue_wait_ns` tracks driver 0's wait in the worker thread-pool ready queue only;
///   queuing of non-zero drivers is not included.
/// - `os_off_cpu_ns` captures off-CPU wall time while in `Running` outside explicit `Wait` guards
///   (OS scheduler preemption, mutex contention, and any page faults). Local table scans use
///   `pread` (not `mmap`) and are attributed to `scan_io_ns`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RestBreakdown {
    pub rpc_overhead_ns: u64,
    pub stage_setup_ns: u64,
    pub scan_io_ns: u64,
    pub pool_queue_wait_ns: u64,
    pub os_off_cpu_ns: u64,
    pub exchange_finish_ns: u64,
    pub residual_ns: u64,
}

impl RestBreakdown {
    pub fn merge(&mut self, other: Self) {
        self.rpc_overhead_ns += other.rpc_overhead_ns;
        self.stage_setup_ns += other.stage_setup_ns;
        self.scan_io_ns += other.scan_io_ns;
        self.pool_queue_wait_ns += other.pool_queue_wait_ns;
        self.os_off_cpu_ns += other.os_off_cpu_ns;
        self.exchange_finish_ns += other.exchange_finish_ns;
        self.residual_ns += other.residual_ns;
    }

    pub fn as_array(self) -> [u64; 7] {
        [
            self.rpc_overhead_ns,
            self.stage_setup_ns,
            self.scan_io_ns,
            self.pool_queue_wait_ns,
            self.os_off_cpu_ns,
            self.exchange_finish_ns,
            self.residual_ns,
        ]
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sample {
    /// Execution CPU, input wait, credit wait and spill wait on the sampled path.
    pub phases: [u64; 4],
    /// Exclusive time after driver zero completes, summed over observed scopes.
    pub driver_tail_ns: u64,
    /// Widest complete scope on the sampled path.
    pub skew: Option<DriverSkew>,
    /// Worker-side wall duration of the sampled attempt (`finish - begin`).
    pub worker_wall_ns: u64,
    /// Worker-observed breakdown of `rest` (`rpc_overhead_ns` and `residual_ns` are
    /// finalized on the coordinator against coordinator wall time).
    pub breakdown: RestBreakdown,
    /// Exchange input time-to-first-frame (TTFF) on this stage attempt (max across inputs).
    pub first_frame_ns: Option<u64>,
}

impl Sample {
    fn merge(&mut self, other: Self) {
        for (total, ns) in self.phases.iter_mut().zip(other.phases) {
            *total += ns;
        }
        self.driver_tail_ns += other.driver_tail_ns;
        self.breakdown.merge(other.breakdown);
        if let Some(skew) = other.skew {
            if self.skew.is_none_or(|old| old.span_ns < skew.span_ns) {
                self.skew = Some(skew);
            }
        }
        if let Some(ttff) = other.first_frame_ns {
            self.first_frame_ns = Some(self.first_frame_ns.map_or(ttff, |old| old.max(ttff)));
        }
    }

    pub fn add_wait(&mut self, reason: Wait, elapsed: u64) {
        match reason {
            Wait::Input => self.phases[1] += elapsed,
            Wait::Credit => self.phases[2] += elapsed,
            Wait::Spill => self.phases[3] += elapsed,
            Wait::StageSetup => self.breakdown.stage_setup_ns += elapsed,
            Wait::ScanIo => self.breakdown.scan_io_ns += elapsed,
            Wait::PoolQueue => self.breakdown.pool_queue_wait_ns += elapsed,
            Wait::ExchangeFinish => self.breakdown.exchange_finish_ns += elapsed,
        }
    }
}

#[derive(Clone, Copy)]
struct Clock {
    state: State,
    now_ns: fn() -> u64,
    started: u64,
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
        match self.state {
            State::Running => {
                let cpu_ns = self
                    .cpu
                    .zip(cpu)
                    .map_or(0, |(a, b)| b.saturating_sub(a).min(elapsed));
                self.sample.phases[0] += cpu_ns;
                self.sample.breakdown.os_off_cpu_ns += elapsed.saturating_sub(cpu_ns);
            }
            State::Waiting(reason) => self.sample.add_wait(reason, elapsed),
        }
        self.since = now;
        self.cpu = cpu;
        self.state = next;
    }
}

pub struct Attempt(Option<Clock>, PhantomData<Rc<()>>);
impl Attempt {
    pub fn begin(now_ns: fn() -> u64) -> Self {
        let now = now_ns();
        Self(
            CLOCK.replace(Some(Clock {
                state: State::Running,
                now_ns,
                started: now,
                since: now,
                cpu: clock_cpu(),
                sample: Sample::default(),
            })),
            PhantomData,
        )
    }
    pub fn finish(self) -> Sample {
        let mut clock = CLOCK.get().expect("active attempt clock");
        clock.tick(State::Running);
        clock.sample.worker_wall_ns = clock.since.saturating_sub(clock.started);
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
/// Classify a wait only when the active clock is in `Running`, preserving enclosing waits
/// (e.g. `Wait::Spill` around a `pread` call).
#[inline]
pub fn wait_if_running(reason: Wait) -> Interval {
    let prior = CLOCK.get().and_then(|mut c| {
        if !matches!(c.state, State::Running) {
            return None;
        }
        c.tick(State::Waiting(reason));
        CLOCK.set(Some(c));
        Some(State::Running)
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

/// Owned handle for attributing off-quantum waits of driver zero (pool ready queue,
/// parked block waits) directly into the enclosing `Fork` sample without `unsafe`.
#[derive(Clone)]
pub struct ScopeHandle {
    now: fn() -> u64,
    measured: Arc<Mutex<ScopeMeasurement>>,
}

impl ScopeHandle {
    pub fn now_ns(&self) -> u64 {
        (self.now)()
    }

    pub fn add_wait(&self, reason: Wait, ns: u64) {
        if ns == 0 {
            return;
        }
        self.measured
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sample
            .add_wait(reason, ns);
    }

    pub fn add_os_off_cpu(&self, ns: u64) {
        if ns == 0 {
            return;
        }
        self.measured
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sample
            .breakdown
            .os_off_cpu_ns += ns;
    }
}

/// A synchronous fork/join detaches its outer clock. Only driver zero follows
/// the recorded path, even when its quanta migrate between pool threads.
pub struct Fork {
    outer: Option<Clock>,
    drivers: usize,
    measured: Option<Arc<Mutex<ScopeMeasurement>>>,
    // The outer clock must be restored on the thread that detached it.
    same_thread: PhantomData<*mut ()>,
}

pub struct Branch<'a> {
    now: Option<fn() -> u64>,
    measured: Option<&'a Mutex<ScopeMeasurement>>,
}
impl Fork {
    pub fn detach(drivers: usize) -> Self {
        let outer = CLOCK.take().map(|mut c| {
            c.tick(c.state);
            c
        });
        let measured = outer.map(|_| Arc::new(Mutex::new(ScopeMeasurement::default())));
        Self {
            outer,
            drivers,
            measured,
            same_thread: PhantomData,
        }
    }
    pub fn branch(&self) -> Branch<'_> {
        Branch {
            now: self.outer.map(|c| c.now_ns),
            measured: self.measured.as_deref(),
        }
    }
    pub fn handle(&self) -> Option<ScopeHandle> {
        let now = self.outer.map(|c| c.now_ns)?;
        let measured = self.measured.as_ref().map(Arc::clone)?;
        Some(ScopeHandle { now, measured })
    }
}
impl Branch<'_> {
    pub fn now_ns(&self) -> Option<u64> {
        self.now.map(|f| f())
    }

    pub fn add_wait(&self, reason: Wait, ns: u64) {
        if ns == 0 {
            return;
        }
        let Some(measured) = self.measured else {
            return;
        };
        measured
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .sample
            .add_wait(reason, ns);
    }

    pub fn run<T>(&self, driver: usize, work: impl FnOnce() -> T) -> T {
        if driver != 0 {
            return work();
        }
        let (Some(now), Some(measured)) = (self.now, self.measured) else {
            return work();
        };
        let scope = Attempt::begin(now);
        let result = work();
        let durations = scope.finish();
        let mut total = measured.lock().unwrap_or_else(|p| p.into_inner());
        total.sample.merge(durations);
        result
    }

    /// A yield or park leaves the logical driver live and does not count as completion.
    pub fn completed(&self, driver: usize) {
        if let (Some(now), Some(measured)) = (self.now, self.measured) {
            let timestamp = now();
            measured
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .complete(driver, timestamp);
        }
    }
}
impl Drop for Fork {
    fn drop(&mut self) {
        if let (Some(mut c), Some(measured)) = (self.outer, self.measured.as_ref()) {
            let drop_now = (c.now_ns)();
            let sums = measured.lock().unwrap_or_else(|p| p.into_inner());
            let mut sub = sums.sample(self.drivers);
            // Attribute post-completion thread wake / scope join latency (`done_cv` /
            // `handle.join`) to `os_off_cpu_ns`, bounded by the fork's actual
            // unexplained wall slack.
            if sums.completed == self.drivers {
                if let Some((last_ts, _)) = sums.last {
                    let fork_wall = drop_now.saturating_sub(c.since);
                    let accounted = sub
                        .phases
                        .into_iter()
                        .chain([
                            sub.driver_tail_ns,
                            sub.breakdown.stage_setup_ns,
                            sub.breakdown.scan_io_ns,
                            sub.breakdown.pool_queue_wait_ns,
                            sub.breakdown.os_off_cpu_ns,
                            sub.breakdown.exchange_finish_ns,
                        ])
                        .fold(0u64, u64::saturating_add);
                    let slack = fork_wall.saturating_sub(accounted);
                    let post_complete = drop_now.saturating_sub(last_ts).min(slack);
                    sub.breakdown.os_off_cpu_ns += post_complete;
                }
            }
            drop(sums);
            c.sample.merge(sub);
            c.since = drop_now;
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

    #[test]
    fn rest_breakdown_waits_preserve_enclosing_spill_and_track_worker_wall() {
        static NOW: AtomicU64 = AtomicU64::new(100);
        fn clock() -> u64 {
            NOW.load(Ordering::Relaxed)
        }
        fn step(n: u64) {
            NOW.fetch_add(n, Ordering::Relaxed);
        }
        let attempt = Attempt::begin(clock);
        {
            let _setup = wait(Wait::StageSetup);
            step(11);
        }
        {
            let _scan = wait_if_running(Wait::ScanIo);
            step(13);
        }
        {
            // Nested wait_if_running(ScanIo) inside Wait::Spill must stay attributed to Spill.
            let _spill = wait(Wait::Spill);
            step(7);
            let _nested_scan = wait_if_running(Wait::ScanIo);
            step(5);
        }
        {
            let _queue = wait(Wait::PoolQueue);
            step(17);
        }
        {
            let _finish = wait(Wait::ExchangeFinish);
            step(19);
        }
        let sample = attempt.finish();
        assert_eq!(sample.worker_wall_ns, 72);
        assert_eq!(sample.phases[3], 12);
        assert_eq!(sample.breakdown.stage_setup_ns, 11);
        assert_eq!(sample.breakdown.scan_io_ns, 13);
        assert_eq!(sample.breakdown.pool_queue_wait_ns, 17);
        assert_eq!(sample.breakdown.exchange_finish_ns, 19);
    }
}
