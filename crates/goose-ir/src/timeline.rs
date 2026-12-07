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

//! Optional observer for synchronous operator and wait boundaries.
//! An independent, single-query diagnostic process installs its observer once.
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::OnceLock;

/// Identity captured when an operator submits synchronous work to the pool.
#[derive(Clone, Copy, Debug)]
pub struct OperatorContext {
    pub name: &'static str,
    pub instance: u64,
    pub phase: Option<&'static str>,
}

#[derive(Clone, Copy, Debug)]
pub enum Activity {
    Query,
    Driver {
        pipeline: usize,
        driver: usize,
        owner: Option<OperatorContext>,
    },
    Morsel {
        id: u64,
    },
    Compute {
        operator: &'static str,
        instance: Option<u64>,
        rows: usize,
    },
    Phase(&'static str),
    Wait(&'static str),
    Spill,
}

#[derive(Clone, Copy, Debug)]
pub enum Event {
    DriverInterval(DriverInterval),
    WorkerPark { at: u64, entering: bool },
    Enter(Activity),
    Leave,
    Output { rows: usize, bytes: Option<usize> },
}

#[derive(Clone, Copy, Debug)]
pub struct DriverInterval {
    pub pipeline: usize,
    pub driver: usize,
    pub state: &'static str,
    pub from_ns: u64,
    pub to_ns: u64,
}

#[derive(Clone, Copy)]
pub struct Observer {
    pub event: fn(Event),
    pub timestamp: fn() -> u64,
    pub current_operator: fn() -> Option<OperatorContext>,
    pub operator_cost: fn(u64) -> Option<OperatorCost>,
}

/// Exclusive observed CPU across threads and elapsed time in each instrumented wait.
#[derive(Debug, Default)]
pub struct OperatorCost {
    pub self_cpu_ns: Option<u64>,
    pub waits_ns: std::collections::BTreeMap<&'static str, u64>,
}

/// Available only in the local capture which allocated the operator instance.
pub fn operator_cost(instance: u64) -> Option<OperatorCost> {
    (OBSERVER.get()?.operator_cost)(instance)
}

pub fn current_operator() -> Option<OperatorContext> {
    (OBSERVER.get()?.current_operator)()
}

pub fn timestamp() -> Option<u64> {
    OBSERVER.get().map(|observer| (observer.timestamp)())
}

/// A dedicated scheduler worker has no runnable driver. Track this outside
/// the RAII stack: a condvar wait can cross either end of the query window.
#[inline]
pub fn worker_park(entering: bool) {
    if let Some(observer) = OBSERVER.get() {
        (observer.event)(Event::WorkerPark {
            at: (observer.timestamp)(),
            entering,
        });
    }
}

pub fn driver_interval(interval: DriverInterval) {
    if let Some(observer) = OBSERVER.get() {
        (observer.event)(Event::DriverInterval(interval));
    }
}

/// Returns whether a timeline observer (e.g. `goose profile`) is currently installed.
#[inline]
pub fn is_active() -> bool {
    OBSERVER.get().is_some()
}

/// Process-unique identity allocated once per physical pipeline. Zero is unassigned.
/// Allocated unconditionally so execution flow sampling and diagnostics can correlate
/// pipelines and drivers without enabling timeline profiling.
pub fn pipeline_id() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

#[inline]
pub fn output(counts: impl FnOnce() -> (usize, Option<usize>)) {
    if let Some(observer) = OBSERVER.get() {
        let (rows, bytes) = counts();
        (observer.event)(Event::Output { rows, bytes });
    }
}
static OBSERVER: OnceLock<Observer> = OnceLock::new();

pub fn install(observer: Observer) -> Result<(), Observer> {
    OBSERVER.set(observer)
}

#[must_use]
pub struct Span(Option<fn(Event)>, PhantomData<Rc<()>>);

/// Build labels and take timestamps only when a recorder is attached. Spans
/// cannot move between threads; asynchronous driver waits use separate tracks.
#[inline]
pub fn enter(activity: impl FnOnce() -> Activity) -> Span {
    let observer = OBSERVER.get().map(|observer| observer.event);
    if let Some(record) = observer {
        record(Event::Enter(activity()));
    }
    Span(observer, PhantomData)
}

/// Name a substep while retaining the enclosing physical operator and row counts.
#[inline]
pub fn phase(name: &'static str) -> Span {
    enter(|| Activity::Phase(name))
}

impl Drop for Span {
    #[inline]
    fn drop(&mut self) {
        if let Some(record) = self.0 {
            record(Event::Leave);
        }
    }
}
