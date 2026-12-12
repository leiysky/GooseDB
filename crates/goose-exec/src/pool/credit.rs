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

//! Stack-preserving suspension for synchronous shuffle-producing callbacks. A
//! driver may emit more than one batch from a single join or scan callback. Its
//! stack owns the pending frame and runs only while it holds a scheduled grant.
use std::cell::Cell;
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::mpsc::channel;
use std::sync::mpsc::Receiver;
use std::sync::mpsc::Sender;
use std::sync::Arc;

use parking_lot::Mutex;

use super::with_driver;
use super::DriverBlock;
use super::DriverTicket;
use super::MorselThreadPool;
use super::QuantumStep;
use super::DEFAULT_CPU_QUANTUM_NS;
use super::NESTED_NS;
use super::WORKER_POOL;
use crate::error::ExecError;

enum Event {
    Ready,
    Blocked(DriverBlock),
    Done,
}
struct Grant {
    worker: bool,
}
struct Continuation {
    grants: Receiver<Grant>,
    events: Sender<(Event, u64, u64)>,
    pool: Arc<MorselThreadPool>,
    start: Cell<fastant::Instant>,
    nested_start: Cell<u64>,
    cpu: Cell<Option<super::CpuCharge>>,
}
thread_local! {
    static CURRENT: RefCell<Option<Rc<Continuation>>> = const { RefCell::new(None) };
}
impl Continuation {
    fn resume(&self) -> bool {
        let Ok(grant) = self.grants.recv() else {
            return false;
        };
        WORKER_POOL.set(if grant.worker {
            Arc::as_ptr(&self.pool.state)
        } else {
            std::ptr::null()
        });
        self.nested_start.set(NESTED_NS.get());
        self.start.set(fastant::Instant::now());
        self.cpu
            .set(self.pool.worker_node.then(super::CpuCharge::start));
        true
    }
    fn report(&self, event: Event) -> bool {
        self.events
            .send((
                event,
                NESTED_NS.get().saturating_sub(self.nested_start.get()),
                self.cpu.get().map_or(0, super::CpuCharge::elapsed),
            ))
            .is_ok()
    }
    fn suspend(&self, event: Event) -> bool {
        self.report(event) && self.resume()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CreditWait {
    Resumed,
    Blocking,
    Stopped,
}

/// Suspends the current continuation until the scheduler grants credit. Without
/// a scoped continuation, returns [`CreditWait::Blocking`] so the caller uses
/// its ordinary blocking transport path.
pub(crate) fn wait_for_credit(ticket: Option<DriverTicket>) -> CreditWait {
    CURRENT.with_borrow(|slot| match slot {
        None => CreditWait::Blocking,
        Some(c) => {
            let _wait = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::Credit);
            if c.suspend(Event::Blocked(DriverBlock::OutputCredit(ticket))) {
                CreditWait::Resumed
            } else {
                CreditWait::Stopped
            }
        }
    })
}

pub(crate) fn checkpoint(blocked: Option<DriverBlock>) -> exn::Result<(), ExecError> {
    CURRENT.with_borrow(|slot| {
        if let Some(c) = slot {
            let ready = if let Some(reason) = blocked {
                let _sample = reason.sampled_wait();
                c.suspend(Event::Blocked(reason))
            } else if c.pool.state.contended()
                && (c.start.get().elapsed().as_nanos() as u64)
                    .saturating_sub(NESTED_NS.get().saturating_sub(c.nested_start.get()))
                    >= DEFAULT_CPU_QUANTUM_NS
            {
                let _queue = goose_ir::task_path::wait(goose_ir::task_path::Wait::PoolQueue);
                c.suspend(Event::Ready)
            } else {
                true
            };
            if !ready {
                return Err(ExecError::cancelled("Shuffle driver stopped").into());
            }
        }
        Ok(())
    })
}

/// At most one callback stack per logical driver. The scheduler never parks a
/// pool worker on shuffle capacity, and retains ownership of every CPU grant.
pub(crate) fn run<T: Send>(
    count: usize,
    work: impl Fn(usize) -> exn::Result<T, ExecError> + Sync,
) -> exn::Result<Vec<T>, ExecError> {
    let pipeline = goose_ir::timeline::pipeline_id();
    let path = goose_ir::task_path::Fork::detach(count);
    let branch = path.branch();
    let detach_ns = branch.now_ns();
    let pool = MorselThreadPool::global();
    let host = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    let deadline = goose_vector::QueryDeadline::current();
    let scan = goose_vector::ScanByteBudget::current();
    std::thread::scope(|scope| {
        let results: Vec<_> = (0..count).map(|_| Mutex::new(None)).collect();
        // Start the stack only after its first fair CPU admission. Queued
        // drivers have neither an operating-system thread nor a pending frame.
        let init = |driver| {
            let (grant, grants) = channel();
            let (events, event) = channel();
            let (host, tenant, scan, pool, work) = (
                host.clone(),
                tenant.clone(),
                scan.clone(),
                pool.clone(),
                &work,
            );
            let branch = &branch;
            let handle = std::thread::Builder::new()
                .name("goose-shuffle-driver".into())
                .spawn_scoped(scope, move || {
                    let _node =
                        MorselThreadPool::enter_worker(pool.worker_node.then(|| pool.clone()));
                    let _host = host.enter();
                    let _tenant = tenant.enter();
                    let _deadline = deadline.replace();
                    let _scan = scan.enter();
                    let continuation = Rc::new(Continuation {
                        grants,
                        events,
                        pool,
                        start: Cell::new(fastant::Instant::now()),
                        nested_start: Cell::new(0),
                        cpu: Cell::new(None),
                    });
                    if !continuation.resume() {
                        return Err(ExecError::cancelled(
                            "Shuffle driver stopped before admission",
                        )
                        .into());
                    }
                    if driver == 0 {
                        if let (Some(start), Some(now)) = (detach_ns, branch.now_ns()) {
                            branch.add_wait(
                                goose_ir::task_path::Wait::PoolQueue,
                                now.saturating_sub(start),
                            );
                        }
                    }
                    CURRENT.set(Some(continuation.clone()));
                    let result =
                        with_driver(&continuation.pool.state, &tenant, pipeline, driver, || {
                            branch.run(driver, || work(driver))
                        });
                    if result.is_ok() {
                        branch.completed(driver);
                    }
                    CURRENT.set(None);
                    continuation.report(Event::Done);
                    result
                })
                .map_err(|e| ExecError::internal(format!("Could not start shuffle driver: {e}")))?;
            Ok::<_, ExecError>((grant, event, handle))
        };
        pool.scope_quanta(count, &init, &|driver, state, _budget| {
            let (grant, event, handle) = match state {
                Ok(state) => state,
                Err(error) => {
                    *results[driver].lock() = Some(Err(error.into()));
                    return QuantumStep::Done;
                }
            };
            let worker = std::ptr::eq(WORKER_POOL.get(), Arc::as_ptr(&pool.state));
            let reply = grant
                .send(Grant { worker })
                .ok()
                .and_then(|()| event.recv().ok());
            if let Some((signal, nested, delegated)) = reply {
                super::DELEGATED_CPU.set(super::DELEGATED_CPU.get().saturating_add(delegated));
                NESTED_NS.set(NESTED_NS.get().saturating_add(nested));
                match signal {
                    Event::Ready => return QuantumStep::Continue(Ok((grant, event, handle))),
                    Event::Blocked(reason) => {
                        return QuantumStep::Blocked(Ok((grant, event, handle)), reason);
                    }
                    Event::Done => {}
                }
            }
            let result = handle
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            *results[driver].lock() = Some(result);
            QuantumStep::Done
        });
        results
            .into_iter()
            .map(|slot| {
                slot.into_inner()
                    .ok_or_else(|| ExecError::internal("Missing shuffle driver result"))?
            })
            .collect()
    })
}
