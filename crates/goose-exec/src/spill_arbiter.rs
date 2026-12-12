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

//! Query-scoped arbitration at disk replay admission. Prefer larger consumers, then
//! earlier registrations. Ordinary operator-local spilling does not spend this budget.

use std::cmp::Reverse;
use std::sync::Arc;
use std::sync::Weak;

use goose_ir::ErrorCode;
use parking_lot::Mutex;

use crate::error::ExecError;

pub(crate) type CheckCancelled<'a> = &'a dyn Fn() -> exn::Result<(), ExecError>;

pub(crate) trait SpillConsumer: Send + Sync {
    fn reclaimable_bytes(&self) -> usize;
    /// Return the released reservation before accounting for newly retained writer memory.
    /// Any error is terminal: partial groups or rows may already have been written.
    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError>;
}

/// Charge only writes issued by this eviction. Both measurements are made while
/// holding the partition writer lock so concurrent drivers cannot affect the delta.
pub(crate) struct SpillWork<'a> {
    cancelled: CheckCancelled<'a>,
    remaining: u64,
    written: u64,
    writer_growth: usize,
}

impl<'a> SpillWork<'a> {
    pub(crate) fn new(remaining: u64, cancelled: CheckCancelled<'a>) -> Self {
        Self {
            cancelled,
            remaining,
            written: 0,
            writer_growth: 0,
        }
    }

    pub(crate) fn record(
        &mut self,
        written: u64,
        before: usize,
        after: usize,
    ) -> exn::Result<(), ExecError> {
        self.writer_growth = self
            .writer_growth
            .saturating_add(after.saturating_sub(before));
        self.written = self.written.saturating_add(written);
        (self.cancelled)()?;
        if self.written > self.remaining {
            exn::bail!(ExecError::memory_limit_exceeded(
                "Disk replay exhausted its query-wide forced spill byte budget"
            ));
        }
        Ok(())
    }
}

/// Bound repeated tiny evictions as well as their unproductive I/O. These limits
/// cover exceptional cross-operator reclamation only. Normal partition writes
/// can process arbitrarily many multiples of the query's resident budget.
const MAX_STALLED_SPILLS: usize = 64;

#[derive(Default, Debug)]
struct SpillUsage {
    stalled_attempts: usize,
    /// Forced writes not yet repaid by released reservations. An eviction that
    /// returns at least the bytes it wrote leaves this unchanged, so a query can
    /// stream through many times its budget. Thrashing accumulates it instead.
    written: u64,
}

#[derive(Debug)]
pub(crate) struct SpillArbiter {
    consumers: Mutex<Vec<Weak<dyn SpillConsumer>>>,
    arbitration: Mutex<SpillUsage>,
    byte_limit: u64,
}

/// Dropping the registration waits for any outstanding spill before the operator
/// seals or transfers its state. The registry does not keep a finished plan alive.
pub(crate) struct SpillRegistration {
    arbiter: Arc<SpillArbiter>,
    consumer: Weak<dyn SpillConsumer>,
}

impl Drop for SpillRegistration {
    fn drop(&mut self) {
        let _guard = self.arbiter.arbitration.lock();
        self.arbiter
            .consumers
            .lock()
            .retain(|c| !c.ptr_eq(&self.consumer));
    }
}

impl SpillArbiter {
    /// Permit up to one complete query memory budget of compressed writes beyond
    /// the reservations those writes released.
    pub(crate) fn new(query_limit: usize) -> Self {
        Self {
            consumers: Mutex::default(),
            arbitration: Mutex::default(),
            byte_limit: query_limit as u64,
        }
    }

    pub(crate) fn register<T: SpillConsumer + 'static>(
        self: &Arc<Self>,
        consumer: &Arc<T>,
    ) -> SpillRegistration {
        let weak = Arc::downgrade(consumer) as Weak<dyn SpillConsumer>;
        self.consumers.lock().push(weak.clone());
        SpillRegistration {
            arbiter: self.clone(),
            consumer: weak,
        }
    }

    /// Call only at a source boundary, before publishing rows and outside consumer locks.
    /// Recheck admission under the gate before spending I/O on behalf of another driver.
    /// `read` must leave its state unchanged when it fails, because it can run again.
    pub(crate) fn retry<T>(
        &self,
        mut read: impl FnMut() -> exn::Result<T, ExecError>,
        check_cancelled: impl Fn() -> exn::Result<(), ExecError>,
    ) -> exn::Result<T, ExecError> {
        match read() {
            Err(e) if e.code == ErrorCode::MemoryLimitExceeded => {}
            result => return result,
        }
        let mut usage = self.arbitration.try_lock().unwrap_or_else(|| {
            let _wait = goose_ir::timeline::enter(|| {
                goose_ir::timeline::Activity::Wait("memory arbitration")
            });
            self.arbitration.lock()
        });
        check_cancelled()?;
        let consumers: Vec<_> = self
            .consumers
            .lock()
            .iter()
            .filter_map(Weak::upgrade)
            .collect();
        let mut ranked: Vec<_> = consumers
            .into_iter()
            .map(|consumer| (consumer.reclaimable_bytes(), consumer))
            .filter(|(bytes, _)| *bytes != 0)
            .collect();
        ranked.sort_by_key(|(bytes, _)| Reverse(*bytes));
        // A concurrent driver may have returned memory while we ranked the victims.
        check_cancelled()?;
        let mut blocked = match read() {
            Err(error) if error.code == ErrorCode::MemoryLimitExceeded => error,
            result => return result,
        };
        for (_, consumer) in ranked {
            check_cancelled()?;
            if usage.stalled_attempts >= MAX_STALLED_SPILLS || usage.written >= self.byte_limit {
                exn::bail!(ExecError::memory_limit_exceeded(format!(
                    "Disk replay exhausted its forced spill budget ({} stalled attempts, {} bytes written): {blocked}",
                    usage.stalled_attempts, usage.written
                )));
            }
            let mut work = SpillWork::new(self.byte_limit - usage.written, &check_cancelled);
            let result = {
                let _spill = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Spill);
                consumer.spill(&mut work)
            };
            usage.written = usage.written.saturating_add(work.written);
            // An error may follow a partial write; the owner is now failed as well.
            let released = result?;
            // Writes that returned memory made progress; only the excess counts.
            let repaid = released.saturating_sub(work.writer_growth);
            usage.written = usage.written.saturating_sub(repaid as u64);
            check_cancelled()?;
            match read() {
                Err(error) if error.code == ErrorCode::MemoryLimitExceeded => {
                    blocked = error;
                    // Writers retain some of the victim's returned charge. Even if this
                    // victim made little progress, later victims may admit the same frame.
                    usage.stalled_attempts += 1;
                    if usage.stalled_attempts >= MAX_STALLED_SPILLS {
                        exn::bail!(ExecError::memory_limit_exceeded(format!(
                            "Disk replay exhausted its stalled attempts; last eviction returned {released} bytes of reservations and grew its writers by {} bytes: {blocked}",
                            work.writer_growth
                        )));
                    }
                }
                result => {
                    usage.stalled_attempts = 0;
                    return result;
                }
            }
        }
        Err(blocked)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;

    struct Victim {
        held: usize,
        written: u64,
        growth: usize,
        fail_after_write: bool,
        calls: AtomicUsize,
    }

    impl Victim {
        fn new(held: usize, written: u64) -> Self {
            Self {
                held,
                written,
                growth: 0,
                fail_after_write: false,
                calls: 0.into(),
            }
        }
    }

    impl SpillConsumer for Victim {
        fn reclaimable_bytes(&self) -> usize {
            self.held
        }

        fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            work.record(self.written, 0, self.growth)?;
            if self.fail_after_write {
                exn::bail!(ExecError::memory_limit_exceeded(
                    "could not encode second partial group"
                ));
            }
            Ok(self.held)
        }
    }

    fn denied() -> exn::Result<(), ExecError> {
        exn::bail!(ExecError::memory_limit_exceeded("blocked frame admission"))
    }

    #[test]
    fn partial_spill_failure_is_terminal_even_for_memory_errors() {
        let arbiter = Arc::new(SpillArbiter::new(4096));
        let first = Arc::new(Victim {
            fail_after_write: true,
            ..Victim::new(1024, 80)
        });
        let second = Arc::new(Victim::new(1024, 40));
        let _first = arbiter.register(&first);
        let _second = arbiter.register(&second);
        let err = arbiter.retry(denied, || Ok(())).unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        assert!(err.to_string().contains("second partial group"));
        assert_eq!(arbiter.arbitration.lock().written, 80);
        assert_eq!(first.calls.load(Ordering::SeqCst), 1);
        assert_eq!(second.calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn registered_empty_and_cancelled_consumers_are_not_spilled() {
        let arbiter = Arc::new(SpillArbiter::new(4096));
        let empty = Arc::new(Victim::new(0, 5));
        let _empty = arbiter.register(&empty);
        assert_eq!(
            arbiter.retry(denied, || Ok(())).unwrap_err().code,
            ErrorCode::MemoryLimitExceeded
        );
        let live = Arc::new(Victim::new(64, 50));
        let _live = arbiter.register(&live);
        let result = arbiter.retry(denied, || {
            Err(exn::Exn::new(ExecError::cancelled("cancel")))
        });
        assert_eq!(result.unwrap_err().code, ErrorCode::Cancelled);
        assert_eq!(arbiter.arbitration.lock().stalled_attempts, 0);
    }

    /// Admit one replay frame per spill of `victim`, stopping at the first error.
    fn replay_frames(arbiter: &SpillArbiter, victim: &Victim, frames: usize) -> Option<String> {
        (0..frames).find_map(|frame| {
            arbiter
                .retry(
                    || {
                        if victim.calls.load(Ordering::SeqCst) > frame {
                            Ok(())
                        } else {
                            denied()
                        }
                    },
                    || Ok(()),
                )
                .err()
                .map(|error| error.to_string())
        })
    }

    #[test]
    fn productive_evictions_stream_beyond_the_byte_budget() {
        // Each eviction writes one byte and returns 64: far more than the budget
        // passes through disk, but every write was repaid by released memory.
        let arbiter = Arc::new(SpillArbiter::new(80));
        let victim = Arc::new(Victim::new(64, 1));
        let _registration = arbiter.register(&victim);
        assert_eq!(replay_frames(&arbiter, &victim, 800), None);
        let usage = arbiter.arbitration.lock();
        assert_eq!((usage.stalled_attempts, usage.written), (0, 0));
    }

    #[test]
    fn forced_io_is_bounded_across_distinct_replay_frames() {
        // Each eviction writes 30 bytes to release one: the excess accumulates.
        let arbiter = Arc::new(SpillArbiter::new(80));
        let victim = Arc::new(Victim::new(1, 30));
        let _registration = arbiter.register(&victim);
        let error =
            replay_frames(&arbiter, &victim, 80).expect("thrashing must exhaust the budget");
        assert!(error.contains("forced spill"), "{error}");
        assert!(victim.calls.load(Ordering::SeqCst) <= 3);
        assert_eq!(arbiter.arbitration.lock().stalled_attempts, 0);

        // Writer growth that retains the released charge is not progress either.
        let arbiter = Arc::new(SpillArbiter::new(80));
        let victim = Arc::new(Victim {
            growth: 64,
            ..Victim::new(64, 30)
        });
        let _registration = arbiter.register(&victim);
        let error = replay_frames(&arbiter, &victim, 80).expect("retained writes must count");
        assert!(error.contains("forced spill"), "{error}");
    }

    #[test]
    fn writer_growth_does_not_prevent_retrying_a_frame_or_other_victims() {
        let arbiter = Arc::new(SpillArbiter::new(4096));
        let first = Arc::new(Victim {
            growth: 1024,
            ..Victim::new(900, 2)
        });
        let second = Arc::new(Victim::new(100, 1));
        let _first = arbiter.register(&first);
        let _second = arbiter.register(&second);
        arbiter
            .retry(
                || {
                    if second.calls.load(Ordering::SeqCst) > 0 {
                        Ok(())
                    } else {
                        denied()
                    }
                },
                || Ok(()),
            )
            .unwrap();
        assert_eq!(first.calls.load(Ordering::SeqCst), 1);
        assert_eq!(second.calls.load(Ordering::SeqCst), 1);

        let zero = Arc::new(SpillArbiter::new(4096));
        let _registered = zero.register(&first);
        for _ in 0..MAX_STALLED_SPILLS {
            assert!(zero.retry(denied, || Ok(())).is_err());
        }
        assert!(
            zero.retry(denied, || Ok(()))
                .unwrap_err()
                .to_string()
                .contains("stalled attempts")
        );
    }
}
