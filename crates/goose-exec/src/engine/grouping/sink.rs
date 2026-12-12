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

//! Per-driver aggregation state and its spill lifetime.
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::spill_arbiter::SpillConsumer;
use crate::spill_arbiter::SpillRegistration;
use crate::spill_arbiter::SpillWork;

pub(in crate::engine) struct AggregateDriver {
    exec: Arc<HashAggExec>,
    state: Result<DriverAggState, ExecError>,
    reservation: MemoryReservation,
    spill: Option<Arc<AggSpillCoordinator>>,
}

impl AggregateDriver {
    fn ingest(&mut self, batch: &RowVector, flow_bytes: Option<u64>) -> exn::Result<(), ExecError> {
        let _span = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Compute {
            operator: "HashAggregate",
            instance: Some(self.exec.metrics.profile_id()),
            rows: batch.active_rows(),
        });
        let _flow_op = crate::flow::enter_op(&self.exec.metrics);
        if crate::flow::is_active() {
            let bytes = flow_bytes.unwrap_or_else(|| batch.decoded_bytes() as u64);
            self.exec.metrics.add_bytes_in(bytes);
        }
        self.ingest_slice(batch, true)
    }

    fn ingest_slice(
        &mut self,
        batch: &RowVector,
        record_input: bool,
    ) -> exn::Result<(), ExecError> {
        use crate::operators::hash_agg::HashAggMode;
        use crate::operators::hash_agg::Ingest;
        let state = self.state.as_mut().map_err(|e| exn::Exn::new(e.clone()))?;
        if let Ingest::Denied(error) = self.exec.try_ingest_batch(
            state,
            batch,
            self.exec.mode == HashAggMode::Final,
            record_input,
            true,
            Some(&mut self.reservation),
        )? {
            if self.spill.is_none() {
                return Err(error);
            }
            if state.has_groups() {
                self.spill_groups(None)?;
                return self.ingest_slice(batch, false);
            }
            if batch.num_rows <= 1 {
                return Err(error);
            }
            let mid = batch.num_rows / 2;
            self.ingest_slice(&batch.slice(0, mid), false)?;
            return self.ingest_slice(&batch.slice(mid, batch.num_rows - mid), false);
        }
        match state.charge_to(&mut self.reservation) {
            Err(err)
                if err.code == ErrorCode::MemoryLimitExceeded
                    && self.spill.is_some()
                    && state.has_groups() =>
            {
                self.spill_groups(None)
            }
            result => result,
        }
    }

    fn spill_groups(&mut self, work: Option<&mut SpillWork>) -> exn::Result<(), ExecError> {
        let spill = self.spill.as_ref().expect("registered aggregate can spill");
        let current = self.state.as_mut().map_err(|e| exn::Exn::new(e.clone()))?;
        let state = std::mem::replace(current, self.exec.new_driver_state());
        if let Err(error) = spill.spill_driver_state(state, &mut self.reservation, work) {
            self.state = Err((*error).clone());
            return Err(error);
        }
        self.reservation.clear();
        Ok(())
    }
}

impl SpillConsumer for Mutex<AggregateDriver> {
    fn reclaimable_bytes(&self) -> usize {
        let driver = self.lock();
        if driver.state.as_ref().is_ok_and(DriverAggState::has_groups) {
            driver.reservation.releasable_charge()
        } else {
            0
        }
    }

    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let mut driver = self.lock();
        if !driver
            .state
            .as_ref()
            .map_err(|e| exn::Exn::new(e.clone()))?
            .has_groups()
        {
            return Ok(0);
        }
        let freed = driver.reservation.releasable_charge();
        driver.spill_groups(Some(work))?;
        Ok(freed)
    }
}

pub(in crate::engine) enum AggregateSink {
    Local(Box<AggregateDriver>),
    Spillable(Arc<Mutex<AggregateDriver>>, SpillRegistration),
}

impl AggregateSink {
    pub(in crate::engine) fn new(
        exec: Arc<HashAggExec>,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let arbiter = spill
            .as_ref()
            .and(pool.as_ref())
            .map(|pool| &pool.spill_arbiter);
        let driver = AggregateDriver {
            state: Ok(exec.new_driver_state()),
            exec,
            spill,
            reservation: MemoryReservation::new(pool.clone(), "HashAggExec"),
        };
        match arbiter {
            Some(arbiter) => {
                let state = Arc::new(Mutex::new(driver));
                let registration = arbiter.register(&state);
                Self::Spillable(state, registration)
            }
            None => Self::Local(Box::new(driver)),
        }
    }

    pub(in crate::engine) fn ingest(
        &mut self,
        batch: &RowVector,
        flow_bytes: Option<u64>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Local(state) => state.ingest(batch, flow_bytes),
            Self::Spillable(state, _) => state.lock().ingest(batch, flow_bytes),
        }
    }

    pub(in crate::engine) fn flush_memory(&mut self) -> exn::Result<(), ExecError> {
        match self {
            Self::Local(_) => Ok(()),
            Self::Spillable(state, _) => {
                let mut driver = state.lock();
                if driver
                    .state
                    .as_ref()
                    .map_err(|e| exn::Exn::new(e.clone()))?
                    .has_groups()
                {
                    driver.spill_groups(None)?;
                }
                match &driver.spill {
                    Some(spill) => spill.flush_staged(),
                    None => Ok(()),
                }
            }
        }
    }

    pub(in crate::engine) fn finish(
        self,
    ) -> exn::Result<(DriverAggState, MemoryReservation), ExecError> {
        let mut driver = match self {
            Self::Local(state) => *state,
            Self::Spillable(state, registration) => {
                drop(registration);
                Arc::into_inner(state)
                    .ok_or_else(|| {
                        ExecError::internal("Aggregate driver still referenced after detach")
                    })?
                    .into_inner()
            }
        };
        let mut state = driver.state?;
        state.finish_ingest(&mut driver.reservation)?;
        Ok((state, driver.reservation))
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::col;
    use goose_ir::count_star;
    use goose_vector::SpillRuntime;
    use goose_vector::Vector;

    use super::*;
    use crate::metrics::OperatorMetrics;
    use crate::operators::hash_agg::HashAggMode;

    #[test]
    fn replay_pressure_flushes_real_aggregate_groups_and_preserves_counts() {
        let pool = MemoryPool::new(64 << 20);
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let output = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("n", DataType::Int64, false),
        ]));
        let exec = Arc::new(
            HashAggExec::new(
                vec![col("k")],
                &[count_star()],
                &schema,
                HashAggMode::Single,
                output,
                4,
                OperatorMetrics::new_arc(),
            )
            .unwrap()
            .with_memory_pool(Some(&pool)),
        );
        let scratch = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let coordinator = Arc::new(AggSpillCoordinator::new(
            exec.clone(),
            scratch.clone(),
            4096,
            Some(&pool),
            1,
        ));
        let mut sink =
            AggregateSink::new(exec.clone(), Some(coordinator.clone()), Some(pool.clone()));
        let keys = (0..65536)
            .map(goose_ir::ScalarValue::Int64)
            .collect::<Vec<_>>();
        let column = Arc::new(Vector::from_scalars(&DataType::Int64, &keys).unwrap());
        let input = RowVector::new(schema, vec![column]).unwrap();
        sink.ingest(&input, None).unwrap();
        for cancel in [true, false] {
            let fail_scratch = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
            let fail_writer = Arc::new(AggSpillCoordinator::new(
                exec.clone(),
                fail_scratch.clone(),
                4096,
                Some(&pool),
                1,
            ));
            let mut failed =
                AggregateSink::new(exec.clone(), Some(fail_writer), Some(pool.clone()));
            failed.ingest(&input, None).unwrap();
            let AggregateSink::Spillable(driver, _) = &failed else {
                unreachable!()
            };
            let check = || {
                if cancel {
                    Err(exn::Exn::new(ExecError::cancelled(
                        "stopped during forced spill",
                    )))
                } else {
                    Ok(())
                }
            };
            let mut work = SpillWork::new(if cancel { u64::MAX } else { 0 }, &check);
            let expected = if cancel {
                ErrorCode::Cancelled
            } else {
                ErrorCode::MemoryLimitExceeded
            };
            assert_eq!(driver.spill(&mut work).unwrap_err().code, expected);
            assert!(fail_scratch.bytes_spilled() > 0);
            assert_eq!(failed.ingest(&input, None).unwrap_err().code, expected);
            assert!(failed.finish().is_err());
        }
        assert_eq!(scratch.bytes_spilled(), 0);
        let needed = pool.available_bytes() + 1;
        let lease = pool
            .spill_arbiter
            .retry(
                || {
                    let mut lease = MemoryReservation::new(Some(pool.clone()), "Replay");
                    lease.try_grow(needed)?;
                    Ok(lease)
                },
                || Ok(()),
            )
            .unwrap();
        drop(lease);
        assert!(scratch.bytes_spilled() > 0);
        let mut seen = vec![false; keys.len()];
        let stream = coordinator
            .finalize(vec![sink.finish().unwrap()], None, Some(pool), None, None)
            .unwrap();
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in 0..batch.active_rows() {
                let values = batch.get_row(row);
                let [
                    goose_ir::ScalarValue::Int64(k),
                    goose_ir::ScalarValue::Int64(1),
                ] = values.as_slice()
                else {
                    panic!("unexpected group {values:?}");
                };
                assert!(!std::mem::replace(&mut seen[*k as usize], true));
            }
        }
        assert!(seen.into_iter().all(|present| present));
    }
}
