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

//! Driver error propagation across sibling drivers.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use crate::engine::pipeline::scheduling::run_driver_tasks_quanta;
use crate::engine::pipeline::scheduling::SinkDriverState;
use crate::engine::steps::DriverSink;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::spill_buffer::SpillableBatchBuffer;

#[test]
fn first_driver_error_retires_siblings() {
    // Siblings would spin until this bound if the failure did not stop them.
    const SIBLING_STEP_BOUND: usize = 1 << 26;
    let failed = AtomicBool::new(false);
    let sibling_steps = AtomicUsize::new(0);
    let exhausted = AtomicBool::new(false);
    let init = |driver| {
        Ok(SinkDriverState {
            sink: DriverSink::Collect(SpillableBatchBuffer::new(
                None,
                None,
                OperatorMetrics::new_arc(),
                "Driver abort test",
            )),
            scratches: Vec::new(),
            cursor: driver,
            blocked: None,
            has_open_claim: false,
        })
    };
    let advance = |state: &mut SinkDriverState<'_, usize>| {
        if state.cursor == 0 {
            failed.store(true, Ordering::Release);
            return Err(ExecError::internal("first driver failed").into());
        }
        if sibling_steps.fetch_add(1, Ordering::Relaxed) >= SIBLING_STEP_BOUND {
            exhausted.store(true, Ordering::Relaxed);
            return Ok(false);
        }
        Ok(true)
    };
    let err = run_driver_tasks_quanta(4, &init, &advance)
        .err()
        .expect("the failing driver must fail the pipeline");
    assert!(failed.load(Ordering::Acquire));
    assert!(err.to_string().contains("first driver failed"), "{err}");
    assert!(
        !exhausted.load(Ordering::Relaxed),
        "siblings kept running after the first error"
    );
}
