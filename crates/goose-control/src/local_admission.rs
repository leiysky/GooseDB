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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::ControlError;

#[derive(Default)]
struct LocalAdmission {
    admitted: Mutex<usize>,
    released: Condvar,
}

pub(super) struct Lease {
    admission: Arc<LocalAdmission>,
    weight: usize,
}

impl Drop for Lease {
    fn drop(&mut self) {
        *self.admission.admitted.lock() -= self.weight;
        self.admission.released.notify_all();
    }
}

fn materializes(plan: &LogicalPlan) -> bool {
    let mut pending = vec![plan];
    while let Some(node) = pending.pop() {
        match node {
            LogicalPlan::Join { .. }
            | LogicalPlan::AsofJoin { .. }
            | LogicalPlan::Window { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Distinct { .. }
            | LogicalPlan::SetOperation { .. }
            | LogicalPlan::Union { all: false, .. } => return true,
            LogicalPlan::Aggregate {
                group_exprs,
                aggr_exprs,
                ..
            } if !group_exprs.is_empty() || aggr_exprs.iter().any(aggregate_state_grows) => {
                return true;
            }
            _ => (),
        }
        pending.extend(node.children());
    }
    false
}

fn aggregate_state_grows(expr: &Expr) -> bool {
    expr.any_expr(&mut |child| match child {
        Expr::Aggregate { func, distinct, .. } => {
            *distinct || func.is_holistic() || func.accepts_order_by()
        }
        _ => false,
    })
}

/// Limits simultaneous materialization in a container. Scan estimates describe the
/// decoded input; a spillable operator may also own query state and encode a second
/// copy of its input for replay. Pure scans and other streaming queries keep running.
pub(super) fn acquire(
    plan: &LogicalPlan,
    scan_bytes: u64,
    config: &ExecutionConfig,
    cancel: Option<&AtomicBool>,
) -> exn::Result<Option<Lease>, ControlError> {
    if scan_bytes == 0 || !matches!(config.execution_mode, ExecutionMode::Local) {
        return Ok(None);
    }
    let Some(budget) = goose_vector::ContainerMemory::current() else {
        return Ok(None);
    };
    if !materializes(plan) {
        return Ok(None);
    }
    let capacity = budget.limit().max(1);
    let input = usize::try_from(scan_bytes).unwrap_or(usize::MAX);
    let state = input.min(config.memory_limit_bytes.unwrap_or(capacity));
    let weight = input.saturating_mul(2).saturating_add(state).min(capacity);
    let admission =
        goose_ir::GlobalContext::current().extension_or_init(|_| LocalAdmission::default());
    admission
        .wait(capacity, weight, config.query_deadline, cancel)
        .map(Some)
}

impl LocalAdmission {
    fn wait(
        self: Arc<Self>,
        capacity: usize,
        weight: usize,
        deadline: goose_vector::QueryDeadline,
        cancel: Option<&AtomicBool>,
    ) -> exn::Result<Lease, ControlError> {
        let mut admitted = self.admitted.lock();
        loop {
            let remaining = deadline.remaining_ms();
            if cancel.is_some_and(|flag| flag.load(Ordering::Acquire)) || remaining == Some(0) {
                exn::bail!(ControlError::cancelled(
                    "Query cancelled while waiting for local memory"
                ));
            }
            if weight <= capacity - *admitted {
                *admitted += weight;
                break;
            }
            self.released.wait_for(
                &mut admitted,
                Duration::from_millis(remaining.unwrap_or(50).min(50)),
            );
        }
        drop(admitted);
        Ok(Lease {
            admission: self,
            weight,
        })
    }
}

#[cfg(test)]
mod tests {
    use goose_ir::AggFunc;

    use super::*;

    #[test]
    fn global_aggregate_admission_tracks_growing_state() {
        let input = LogicalPlan::EmptyRelation {
            schema: goose_ir::Schema::empty(),
            produce_one_row: false,
        };
        let aggregate = |func, distinct| LogicalPlan::Aggregate {
            input: Box::new(input.clone()),
            default_groups: Vec::new(),
            group_exprs: Vec::new(),
            aggr_exprs: vec![Expr::Aggregate {
                func,
                distinct,
                args: vec![],
                order_by: vec![],
                filter: None,
                data_type: goose_ir::DataType::Int64,
            }],
            schema: goose_ir::Schema::empty(),
        };
        assert!(!materializes(&aggregate(AggFunc::Sum, false)));
        assert!(materializes(&aggregate(AggFunc::Count, true)));
        for func in [
            AggFunc::Median,
            AggFunc::PercentileCont,
            AggFunc::StringAgg,
            AggFunc::ArrayAgg,
            AggFunc::Mode,
            AggFunc::PercentileDisc,
        ] {
            assert!(materializes(&aggregate(func, false)));
        }
        let set = LogicalPlan::SetOperation {
            inputs: vec![input],
            op: goose_ir::SetOp::Intersect,
            all: true,
            schema: goose_ir::Schema::empty(),
        };
        assert!(materializes(&set));
    }

    #[test]
    fn fitting_requests_share_capacity_and_waiters_can_cancel() {
        let admission = Arc::new(LocalAdmission::default());
        let a = admission
            .clone()
            .wait(100, 60, Default::default(), None)
            .unwrap();
        let b = admission
            .clone()
            .wait(100, 40, Default::default(), None)
            .unwrap();
        let cancel = AtomicBool::new(false);
        std::thread::scope(|scope| {
            let waiting = scope.spawn(|| {
                admission
                    .clone()
                    .wait(100, 30, Default::default(), Some(&cancel))
            });
            cancel.store(true, Ordering::Release);
            assert!(waiting.join().unwrap().is_err());
        });
        drop(a);
        let _c = admission
            .clone()
            .wait(100, 60, Default::default(), None)
            .unwrap();
        drop(b);
    }
}
