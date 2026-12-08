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

use asyncband::semaphore::OwnedSemaphorePermit;
use asyncband::semaphore::Semaphore;
use goose_ir::TenantTag;
pub use goose_vector::io_scheduler::WeightedIoLimiter;
pub use goose_vector::io_scheduler::WeightedIoPermit;
use parking_lot::Mutex;

pub(crate) enum ObjectIoPermit {
    Host(Option<HostTransfer>),
    Delegated { _slot: OwnedSemaphorePermit },
}

pub(crate) struct HostTransfer {
    _slot: OwnedSemaphorePermit,
    weighted: WeightedIoPermit<'static>,
    _read_limits: [Option<WeightedIoPermit<'static>>; 2],
}

impl ObjectIoPermit {
    pub(crate) fn transferred(&mut self, bytes: u64) {
        if let Self::Host(Some(permit)) = self {
            permit.weighted.set_service(Some(bytes));
        }
    }
}

// Opaque third-party stores may forward one already-admitted logical read to this backend.
// The first physical HTTP attempt takes ownership of that credit, so releasing its body
// also releases the real host slot. Subsequent attempts compete with other tenants.
pub(crate) struct AdmittedRead {
    queue: Arc<WeightedIoLimiter>,
    credit: Mutex<Option<HostTransfer>>,
    children: Arc<Semaphore>,
}
tokio::task_local! { static ADMITTED_READ: Arc<AdmittedRead>; }

pub(crate) fn inherited_read(queue: &WeightedIoLimiter) -> Option<Arc<AdmittedRead>> {
    ADMITTED_READ
        .try_with(|r| std::ptr::eq(r.queue.as_ref(), queue).then(|| r.clone()))
        .ok()
        .flatten()
}
pub(crate) fn owns_read_credit(queue: &WeightedIoLimiter) -> bool {
    inherited_read(queue).is_some_and(|r| r.credit.lock().is_some())
}

pub(crate) async fn scope_read<T>(
    permit: Option<&mut ObjectIoPermit>,
    queue: &Arc<WeightedIoLimiter>,
    read: impl std::future::Future<Output = T>,
) -> T {
    let Some(ObjectIoPermit::Host(parent)) = permit else {
        return read.await;
    };
    let state = Arc::new(AdmittedRead {
        queue: queue.clone(),
        credit: Mutex::new(parent.take()),
        children: Arc::new(Semaphore::new(1)),
    });
    let result = ADMITTED_READ.scope(state.clone(), read).await;
    *parent = state.credit.lock().take();
    result
}

pub(crate) async fn acquire_wire(
    limiter: &Arc<WeightedIoLimiter>,
    slots: &Arc<Semaphore>,
    tenant: &TenantTag,
    estimate: u64,
    inherited: Option<&AdmittedRead>,
    limits: &[Option<Arc<WeightedIoLimiter>>; 2],
) -> ObjectIoPermit {
    let mut read_permits = [None, None];
    if limits.iter().any(Option::is_some) {
        // Avoid holding a wrapper's pre-granted host credit while waiting on a query cap.
        if let Some(parent) = inherited {
            drop(parent.credit.lock().take());
        }
        for (permit, limit) in read_permits.iter_mut().zip(limits) {
            if let Some(limit) = limit {
                *permit = Some(limit.acquire_owned(tenant, estimate).await);
            }
        }
    }
    let credit = if let Some(read) = inherited {
        let _child = read.children.clone().acquire_owned(1).await;
        read.credit.lock().take()
    } else {
        None
    };
    let mut permit = match credit {
        Some(credit) => ObjectIoPermit::Host(Some(credit)),
        None => acquire_host(limiter, slots, tenant, estimate).await,
    };
    // Admission alone does not issue an attempt. The caller records service after
    // rechecking the retry window, query deadline and delegated credentials.
    if let ObjectIoPermit::Host(Some(transfer)) = &mut permit {
        transfer.weighted.set_service(None);
        transfer._read_limits = read_permits;
    }
    permit
}

async fn acquire_host(
    limiter: &Arc<WeightedIoLimiter>,
    slots: &Arc<Semaphore>,
    tenant: &TenantTag,
    estimate: u64,
) -> ObjectIoPermit {
    let mut weighted = limiter.acquire_owned(tenant, estimate).await;
    weighted.set_service(None);
    let slot = slots.clone().acquire_owned(1).await;
    weighted.set_service(Some(estimate));
    ObjectIoPermit::Host(Some(HostTransfer {
        weighted,
        _read_limits: [None, None],
        _slot: slot,
    }))
}

pub(crate) async fn acquire_transfer(
    limiter: &Arc<WeightedIoLimiter>,
    slots: &Arc<Semaphore>,
    tenant: &TenantTag,
    estimate: u64,
    deadline: goose_vector::QueryDeadline,
) -> exn::Result<ObjectIoPermit, crate::IoError> {
    crate::object_store::before_deadline(deadline, async {
        if let Some(read) = inherited_read(limiter) {
            let slot = read.children.clone().acquire_owned(1).await;
            if read.credit.lock().is_some() {
                return Ok(ObjectIoPermit::Delegated { _slot: slot });
            }
        }
        Ok(acquire_host(limiter, slots, tenant, estimate).await)
    })
    .await
}
#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::future::Future;
    use std::pin::Pin;
    use std::task::Context;
    use std::task::Poll;
    use std::task::Waker;

    use super::*;

    fn poll<F: Future>(f: Pin<&mut F>) -> Poll<F::Output> {
        f.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[tokio::test]
    async fn pregrants_share_capacity_before_the_next_completion() {
        let l = WeightedIoLimiter::new(4);
        let tags = [
            TenantTag::new("a", 100).unwrap(),
            TenantTag::new("b", 300).unwrap(),
        ];
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(l.acquire(&TenantTag::default(), 4096).await);
        }
        let mut queued = Vec::new();
        for tag in &tags {
            for _ in 0..8 {
                let mut wait = Box::pin(l.acquire(tag, 4096));
                assert!(poll(wait.as_mut()).is_pending());
                queued.push(wait);
            }
        }
        drop(held);
        let snap = l.snapshot();
        assert_eq!(
            snap.iter()
                .find(|r| r.tenant_id == "a")
                .unwrap()
                .active_refs,
            1
        );
        assert_eq!(
            snap.iter()
                .find(|r| r.tenant_id == "b")
                .unwrap()
                .active_refs,
            3
        );
        drop(queued);
        assert_eq!(l.available(), 4);
    }

    #[tokio::test]
    async fn cancelled_wait_and_unobserved_grant_forward_the_only_slot() {
        let limiter = WeightedIoLimiter::new(1);
        let tag = TenantTag::new("scan", 100).unwrap();
        let held = limiter.acquire(&tag, 8192).await;
        let mut waits: Vec<_> = (0..3)
            .map(|_| Box::pin(limiter.acquire(&tag, 200)))
            .collect();
        for f in &mut waits {
            assert!(poll(f.as_mut()).is_pending());
        }
        drop(waits.remove(1)); // still queued
        drop(held);
        drop(waits.remove(0)); // granted but not yet polled
        let Poll::Ready(last) = poll(waits[0].as_mut()) else {
            panic!("grant was lost")
        };
        drop(last);
        let s = &limiter.snapshot()[0];
        assert_eq!(
            (s.active_refs, s.total_cost, s.completed_ops),
            (0, 12288, 2)
        );
        assert_eq!(limiter.available(), 1);
    }

    #[tokio::test]
    async fn a_saturated_bucket_leaves_room_for_other_stores_and_queries() {
        let host = Arc::new(WeightedIoLimiter::new(3));
        let slots = Arc::new(Semaphore::new(3));
        let tag = TenantTag::default();
        let query = Some(Arc::new(WeightedIoLimiter::new(2)));
        let limited = [Some(Arc::new(WeightedIoLimiter::new(1))), query.clone()];
        let other_store = [None, query];
        let unrestricted = [None, None];
        let first = acquire_wire(&host, &slots, &tag, 64, None, &limited).await;
        let mut waiting = Box::pin(acquire_wire(&host, &slots, &tag, 64, None, &limited));
        assert!(poll(waiting.as_mut()).is_pending());
        let next = acquire_wire(&host, &slots, &tag, 64, None, &other_store).await;
        let independent = acquire_wire(&host, &slots, &tag, 64, None, &unrestricted).await;
        assert_eq!(host.available(), 0);
        drop(first);
        assert!(poll(waiting.as_mut()).is_ready());
        drop((next, independent));
        assert_eq!(host.available(), 3);
    }

    #[tokio::test]
    async fn third_read_waits_and_cancelled_waiter_returns_its_bucket_permit() {
        let host = Arc::new(WeightedIoLimiter::new(4));
        let slots = Arc::new(Semaphore::new(4));
        let tag = TenantTag::default();
        let query = Arc::new(WeightedIoLimiter::new(2));
        let bucket = Arc::new(WeightedIoLimiter::new(3));
        let limits = [Some(bucket.clone()), Some(query.clone())];
        let first = acquire_wire(&host, &slots, &tag, 1, None, &limits).await;
        let second = acquire_wire(&host, &slots, &tag, 1, None, &limits).await;
        let mut waiting = Box::pin(acquire_wire(&host, &slots, &tag, 1, None, &limits));
        assert!(poll(waiting.as_mut()).is_pending());
        assert_eq!(bucket.available(), 0);
        drop(waiting);
        assert_eq!(bucket.available(), 1);
        drop((first, second));
        assert_eq!(
            (query.available(), bucket.available(), host.available()),
            (2, 3, 4)
        );
    }

    #[tokio::test]
    async fn wire_admission_only_charges_attempts_that_were_issued() {
        let queue = Arc::new(WeightedIoLimiter::new(1));
        let slots = Arc::new(Semaphore::new(1));
        let tag = TenantTag::default();
        drop(acquire_wire(&queue, &slots, &tag, 8192, None, &[None, None]).await);
        let mut issued = acquire_wire(&queue, &slots, &tag, 8192, None, &[None, None]).await;
        issued.transferred(16384);
        drop(issued);
        let snapshot = &queue.snapshot()[0];
        assert_eq!((snapshot.total_cost, snapshot.completed_ops), (16384, 1));
        assert_eq!(queue.available(), 1);
    }

    #[tokio::test]
    async fn backlogged_range_requests_receive_proportional_service() {
        let l = WeightedIoLimiter::new(1);
        let a = TenantTag::new("a", 100).unwrap();
        let b = TenantTag::new("b", 300).unwrap();
        let held = l.acquire(&TenantTag::default(), 4096).await;
        let mut requests: Vec<_> = [&a, &b]
            .map(|tag| {
                (0..80)
                    .map(|_| Box::pin(l.acquire(tag, 12288)))
                    .collect::<VecDeque<_>>()
            })
            .into();
        for q in &mut requests {
            for f in q {
                assert!(poll(f.as_mut()).is_pending());
            }
        }
        drop(held);
        let mut granted = [0; 2];
        for _ in 0..80 {
            let (i, permit) = requests
                .iter_mut()
                .enumerate()
                .find_map(|(i, q)| match poll(q.front_mut()?.as_mut()) {
                    Poll::Ready(p) => Some((i, p)),
                    Poll::Pending => None,
                })
                .expect("work conserving");
            drop(requests[i].pop_front());
            granted[i] += 1;
            drop(permit);
        }
        assert_eq!(granted, [20, 60]);
    }
}
