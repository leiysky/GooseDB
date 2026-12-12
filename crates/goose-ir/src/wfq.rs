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

use std::collections::BTreeMap;

use crate::tenant::DEFAULT_TENANT_WEIGHT;
use crate::tenant::TenantTag;

pub const MAX_IDLE_TENANTS: usize = 1024;

pub fn cost_to_vdelta(cost: u64, weight: u32) -> u128 {
    u128::from(cost) * u128::from(DEFAULT_TENANT_WEIGHT) * 1024 / u128::from(weight.max(1))
}

#[derive(Clone, Debug)]
pub struct TenantWfqSnapshot {
    pub tenant_id: String,
    pub weight: u32,
    pub vruntime: u128,
    pub active_refs: usize,
    pub total_cost: u64,
    pub completed_ops: u64,
    pub effective_share_pct: f64,
}

#[derive(Default)]
struct Entry {
    weight: u32,
    vruntime: u128,
    active_refs: usize,
    total_cost: u64,
    completed_ops: u64,
    last_seq: u64,
}

/// Protected by its scheduler's queue lock so admission and accounting are atomic.
pub struct WfqClock {
    entries: BTreeMap<String, Entry>,
    sequence: u64,
    active: usize,
    burst: u64,
    min_vruntime: u128,
}

impl WfqClock {
    pub fn new(burst_credit_cost: u64) -> Self {
        Self {
            entries: BTreeMap::new(),
            sequence: 0,
            active: 0,
            burst: burst_credit_cost,
            min_vruntime: 0,
        }
    }

    pub fn activate(&mut self, tenant: &TenantTag) {
        let entry = if let Some(entry) = self.entries.get_mut(tenant.id()) {
            if entry.active_refs != 0 {
                entry.weight = tenant.weight();
                entry.active_refs += 1;
                return;
            }
            entry
        } else {
            self.entries.entry(tenant.id().to_owned()).or_default()
        };
        entry.weight = tenant.weight();
        entry.vruntime = entry.vruntime.max(
            self.min_vruntime
                .saturating_sub(cost_to_vdelta(self.burst, entry.weight)),
        );
        entry.active_refs = 1;
        // A returning tenant may already be ahead of the previous floor.
        // As the first runnable tenant it sets the floor for subsequent wakes.
        if self.active == 0 {
            self.min_vruntime = self.min_vruntime.max(entry.vruntime);
        }
        self.active += 1;
    }

    pub fn deactivate(&mut self, tenant: &TenantTag) {
        let Some(entry) = self.entries.get_mut(tenant.id()) else {
            return;
        };
        if entry.active_refs == 0 {
            return;
        }
        entry.active_refs -= 1;
        if entry.active_refs != 0 {
            return;
        }
        self.active -= 1;
        self.sequence = self.sequence.saturating_add(1);
        entry.last_seq = self.sequence;
        self.advance_min_vruntime();
        if self.entries.len() - self.active > MAX_IDLE_TENANTS {
            let oldest = self
                .entries
                .iter()
                .filter(|(_, e)| e.active_refs == 0)
                .min_by_key(|(_, e)| e.last_seq)
                .map(|(id, _)| id.clone());
            if let Some(id) = oldest {
                self.entries.remove(&id);
            }
        }
    }

    pub fn charge(&mut self, tenant: &TenantTag, cost: u64) {
        let Some(entry) = self.entries.get_mut(tenant.id()) else {
            return;
        };
        entry.vruntime = entry
            .vruntime
            .saturating_add(cost_to_vdelta(cost, entry.weight));
        entry.total_cost = entry.total_cost.saturating_add(cost);
        entry.completed_ops = entry.completed_ops.saturating_add(1);
        if self.active == 1 && entry.active_refs != 0 {
            self.min_vruntime = self.min_vruntime.max(entry.vruntime);
        } else {
            self.advance_min_vruntime();
        }
    }

    fn advance_min_vruntime(&mut self) {
        if self.active == 0 {
            return;
        }
        if let Some(min) = self
            .entries
            .values()
            .filter(|e| e.active_refs != 0)
            .map(|e| e.vruntime)
            .min()
        {
            self.min_vruntime = self.min_vruntime.max(min);
        }
    }

    pub fn vruntime(&self, id: &str) -> u128 {
        self.entries.get(id).map_or(0, |e| e.vruntime)
    }
    pub fn weight(&self, id: &str) -> u32 {
        self.entries
            .get(id)
            .map_or(DEFAULT_TENANT_WEIGHT, |e| e.weight)
    }
    pub fn active_tenants(&self) -> usize {
        self.active
    }
    pub fn snapshot(&self) -> Vec<TenantWfqSnapshot> {
        let total: u64 = self
            .entries
            .values()
            .filter(|e| e.active_refs > 0)
            .map(|e| u64::from(e.weight))
            .sum();
        self.entries
            .iter()
            .map(|(id, e)| TenantWfqSnapshot {
                tenant_id: id.clone(),
                weight: e.weight,
                vruntime: e.vruntime,
                active_refs: e.active_refs,
                total_cost: e.total_cost,
                completed_ops: e.completed_ops,
                effective_share_pct: if e.active_refs == 0 || total == 0 {
                    0.0
                } else {
                    f64::from(e.weight) * 100.0 / total as f64
                },
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn first_returning_tenant_sets_the_floor_before_any_new_charge() {
        let a = TenantTag::new("served", 100).unwrap();
        let b = TenantTag::new("waiting", 100).unwrap();
        let mut c = WfqClock::new(5);
        c.activate(&b);
        c.activate(&a);
        c.charge(&a, 1_000);
        c.deactivate(&a);
        c.deactivate(&b);
        c.activate(&a);
        c.activate(&b);
        assert_eq!(c.vruntime(b.id()), cost_to_vdelta(995, 100));
    }

    #[test]
    fn watermark_survives_an_idle_pool_and_concurrent_wakeups() {
        let mut clock = WfqClock::new(5);
        let first = TenantTag::new("first", 100).unwrap();
        clock.activate(&first);
        clock.charge(&first, 10_000);
        clock.deactivate(&first);
        for i in 0..20 {
            let fresh = TenantTag::new(format!("fresh{i}"), 100).unwrap();
            clock.activate(&fresh);
            assert_eq!(clock.vruntime(fresh.id()), cost_to_vdelta(9_995, 100));
        }
        clock.activate(&first);
        assert_eq!(clock.vruntime(first.id()), cost_to_vdelta(10_000, 100));
    }

    #[test]
    fn weighted_service_is_invariant_to_connections() {
        for weights in [vec![100, 300], vec![100, 300, 100]] {
            let tags: Vec<_> = weights
                .iter()
                .enumerate()
                .map(|(i, w)| TenantTag::new(format!("t{i}"), *w).unwrap())
                .collect();
            let mut clock = WfqClock::new(0);
            for t in &tags {
                clock.activate(t);
            }
            for _ in 1..10 {
                clock.activate(&tags[0]);
            }
            for _ in 0..weights.iter().sum::<u32>() {
                let next = tags.iter().min_by_key(|t| clock.vruntime(t.id())).unwrap();
                clock.charge(next, 3);
            }
            for (s, w) in clock.snapshot().iter().zip(weights) {
                assert_eq!(s.completed_ops, u64::from(w));
            }
            assert_eq!(clock.snapshot()[0].active_refs, 10);
        }
    }

    #[test]
    fn wakes_clamp_lag_and_live_weights_preserve_accumulated_service() {
        let mut c = WfqClock::new(5);
        let old = TenantTag::new("first", 100).unwrap();
        let running = TenantTag::new("running", 100).unwrap();
        c.activate(&old);
        c.deactivate(&old);
        c.activate(&running);
        c.charge(&running, 1000);
        c.activate(&old);
        assert_eq!(c.vruntime("first"), cost_to_vdelta(995, 100));
        c.activate(&TenantTag::new("first", 300).unwrap());
        assert_eq!(c.vruntime("first"), cost_to_vdelta(995, 100));
        c.charge(&old, 3);
        assert_eq!(c.vruntime("first"), cost_to_vdelta(996, 100));
        for i in 0..=MAX_IDLE_TENANTS {
            let t = TenantTag::new(format!("idle{i}"), 1).unwrap();
            c.activate(&t);
            c.deactivate(&t);
        }
        let snapshot = c.snapshot();
        assert_eq!(snapshot.len(), MAX_IDLE_TENANTS + 2);
        assert!(!snapshot.iter().any(|s| s.tenant_id == "idle0"));
        assert_eq!(c.active_tenants(), 2);
    }
}
