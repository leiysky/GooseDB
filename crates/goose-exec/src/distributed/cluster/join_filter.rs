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

//! Propagates committed exchange keys through passthrough scan columns.
use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_vector::TableSource;

use crate::distributed::protocol::KeyRange;
use crate::planner::PhysicalPlan;
use crate::planner::properties::LineageUse;
use crate::planner::properties::join_exprs_are_infallible;
use crate::planner::properties::probe_columns;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FilterKind {
    Equality,
    RangeBound(BinaryOp),
}

pub(super) fn all_slots(
    probe: &PhysicalPlan,
    build: &PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
) -> Vec<(usize, usize)> {
    if !on
        .iter()
        .all(|(l, r)| l.is_infallible() && r.is_infallible())
    {
        return Vec::new();
    }
    let (left, right) = (probe.schema(), build.schema());
    goose_ir::properties::equal_key_slots(on, null_safe, &left, &right)
        .filter(|&(l, _)| matches!(left.field(l).data_type, DataType::Int32 | DataType::Int64))
        .collect()
}

fn unwrap_bound_col<'a>(e: &Expr, schema: &'a goose_ir::Schema) -> Option<(usize, &'a DataType)> {
    fn unwrap_col(expr: &Expr, schema: &goose_ir::Schema) -> Option<usize> {
        match expr {
            Expr::Alias { expr, .. } => unwrap_col(expr, schema),
            Expr::Cast { expr, data_type } => {
                let source = expr.data_type(schema).ok()?;
                if source.is_integer()
                    && data_type.is_integer()
                    && source.is_signed_integer() == data_type.is_signed_integer()
                    && source.nominal_byte_width() <= data_type.nominal_byte_width()
                {
                    unwrap_col(expr, schema)
                } else {
                    None
                }
            }
            _ => goose_ir::properties::direct_slot(expr, schema),
        }
    }
    let idx = unwrap_col(e, schema)?;
    let ty = &schema.field(idx).data_type;
    matches!(
        ty,
        DataType::Int32 | DataType::Int64 | DataType::Date32 | DataType::TimestampMicros
    )
    .then_some((idx, ty))
}

fn compatible_bound_types(left_ty: &DataType, right_ty: &DataType) -> bool {
    matches!(
        (left_ty, right_ty),
        (
            DataType::Int32 | DataType::Int64,
            DataType::Int32 | DataType::Int64
        ) | (DataType::Date32, DataType::Date32)
            | (DataType::TimestampMicros, DataType::TimestampMicros)
    )
}

/// Extracts top-level conjunctive residual inequalities `left_col <op> right_col`
/// (`Lt`, `LtEq`, `Gt`, `GtEq`) over integer/date/timestamp columns when all join
/// predicates are proven infallible.
pub(super) fn residual_bounds(
    left: &PhysicalPlan,
    right: &PhysicalPlan,
    on: &[(Expr, Expr)],
    filter: Option<&Expr>,
) -> Vec<(usize, usize, BinaryOp)> {
    let Some(filter) = filter else {
        return Vec::new();
    };
    let (ls, rs) = (left.schema(), right.schema());
    if !join_exprs_are_infallible(on, Some(filter), &ls, &rs) {
        return Vec::new();
    }
    let combined = ls.merge(&rs);
    let left_len = ls.len();
    fn collect(
        expr: &Expr,
        combined: &goose_ir::Schema,
        left_len: usize,
        out: &mut Vec<(usize, usize, BinaryOp)>,
    ) {
        match expr {
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } => {
                collect(left, combined, left_len, out);
                collect(right, combined, left_len, out);
            }
            Expr::BinaryExpr {
                left,
                op: op @ (BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq),
                right,
                ..
            } => {
                let (Some((a_idx, a_ty)), Some((b_idx, b_ty))) = (
                    unwrap_bound_col(left, combined),
                    unwrap_bound_col(right, combined),
                ) else {
                    return;
                };
                if !compatible_bound_types(a_ty, b_ty) {
                    return;
                }
                match (a_idx < left_len, b_idx < left_len) {
                    (true, false) => out.push((a_idx, b_idx - left_len, *op)),
                    (false, true) => out.push((
                        b_idx,
                        a_idx - left_len,
                        op.flip_comparison().expect("inequality"),
                    )),
                    _ => {}
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    collect(filter, &combined, left_len, &mut out);
    out
}

/// Price a second join after a committed domain has reduced its scan. A wide
/// Bloom may admit extra keys: use its bit occupancy as a conservative floor
/// on the fraction of rows priced. No execution decision treats this as exact.
pub(super) fn committed_scan_rows(
    producer: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<f64> {
    let PhysicalPlan::Exchange { input, .. } = producer else {
        return None;
    };
    let PhysicalPlan::Scan { spec } = input.as_ref() else {
        return None;
    };
    filtered_scan_rows(spec, catalog)
}

pub(super) fn applied_scan_rows<'a>(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    mut domains: impl Iterator<Item = &'a ScanDomain>,
) -> Option<f64> {
    let membership = filtered_scan_rows(spec, catalog);
    let Some(first) = domains.next() else {
        return membership;
    };
    if first.mask == 0 || domains.any(|d| d.mask == 0) {
        return Some(0.);
    }
    // A narrow committed range is represented only by scan predicates.
    crate::planner::cardinality::estimated_scan_rows(spec, catalog)
        .into_iter()
        .chain(membership)
        .reduce(f64::min)
}

/// Rows passing the most selective scan membership.
fn filtered_scan_rows(
    spec: &TableScanSpec,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<f64> {
    let source = catalog.get(&spec.table_name)?;
    let rows = source
        .estimated_row_count()
        .map(goose_ir::stats::Estimate::costing_value)? as f64;
    spec.key_sets
        .iter()
        .filter_map(|set| {
            let domain = source
                .estimated_distinct_count(&spec.schema.fields.get(set.slot)?.name)?
                .max(1);
            let occupied: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
            let bits = set.words.len().checked_mul(64)? as u64;
            let mut fraction = occupied as f64 / domain as f64;
            if set.is_bloom || set.max.abs_diff(set.base) >= bits {
                fraction = fraction.max(occupied as f64 / bits.max(1) as f64);
            }
            Some(rows * fraction.min(1.))
        })
        .reduce(f64::min)
}

/// A completed exchange can prune a grouped peer before its partial aggregate.
pub(super) fn grouped_target(
    left: &mut PhysicalPlan,
    right: &mut PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<super::stage_join::JoinEdge> {
    let (ls, rs) = (left.schema(), right.schema());
    if !on
        .iter()
        .all(|(l, r)| l.is_infallible() && r.is_infallible())
    {
        return None;
    }
    let (target, columns) = crate::planner::filter_lineage::partial_group_targets(right, catalog)?;
    let source = catalog.get(&target.table_name)?;
    for (l, r) in goose_ir::properties::equal_key_slots(on, null_safe, &ls, &rs) {
        let Some(Some(column)) = columns.get(r).copied() else {
            continue;
        };
        if !matches!(
            target.schema.field(column).data_type,
            DataType::Int32 | DataType::Int64
        ) {
            continue;
        }
        let Some(domain) = source
            .estimated_distinct_count(&target.schema.field(column).name)
            .or_else(|| {
                source
                    .estimated_row_count()
                    .map(goose_ir::stats::Estimate::costing_value)
            })
        else {
            continue;
        };
        let selective = |rows| crate::planner::build_side::selective(rows, domain as f64);
        let semi = semi_key_build(left, l);
        let observed = matches!(semi, Some(PhysicalPlan::Exchange { partitioning: Partitioning::Broadcast, input }) if crate::planner::cardinality::plan_has_filter_or_reduction(input));
        if observed
            || semi
                .and_then(|input| {
                    crate::planner::cardinality::estimated_filter_rows(input, catalog)
                })
                .is_some_and(selective)
            || probe_columns(left, l, true, false, catalog)
                .iter()
                .any(|(spec, _)| {
                    !spec.filters.is_empty()
                        && crate::planner::cardinality::estimated_scan_rows(spec, catalog)
                            .is_some_and(selective)
                })
        {
            let slot = u32::try_from(l).ok()?;
            let mut edge = super::stage_join::JoinEdge::new(
                true,
                vec![super::stage_join::FilterKeySpec {
                    slot,
                    want_membership: true,
                }],
                vec![super::stage_join::ScanTarget {
                    scan_id: super::stage_join::scan_id(target),
                    column,
                    producer_slot: slot,
                    kind: FilterKind::Equality,
                }],
                false,
                true,
            );
            if observed {
                // The semi-join already needs the filtered broadcast. Its committed
                // row count bounds the distinct matching keys without guessing the
                // selectivity of the build predicate.
                edge.observed_limit =
                    Some(domain as f64 / crate::planner::build_side::FILTER_RATIO as f64);
            }
            return Some(edge);
        }
    }
    None
}

// A semi-join can emit only matching keys of its build. This prices a
// dependency; only the completed producer's actual output is published.
fn semi_key_build(plan: &PhysicalPlan, slot: usize) -> Option<&PhysicalPlan> {
    let PhysicalPlan::Exchange { input, .. } = plan else {
        return None;
    };
    let PhysicalPlan::HashJoin {
        join_type: goose_ir::JoinType::LeftSemi,
        left,
        right,
        on,
        null_equals_null,
        output_projection,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    let (ls, rs) = (left.schema(), right.schema());
    let (slot, _) =
        crate::planner::properties::join_input_slots(slot, ls.len(), output_projection.as_ref());
    let slot = slot?;
    if !goose_ir::properties::equal_key_slots(on, null_equals_null, &ls, &rs)
        .any(|(i, _)| i == slot)
    {
        return None;
    }
    Some(right)
}

/// Only earlier probe-side exchanges need a broadcast producer's committed key
/// summary. A scan in the same stage already gets the worker's local filter.
pub(super) fn broadcast_targets(
    left: &mut PhysicalPlan,
    right: &PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
    filter: Option<&Expr>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Option<(
    Vec<super::stage_join::FilterKeySpec>,
    Vec<super::stage_join::ScanTarget>,
)> {
    if !crate::planner::cardinality::plan_has_filter_or_reduction(right) {
        return None;
    }
    let eq_slots = all_slots(left, right, on, null_safe);
    let bounds = residual_bounds(left, right, on, filter);
    if eq_slots.is_empty() && bounds.is_empty() {
        return None;
    }
    let rows = crate::planner::cardinality::estimated_filter_rows(right, catalog)?;
    let mut keys = Vec::new();
    let mut targets = Vec::new();
    for (l, r) in eq_slots {
        let Ok(prod) = u32::try_from(r) else {
            continue;
        };
        let build_rows = crate::planner::cardinality::published_probe_keys(right, r, catalog)
            .map_or(rows, |k| k.min(rows));
        let mut found = probe_columns(left, l, true, true, catalog);
        retain_selective_targets(&mut found, build_rows, catalog);
        if !found.is_empty() && super::stage_join::register_filter_key(&mut keys, prod, true) {
            for (spec, column) in found {
                targets.push(super::stage_join::ScanTarget {
                    scan_id: super::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::Equality,
                });
            }
        }
    }
    for (l, r, op) in bounds {
        let Ok(prod) = u32::try_from(r) else {
            continue;
        };
        let found = probe_columns(left, l, true, true, catalog);
        if !found.is_empty() && super::stage_join::register_filter_key(&mut keys, prod, false) {
            for (spec, column) in found {
                targets.push(super::stage_join::ScanTarget {
                    scan_id: super::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::RangeBound(op),
                });
            }
        }
    }
    (!targets.is_empty()).then_some((keys, targets))
}

/// A statically broadcast build can contain expensive earlier shuffles. Price
/// their reachable scans before adding a stage for a much smaller probe.
pub(super) fn reversed_broadcast_targets(
    probe: &PhysicalPlan,
    build: &mut PhysicalPlan,
    on: &[(Expr, Expr)],
    null_safe: &[bool],
    filter: Option<&Expr>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    min_shuffle_bytes: u64,
) -> Option<(
    u32,
    Vec<super::stage_join::FilterKeySpec>,
    Vec<super::stage_join::ScanTarget>,
)> {
    if !crate::planner::properties::ProbeScope::Sharded.safe(probe)
        || !crate::planner::cardinality::plan_has_filter_or_reduction(probe)
    {
        return None;
    }
    let eq_slots = all_slots(probe, build, on, null_safe);
    let &(primary_l, _) = eq_slots.first()?;
    let primary_slot = u32::try_from(primary_l).ok()?;
    let bounds = residual_bounds(probe, build, on, filter);
    let probe_rows = crate::planner::cardinality::estimated_filter_rows(probe, catalog)?;
    let probe_bytes = probe_rows * probe.schema().nominal_row_bytes() as f64;
    let PhysicalPlan::Exchange {
        input,
        partitioning: Partitioning::Broadcast,
    } = build
    else {
        return None;
    };
    let mut keys = Vec::new();
    let mut targets = Vec::new();
    for (l, r) in eq_slots {
        let Ok(prod) = u32::try_from(l) else {
            continue;
        };
        let mut found = probe_columns(input, r, true, true, catalog);
        found.retain(|(spec, slot)| {
            let Some(source) = catalog.get(&spec.table_name) else {
                return false;
            };
            let Some(rows) = crate::planner::cardinality::estimated_scan_rows(spec, catalog) else {
                return false;
            };
            let domain = source
                .estimated_distinct_count(&spec.schema.field(*slot).name)
                .map_or(rows, |ndv| ndv as f64);
            let shuffle_bytes = rows * spec.projected_schema().nominal_row_bytes() as f64;
            probe_rows * 2. < domain
                && crate::planner::build_side::selective(probe_bytes, shuffle_bytes)
                && shuffle_bytes >= min_shuffle_bytes as f64
        });
        if !found.is_empty() && super::stage_join::register_filter_key(&mut keys, prod, true) {
            for (spec, column) in found {
                targets.push(super::stage_join::ScanTarget {
                    scan_id: super::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::Equality,
                });
            }
        }
    }
    if targets.is_empty() {
        return None;
    }
    for (l, r, op) in bounds {
        let Ok(prod) = u32::try_from(l) else {
            continue;
        };
        let flipped = op.flip_comparison().expect("inequality");
        let found = probe_columns(input, r, true, true, catalog);
        if !found.is_empty() && super::stage_join::register_filter_key(&mut keys, prod, false) {
            for (spec, column) in found {
                targets.push(super::stage_join::ScanTarget {
                    scan_id: super::stage_join::scan_id(spec),
                    column,
                    producer_slot: prod,
                    kind: FilterKind::RangeBound(flipped),
                });
            }
        }
    }
    Some((primary_slot, keys, targets))
}

/// When the producer is unfiltered, its row count compared with the scan key
/// domain estimates whether collecting membership can discard many probe rows.
pub(super) fn retain_selective_targets(
    targets: &mut Vec<(&mut TableScanSpec, usize)>,
    build_rows: f64,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) {
    targets.retain(|(spec, slot)| {
        catalog
            .get(&spec.table_name)
            .and_then(|s| {
                s.estimated_distinct_count(&spec.schema.field(*slot).name)
                    .or_else(|| {
                        s.estimated_row_count()
                            .map(goose_ir::stats::Estimate::costing_value)
                    })
            })
            .is_some_and(|domain| crate::planner::build_side::selective(build_rows, domain as f64))
    });
}

/// The input which supplied the published values bounds their distinct count,
/// even when joining a few probe rows produces many matching build keys.
pub(super) fn key_source_exchange(plan: &PhysicalPlan, slot: usize) -> Option<u64> {
    let (source, _) =
        crate::planner::properties::filter_origin(plan, slot, LineageUse::ExchangeSource)?;
    match source {
        PhysicalPlan::ExchangeSource { exchange_id, .. } => Some(*exchange_id),
        _ => None,
    }
}

pub(super) struct ScanDomain {
    min: i64,
    max: i64,
    mask: u64,
    set: Option<goose_ir::ScanKeySet>,
}

impl From<KeyRange> for ScanDomain {
    fn from(key: KeyRange) -> Self {
        Self {
            min: key.min,
            max: key.max,
            mask: key.mask,
            set: key.into_scan_set(0),
        }
    }
}

/// Bloom probes per key (`BloomFilter::insert_block_hash`).
const BLOOM_PROBES: f64 = 3.0;
/// A Bloom holding at least this fraction of the target column's distinct values
/// rejects too few rows to pay for its per-row probe.
const USELESS_BLOOM_KEY_FRACTION: f64 = 0.85;

/// Estimated fraction of target rows a membership passes, and whether it is worth
/// probing. `target_ndv` is the distinct count of the scanned column, when known.
fn pass_rate(set: &goose_ir::ScanKeySet, target_ndv: Option<u64>) -> (f64, bool) {
    let ones: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
    let bits = (set.words.len() as u64).saturating_mul(64).max(1);
    let span = set.max.abs_diff(set.base).saturating_add(1);
    if !(set.is_bloom || span > bits) {
        return (ones as f64 / span.min(bits) as f64, true);
    }
    let p = ones as f64 / bits as f64;
    let false_positive = p.powi(3);
    let Some(ndv) = target_ndv.filter(|&n| n > 0) else {
        // Without target statistics, keep the conservative density bound.
        return (false_positive, p <= 0.75);
    };
    // Expected fill after n distinct inserts is 1 - exp(-k n / m); invert it.
    let keys = -(bits as f64 / BLOOM_PROBES) * (1.0 - p).max(1e-9).ln();
    let ndv = ndv as f64;
    if p > 0.75 {
        // A dense filter is worth probing only if the domain is selective.
        // True members always pass. Only non-members pay the false-positive rate.
        let hit = (keys / ndv).min(1.0);
        let pass = hit + (1.0 - hit) * false_positive;
        return (pass, pass <= 0.75);
    }
    (
        (keys / ndv).min(1.0).max(false_positive),
        keys < USELESS_BLOOM_KEY_FRACTION * ndv,
    )
}

impl ScanDomain {
    pub(super) fn attach_kind(
        &self,
        spec: &mut TableScanSpec,
        slot: usize,
        kind: FilterKind,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) {
        match kind {
            FilterKind::Equality => self.attach(spec, slot, catalog),
            FilterKind::RangeBound(op) => {
                apply_range_bound(spec, slot, op, self.min, self.max, self.mask);
            }
        }
    }

    /// Every published range remains conjunctive. A scan keeps at most one
    /// membership per column, the most selective on a collision, and the most
    /// selective ones within the exchange key and word limits.
    pub(super) fn attach(
        &self,
        spec: &mut TableScanSpec,
        slot: usize,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) {
        apply(spec, slot, self.min, self.max, self.mask);
        let Some(set) = &self.set else {
            return;
        };
        let source = catalog.get(&spec.table_name);
        let rate = |set: &goose_ir::ScanKeySet| {
            let ndv = source.and_then(|source| {
                source.estimated_distinct_count(&spec.schema.field(set.slot).name)
            });
            pass_rate(set, ndv)
        };
        let mut mapped = set.clone();
        mapped.slot = slot;
        let (new_rate, useful) = rate(&mapped);
        if !useful {
            return;
        }
        let mut sets = std::mem::take(&mut spec.key_sets);
        match sets.iter_mut().find(|old| old.slot == slot) {
            Some(old) if rate(old).0 <= new_rate => {}
            Some(old) => *old = mapped,
            None => sets.push(mapped),
        }
        let words =
            |sets: &[goose_ir::ScanKeySet]| -> usize { sets.iter().map(|s| s.words.len()).sum() };
        while sets.len() > KeyRange::MAX_FILTER_KEYS || words(&sets) > KeyRange::MAX_WORDS {
            let worst = (0..sets.len())
                .max_by(|&a, &b| rate(&sets[a]).0.total_cmp(&rate(&sets[b]).0))
                .expect("over a limit implies a membership");
            sets.swap_remove(worst);
        }
        spec.key_sets = sets;
    }
}

fn apply(spec: &mut TableScanSpec, slot: usize, min: i64, max: i64, mask: u64) {
    let field = spec.schema.field(slot);
    let column = col_ref(field);
    let val = |n| {
        lit(if field.data_type == DataType::Int32 {
            ScalarValue::Int32(n as i32)
        } else {
            ScalarValue::Int64(n)
        })
    };
    // In a wide range, distinct integers can share a mask bit. Use it only to reject
    // absent residues. Keep the range separate so file readers can prune row groups.
    if max.abs_diff(min) >= 64 && (1..=8).contains(&mask.count_ones()) {
        spec.filters.push(Expr::InList {
            expr: Box::new(binary(column.clone(), BinaryOp::BitAnd, val(63))),
            list: (0..64).filter(|n| mask & (1 << n) != 0).map(val).collect(),
            negated: false,
        });
    }
    let predicate = if mask == 0 {
        lit(false)
    } else if min == max {
        binary(column, BinaryOp::Eq, val(min))
    } else if max.abs_diff(min) < 64 && u64::from(mask.count_ones()) <= max.abs_diff(min) / 2 {
        Expr::InList {
            expr: Box::new(column),
            list: (min..=max)
                .filter(|n| mask & (1 << (*n as u64 & 63)) != 0)
                .map(val)
                .collect(),
            negated: false,
        }
    } else {
        binary(
            binary(column.clone(), BinaryOp::GtEq, val(min)),
            BinaryOp::And,
            binary(column, BinaryOp::LtEq, val(max)),
        )
    };
    spec.filters.push(predicate);
}

fn apply_range_bound(
    spec: &mut TableScanSpec,
    slot: usize,
    op: BinaryOp,
    min: i64,
    max: i64,
    mask: u64,
) {
    if mask == 0 {
        spec.filters.push(lit(false));
        return;
    }
    let field = spec.schema.field(slot);
    let (dom_min, dom_max) = match field.data_type {
        DataType::Int32 | DataType::Date32 => (i32::MIN as i128, i32::MAX as i128),
        DataType::Int64 | DataType::TimestampMicros => (i64::MIN as i128, i64::MAX as i128),
        _ => return,
    };
    let (lo_128, hi_128) = match op {
        BinaryOp::Lt => (dom_min, (max as i128) - 1),
        BinaryOp::LtEq => (dom_min, max as i128),
        BinaryOp::Gt => ((min as i128) + 1, dom_max),
        BinaryOp::GtEq => (min as i128, dom_max),
        _ => return,
    };
    let lo = lo_128.max(dom_min);
    let hi = hi_128.min(dom_max);
    if lo > hi {
        spec.filters.push(lit(false));
        return;
    }
    if lo == dom_min && hi == dom_max {
        return;
    }
    let column = col_ref(field);
    let val = |n: i64| {
        lit(match field.data_type {
            DataType::Int32 => ScalarValue::Int32(n as i32),
            DataType::Int64 => ScalarValue::Int64(n),
            DataType::Date32 => ScalarValue::Date32(n as i32),
            DataType::TimestampMicros => ScalarValue::TimestampMicros(n),
            _ => unreachable!(),
        })
    };
    let predicate = match op {
        BinaryOp::Lt | BinaryOp::LtEq => binary(column, BinaryOp::LtEq, val(hi as i64)),
        BinaryOp::Gt | BinaryOp::GtEq => binary(column, BinaryOp::GtEq, val(lo as i64)),
        _ => return,
    };
    spec.filters.push(predicate);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grouped_filter_uses_secondary_semijoin_key_only_through_safe_measures() {
        use PhysicalPlan as P;
        use goose_ir::Field;
        use goose_ir::Schema;
        use goose_ir::col;
        use goose_vector::MemoryTableSource;
        use goose_vector::RowVector;
        use goose_vector::Vector;
        let ints = |names: &[&str]| {
            Schema::new(
                names
                    .iter()
                    .map(|name| Field::new(*name, DataType::Int64, false))
                    .collect(),
            )
        };
        let raw = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("m", DataType::Decimal(8, 2), false),
        ]);
        let cols = [
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
            ScalarValue::Decimal128(3, 8, 2),
        ]
        .map(|v| Arc::new(Vector::new_constant(v, 128)))
        .to_vec();
        let batch = RowVector::new(Arc::new(raw.clone()), cols).unwrap();
        let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
            "fact".to_owned(),
            Arc::new(MemoryTableSource::new("fact", raw.clone(), vec![batch]))
                as Arc<dyn TableSource>,
        )]);
        let exchange = |input: P| P::Exchange {
            input: Box::new(input),
            partitioning: Partitioning::Hash(vec![col("b")], 2),
        };
        let values = |names: &[&str]| {
            Box::new(P::Values {
                schema: ints(names),
                rows: vec![vec![ScalarValue::Int64(1); names.len()]],
            })
        };
        let mut left = exchange(P::HashJoin {
            build_side: Default::default(),
            left: values(&["u", "v"]),
            right: values(&["id"]),
            join_type: goose_ir::JoinType::LeftSemi,
            on: vec![(col("v"), col("id"))],
            null_equals_null: vec![],
            filter: None,
            schema: ints(&["u", "v"]),
            output_projection: None,
        });
        let agg = goose_ir::sum(col_ref(raw.field(2)));
        let schema = Schema::new(vec![
            raw.field(0).clone(),
            raw.field(1).clone(),
            Field::new("total", agg.data_type(&raw).unwrap(), true),
        ]);
        let group = |input: P, mode| P::HashAgg {
            default_key_positions: vec![],
            default_groups: vec![],
            input: Box::new(input),
            group_exprs: vec![col("a"), col("b")],
            aggr_exprs: vec![agg.clone()],
            mode,
            schema: schema.clone(),
        };
        let partial = group(
            P::Scan {
                spec: TableScanSpec::new("fact", raw.clone()),
            },
            crate::HashAggMode::Partial,
        );
        let final_group = group(exchange(partial), crate::HashAggMode::Final);
        let projected = |precision| P::Project {
            input: Box::new(final_group.clone()),
            exprs: vec![
                col("a"),
                col("b"),
                Expr::BinaryExpr {
                    left: Box::new(col_ref(schema.field(2))),
                    op: BinaryOp::Mul,
                    right: Box::new(lit(ScalarValue::Decimal128(2, 1, 0))),
                    data_type: DataType::Decimal(precision, 2),
                },
            ],
            schema: Schema::new(vec![
                raw.field(0).clone(),
                raw.field(1).clone(),
                Field::new("doubled", DataType::Decimal(precision, 2), true),
            ]),
        };
        let keys = [(col("u"), col("a")), (col("v"), col("b"))];
        let mut safe = projected(20);
        let target = probe_columns(&mut safe, 1, true, true, &catalog);
        assert_eq!(target.len(), 1);
        assert_eq!((&*target[0].0.table_name, target[0].1), ("fact", 1));
        assert!(probe_columns(&mut safe, 2, true, true, &catalog).is_empty());
        assert!(probe_columns(&mut projected(4), 1, true, true, &catalog).is_empty());
        let selected = grouped_target(&mut left, &mut safe, &keys, &[], &catalog).unwrap();
        assert_eq!((selected.keys[0].slot, selected.targets[0].column), (1, 1));
        assert!(selected.observed_limit.is_none());
        let PhysicalPlan::Exchange { input, .. } = &mut left else {
            unreachable!()
        };
        let PhysicalPlan::HashJoin { right, .. } = input.as_mut() else {
            unreachable!()
        };
        let mut spec = TableScanSpec::new("dim", ints(&["id"]));
        spec.filters
            .push(binary(col("id"), BinaryOp::Gt, lit(ScalarValue::Int64(0))));
        **right = PhysicalPlan::Exchange {
            partitioning: Partitioning::Broadcast,
            input: Box::new(PhysicalPlan::Scan { spec }),
        };
        let observed = grouped_target(&mut left, &mut safe, &keys, &[], &catalog).unwrap();
        assert_eq!(observed.observed_limit, Some(16.));
        assert_eq!(observed.keys[0].slot, 1);
        assert!(grouped_target(&mut left, &mut safe, &keys, &[false, true], &catalog).is_none());
        assert!(grouped_target(&mut left, &mut projected(4), &keys, &[], &catalog).is_none());
    }

    #[test]
    fn membership_follows_projected_build_keys_to_their_completed_source() {
        use goose_ir::Field;
        use goose_ir::JoinType;
        use goose_ir::Schema;
        use goose_ir::col;
        use goose_ir::lit;
        let schema = |names: &[&str]| {
            Schema::new(
                names
                    .iter()
                    .map(|name| Field::new(*name, DataType::Int64, false))
                    .collect(),
            )
        };
        let source = |id, names: &[&str]| {
            Box::new(PhysicalPlan::ExchangeSource {
                exchange_id: id,
                schema: schema(names),
                estimated_base_rows: None,
                has_filter_or_reduction: false,
            })
        };
        let join = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: source(10, &["probe_join", "probe_key"]),
            right: source(20, &["build_key", "build_join"]),
            join_type: JoinType::Inner,
            on: vec![(col("probe_join"), col("build_join"))],
            null_equals_null: vec![],
            filter: None,
            output_projection: Some((vec![1], vec![0])),
            schema: schema(&["probe_key", "build_key"]),
        };
        let projected = PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(join),
                predicate: lit(true),
            }),
            exprs: vec![
                col("build_key").alias("published"),
                col("probe_key"),
                lit(42i64),
            ],
            schema: schema(&["published", "probe_key", "computed"]),
        };
        assert_eq!(key_source_exchange(&projected, 0), Some(20));
        assert_eq!(key_source_exchange(&projected, 1), Some(10));
        assert_eq!(key_source_exchange(&projected, 2), None);
        let grouped = PhysicalPlan::HashAgg {
            input: source(30, &["raw"]),
            group_exprs: vec![col("raw")],
            aggr_exprs: vec![goose_ir::count(col("raw"))],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: crate::HashAggMode::Final,
            schema: schema(&["group", "count"]),
        };
        let ordered = PhysicalPlan::Sort {
            input: Box::new(PhysicalPlan::Distinct {
                input: Box::new(grouped),
                partial: false,
            }),
            exprs: vec![],
        };
        assert_eq!(key_source_exchange(&ordered, 0), Some(30));
        assert_eq!(key_source_exchange(&ordered, 1), None);
    }

    fn int_schema(names: &[&str]) -> goose_ir::Schema {
        goose_ir::Schema::new(
            names
                .iter()
                .map(|n| goose_ir::Field::new(*n, DataType::Int64, true))
                .collect(),
        )
    }

    /// A table that reports per-column distinct counts and no rows.
    struct DistinctCounts {
        inner: goose_vector::MemoryTableSource,
        ndv: HashMap<&'static str, u64>,
    }

    impl TableSource for DistinctCounts {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &goose_ir::Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn estimated_distinct_count(&self, column: &str) -> Option<u64> {
            self.ndv.get(column).copied()
        }
        fn plan_morsels(
            &self,
            projection: Option<&[usize]>,
            filters: &[Expr],
            size: usize,
        ) -> exn::Result<
            (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
            goose_vector::IoError,
        > {
            self.inner.plan_morsels(projection, filters, size)
        }
        fn read_morsel(
            &self,
            morsel: &goose_vector::IoMorsel,
            size: usize,
        ) -> exn::Result<Vec<goose_vector::RowVector>, goose_vector::IoError> {
            self.inner.read_morsel(morsel, size)
        }
    }

    fn catalog_with(
        table: &str,
        schema: &goose_ir::Schema,
        ndv: &[(&'static str, u64)],
    ) -> HashMap<String, Arc<dyn TableSource>> {
        let source = DistinctCounts {
            inner: goose_vector::MemoryTableSource::new(table, schema.clone(), vec![]),
            ndv: ndv.iter().copied().collect(),
        };
        HashMap::from([(table.to_owned(), Arc::new(source) as Arc<dyn TableSource>)])
    }

    /// A Bloom summary of `keys` in a ring of `words`, as a shared producer Bloom.
    fn bloom_domain(words: usize, keys: impl Iterator<Item = i64>) -> ScanDomain {
        let mut range = KeyRange {
            words: vec![0; words],
            is_bloom: true,
            ..Default::default()
        };
        keys.for_each(|k| range.insert(k, None));
        let domain = ScanDomain::from(range);
        assert!(domain.set.as_ref().is_some_and(|set| set.is_bloom));
        domain
    }

    fn occupancy(set: &goose_ir::ScanKeySet) -> f64 {
        let ones: u64 = set.words.iter().map(|w| u64::from(w.count_ones())).sum();
        ones as f64 / (set.words.len() * 64) as f64
    }

    #[test]
    fn colliding_memberships_keep_the_sparser_observed_domain_in_both_orders() {
        let mut sparse = KeyRange {
            words: vec![0; 4],
            ..Default::default()
        };
        let mut dense = sparse.clone();
        for k in [0, 127] {
            sparse.insert(k, None);
        }
        for k in (0..128).step_by(3) {
            dense.insert(k, None);
        }
        let domains = [ScanDomain::from(sparse), ScanDomain::from(dense)];
        assert!(domains.iter().all(|d| d.set.is_some()));
        let schema = int_schema(&["a", "b"]);
        let none = HashMap::new();
        for order in [[0, 1], [1, 0]] {
            // Different columns keep one membership each.
            let mut spec = TableScanSpec::new("t", schema.clone());
            for i in order {
                domains[i].attach(&mut spec, i, &none);
            }
            let mut slots: Vec<_> = spec.key_sets.iter().map(|set| set.slot).collect();
            slots.sort_unstable();
            assert_eq!(slots, [0, 1]);
            assert!(spec.filters.iter().any(|f| f.to_string().contains("a")));
            assert!(spec.filters.iter().any(|f| f.to_string().contains("b")));
            // One column keeps the sparser membership.
            let mut spec = TableScanSpec::new("t", schema.clone());
            for i in order {
                domains[i].attach(&mut spec, 1, &none);
            }
            assert_eq!(spec.key_sets.len(), 1);
            assert_eq!(spec.key_sets[0].slot, 1);
            assert_eq!(
                spec.key_sets[0].words,
                domains[0].set.as_ref().unwrap().words
            );
        }
    }

    #[test]
    fn a_selective_bloom_survives_an_unselective_one_on_another_key() {
        // A filtered dimension keeps 5% of a 2M-value part key, while its supplier
        // key covers 90% of a 10K-value domain in a sparser ring.
        let schema = int_schema(&["partkey", "suppkey"]);
        let catalog = catalog_with(
            "lineitem",
            &schema,
            &[("partkey", 2_000_000), ("suppkey", 10_000)],
        );
        let part = bloom_domain(1 << 14, (0..100_000).map(|i| i * 20 + 3));
        let supp = bloom_domain(1 << 12, (0..9_000).map(|i| i + 1));
        let (part_set, supp_set) = (part.set.as_ref().unwrap(), supp.set.as_ref().unwrap());
        // Raw occupancy alone would prefer the unselective supplier membership.
        assert!(occupancy(supp_set) < occupancy(part_set));
        let (part_rate, part_useful) = pass_rate(part_set, Some(2_000_000));
        let (supp_rate, supp_useful) = pass_rate(supp_set, Some(10_000));
        assert!(part_useful && part_rate < 0.06, "{part_rate}");
        assert!(!supp_useful && supp_rate > 0.85, "{supp_rate}");
        for first_part in [true, false] {
            let mut spec = TableScanSpec::new("lineitem", schema.clone());
            let order = if first_part {
                [(&part, 0), (&supp, 1)]
            } else {
                [(&supp, 1), (&part, 0)]
            };
            for (domain, slot) in order {
                domain.attach(&mut spec, slot, &catalog);
            }
            assert_eq!(spec.key_sets.len(), 1);
            assert_eq!(spec.key_sets[0].slot, 0);
            assert_eq!(spec.key_sets[0].words, part_set.words);
            // Both committed ranges still apply.
            assert!(
                spec.filters
                    .iter()
                    .any(|f| f.to_string().contains("partkey"))
            );
            assert!(
                spec.filters
                    .iter()
                    .any(|f| f.to_string().contains("suppkey"))
            );
        }
    }

    #[test]
    fn selective_blooms_on_two_columns_both_filter_the_scan() {
        let schema = int_schema(&["a", "b"]);
        let catalog = catalog_with("t", &schema, &[("a", 1_000_000), ("b", 1_000_000)]);
        let a = bloom_domain(1 << 13, (0..20_000).map(|i| i * 50));
        let b = bloom_domain(1 << 13, (0..20_000).map(|i| i * 50 + 25));
        let mut spec = TableScanSpec::new("t", schema.clone());
        a.attach(&mut spec, 0, &catalog);
        b.attach(&mut spec, 1, &catalog);
        assert_eq!(spec.key_sets.len(), 2);
        let filters: Vec<_> = spec
            .key_sets
            .iter()
            .map(|set| {
                (
                    set.slot,
                    goose_vector::RuntimeFilter::from_exchange_keys(schema.field(set.slot), set),
                )
            })
            .collect();
        // Rows matching both keys, either key alone, or neither.
        let rows: [(i64, i64); 4] = [(500, 525), (500, 7), (11, 525), (13, 17)];
        let column = |pick: fn(&(i64, i64)) -> i64| {
            goose_vector::Vector::from_scalars(
                &DataType::Int64,
                &rows
                    .iter()
                    .map(|r| ScalarValue::Int64(pick(r)))
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        };
        let columns = [column(|r| r.0), column(|r| r.1)];
        let mut selection = None;
        for (slot, rf) in &filters {
            selection = Some(rf.eval_on_vector(&columns[*slot], selection.as_ref()));
        }
        let selection = selection.unwrap();
        assert_eq!(selection.active_count(), 1);
        assert!(selection.iter_selected().eq([0]));
    }

    #[test]
    fn scan_memberships_keep_the_most_selective_within_the_key_limit() {
        let names: Vec<String> = (0..=KeyRange::MAX_FILTER_KEYS)
            .map(|i| format!("c{i}"))
            .collect();
        let schema = int_schema(&names.iter().map(String::as_str).collect::<Vec<_>>());
        let none = HashMap::new();
        let mut spec = TableScanSpec::new("t", schema);
        // Column i keeps i + 1 of every 64 values; the last is the densest.
        for slot in 0..=KeyRange::MAX_FILTER_KEYS {
            let mut range = KeyRange {
                words: vec![0; 16],
                ..Default::default()
            };
            (0..1_024)
                .filter(|k| k % 64 <= slot as i64)
                .for_each(|k| range.insert(k, None));
            ScanDomain::from(range).attach(&mut spec, slot, &none);
        }
        let mut slots: Vec<_> = spec.key_sets.iter().map(|set| set.slot).collect();
        slots.sort_unstable();
        assert_eq!(slots, (0..KeyRange::MAX_FILTER_KEYS).collect::<Vec<_>>());
    }

    #[test]
    fn committed_domains_merge_exact_windows_and_hash_wide_keys_within_budget() {
        let summarize = |keys: &[i64], admitted: bool| {
            let mut range = KeyRange::default();
            if admitted {
                range.words = vec![0; 1 << 12];
            }
            for &x in keys {
                range.insert(x, None);
            }
            range
        };
        let original = summarize(&[-65, -1, 0], true);
        let mut merged = original.clone();
        merged.merge(summarize(&[0, 64, 130], true), None);
        let set = merged.into_scan_set(1).unwrap();
        let decode = (set.base..=set.max)
            .filter(|&n| {
                let offset = (n - set.base) as usize;
                set.words[offset / 64] & (1 << (offset % 64)) != 0
            })
            .collect::<Vec<_>>();
        assert_eq!(decode, [-65, -1, 0, 64, 130]);
        let mut partial = original.clone();
        partial.merge(summarize(&[5], false), None);
        assert!(partial.into_scan_set(0).is_none());
        let mut denied = original.clone();
        denied.insert(i64::MAX, Some(&crate::MemoryPool::new(1024)));
        assert!(denied.into_scan_set(0).is_none());
        let mut wide = original;
        wide.merge(summarize(&[i64::MIN, i64::MAX], true), None);
        let set = wide.into_scan_set(0).unwrap();
        let bits = goose_vector::BloomFilter::from_blocks(set.words);
        for key in [i64::MIN, -65, -1, 0, i64::MAX] {
            assert!(bits.might_contain_hash(goose_ir::hash::hash_u64(key as u64)));
        }
        assert!(!bits.might_contain_hash(goose_ir::hash::hash_u64(1)));
    }

    #[test]
    fn dense_bloom_needs_selective_target_and_never_loses_members() {
        let mut range = KeyRange {
            words: vec![0; 1024],
            ..Default::default()
        };
        let key = |i: i64| i.wrapping_mul(7919);
        for i in 0..40000 {
            range.insert(key(i), None);
        }
        let set = range
            .clone()
            .into_scan_set(0)
            .expect("moderately dense Bloom");
        assert!(set.is_bloom);
        assert!(!pass_rate(&set, None).1);
        assert!(!pass_rate(&set, Some(45000)).1);
        assert!(pass_rate(&set, Some(1_000_000)).1);
        let bloom = goose_vector::BloomFilter::from_blocks(set.words);
        assert!(
            (0..40000).all(|i| bloom.might_contain_hash(goose_ir::hash::hash_u64(key(i) as u64)))
        );
        for i in 40000..100000 {
            range.insert(key(i), None);
        }
        assert!(range.into_scan_set(0).is_none());
    }

    #[test]
    fn all_slots_and_residual_bounds_extract_multi_key_and_cast_inequality() {
        use goose_ir::Field;
        use goose_ir::Schema;
        use goose_ir::col;
        let left_schema = Schema::new(vec![
            Field::new("inv_item_sk", DataType::Int32, false),
            Field::new("inv_date_sk", DataType::Int32, false),
            Field::new("inv_qty", DataType::Int32, true),
            Field::new("shared_col", DataType::Int32, false),
        ]);
        let right_schema = Schema::new(vec![
            Field::new("cs_item_sk", DataType::Int32, false),
            Field::new("d_date_sk", DataType::Int32, false),
            Field::new("cs_qty", DataType::Int64, true),
            Field::new("shared_col", DataType::Int32, false),
        ]);
        let left = PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: left_schema,
        };
        let right = PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: right_schema,
        };
        let on = vec![
            (col("inv_item_sk"), col("cs_item_sk")),
            (col("inv_date_sk"), col("d_date_sk")),
        ];
        assert_eq!(all_slots(&left, &right, &on, &[]), vec![(0, 0), (1, 1)]);

        // `CAST(inv_qty AS Int64) < cs_qty` and flipped `cs_qty >= CAST(inv_qty AS Int64)`
        let cast_inv = Expr::Cast {
            expr: Box::new(col("inv_qty")),
            data_type: DataType::Int64,
        };
        let filter = binary(
            binary(cast_inv.clone(), BinaryOp::Lt, col("cs_qty")),
            BinaryOp::And,
            binary(col("cs_qty"), BinaryOp::GtEq, cast_inv.clone()),
        );
        assert_eq!(
            residual_bounds(&left, &right, &on, Some(&filter)),
            vec![(2, 2, BinaryOp::Lt), (2, 2, BinaryOp::LtEq)]
        );

        // Ambiguous column name present on both sides is skipped.
        let ambiguous = binary(col("shared_col"), BinaryOp::Lt, col("cs_qty"));
        assert!(residual_bounds(&left, &right, &on, Some(&ambiguous)).is_empty());

        // Cross-side shadowing by a non-whitelisted type (Int16 on left shadows Int32 on right)
        // must NOT misbind `x` to the right side.
        let shadow_left = PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("x", DataType::Int16, false),
            ]),
        };
        let shadow_right = PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Schema::new(vec![
                Field::new("x", DataType::Int32, false),
                Field::new("k", DataType::Int32, false),
            ]),
        };
        let shadow_filter = binary(
            col("a"),
            BinaryOp::Lt,
            Expr::Cast {
                expr: Box::new(col("x")),
                data_type: DataType::Int32,
            },
        );
        assert!(residual_bounds(&shadow_left, &shadow_right, &[], Some(&shadow_filter)).is_empty());

        // Duplicate column name on left shadowing a single right column must also be skipped.
        let dup_left = PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Schema::new(vec![
                Field::new("a", DataType::Int32, false),
                Field::new("x", DataType::Int32, false),
                Field::new("x", DataType::Int32, false),
            ]),
        };
        let dup_filter = binary(col("a"), BinaryOp::Lt, col("x"));
        assert!(residual_bounds(&dup_left, &shadow_right, &[], Some(&dup_filter)).is_empty());

        // Fallible residual filter (division) disables residual bound extraction.
        let fallible = binary(
            binary(cast_inv, BinaryOp::Lt, col("cs_qty")),
            BinaryOp::And,
            binary(
                binary(lit(ScalarValue::Int64(10)), BinaryOp::Div, col("cs_qty")),
                BinaryOp::Gt,
                lit(ScalarValue::Int64(0)),
            ),
        );
        assert!(residual_bounds(&left, &right, &on, Some(&fallible)).is_empty());
    }

    #[test]
    fn range_bound_attachment_handles_empty_overflow_and_tautology() {
        use goose_ir::Field;
        use goose_ir::Schema;
        let schema = Schema::new(vec![
            Field::new("q32", DataType::Int32, true),
            Field::new("q64", DataType::Int64, true),
        ]);
        let none = HashMap::new();
        let domain_of = |vals: &[i64]| {
            let mut r = KeyRange::default();
            for &v in vals {
                r.insert(v, None);
            }
            ScanDomain::from(r)
        };

        // Empty / all-NULL build -> lit(false).
        let mut spec = TableScanSpec::new("inv", schema.clone());
        domain_of(&[]).attach_kind(&mut spec, 0, FilterKind::RangeBound(BinaryOp::Lt), &none);
        assert_eq!(spec.filters, vec![lit(false)]);

        // Int32 probe `< max(100i64)` -> `q32 <= 99i32`.
        let mut spec = TableScanSpec::new("inv", schema.clone());
        domain_of(&[10, 100]).attach_kind(
            &mut spec,
            0,
            FilterKind::RangeBound(BinaryOp::Lt),
            &none,
        );
        assert_eq!(
            spec.filters,
            vec![binary(
                col_ref(schema.field(0)),
                BinaryOp::LtEq,
                lit(ScalarValue::Int32(99))
            )]
        );

        // Int32 probe `< i32::MIN` -> impossible -> lit(false).
        let mut spec = TableScanSpec::new("inv", schema.clone());
        domain_of(&[i64::from(i32::MIN)]).attach_kind(
            &mut spec,
            0,
            FilterKind::RangeBound(BinaryOp::Lt),
            &none,
        );
        assert_eq!(spec.filters, vec![lit(false)]);

        // Int32 probe `< (i32::MAX as i64) + 1` -> tautology -> no filter added.
        let mut spec = TableScanSpec::new("inv", schema.clone());
        domain_of(&[i64::from(i32::MAX) + 1]).attach_kind(
            &mut spec,
            0,
            FilterKind::RangeBound(BinaryOp::Lt),
            &none,
        );
        assert!(spec.filters.is_empty());

        // Int64 probe `> i64::MAX` -> impossible -> lit(false) without overflow.
        let mut spec = TableScanSpec::new("inv", schema.clone());
        domain_of(&[i64::MAX]).attach_kind(
            &mut spec,
            1,
            FilterKind::RangeBound(BinaryOp::Gt),
            &none,
        );
        assert_eq!(spec.filters, vec![lit(false)]);

        // Int64 probe `>= i64::MIN` -> tautology -> no filter added.
        let mut spec = TableScanSpec::new("inv", schema.clone());
        domain_of(&[i64::MIN]).attach_kind(
            &mut spec,
            1,
            FilterKind::RangeBound(BinaryOp::GtEq),
            &none,
        );
        assert!(spec.filters.is_empty());
    }
}
