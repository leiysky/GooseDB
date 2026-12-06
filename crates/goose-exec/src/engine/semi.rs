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

use super::*;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_join::membership_budget;

/// Materialize the small preserved side once. A necessary membership filter on the
/// opposite scan can discard rows even for ANTI because the preserved side is untouched.
pub(super) fn build(
    plan: &PhysicalPlan,
    keys: &[(usize, String)],
    base: u64,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(PipelineSource<'static>, Option<StreamStep>), ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        on,
        join_type,
        ..
    } = plan
    else {
        unreachable!()
    };
    let (probe, lp) = execute_node_stream(left, ctx, &mut None)?;

    let n = probe.num_rows();
    let mut filters = Vec::new();
    let mut filter_charge =
        crate::memory_pool::MemoryReservation::new(ctx.memory_pool.clone(), "RuntimeFilter");
    let left_schema = left.schema();
    let selectivity = n as f64 / base.max(1) as f64;
    // An eager grouped probe already needs replayable batches, so a twofold
    // reduction can justify filtering the dimension without a new materialization.
    let ratio = if *join_type == JoinType::Inner {
        2
    } else {
        crate::planner::build_side::FILTER_RATIO
    };
    if n as u64 <= base / ratio {
        for (i, name) in keys {
            let (l, r) = &on[*i];
            let dt = r.data_type(&right.schema()).map_err(ExecError::from)?;
            let slot = filter_lineage::column_index(l, &left_schema);
            let budget = membership_budget(ctx.memory_pool.as_ref(), filter_charge.bytes());
            if let Some(slot) = slot.filter(|&slot| {
                left_schema.field(slot).data_type == dt
                    && matches!(dt, DataType::Int32 | DataType::Int64)
                    && goose_vector::BloomFilter::metadata_key_bytes(n, n) == 0
                    && !probe.has_disk_segments()
            }) {
                if let Some(rf) =
                    integer_filter(&probe, slot, name, &dt, budget, &mut filter_charge, ctx)?
                {
                    filters.push(rf.with_selectivity(selectivity).advisory());
                }
                continue;
            }
            let scratch_bytes = n.saturating_mul(24);
            if scratch_bytes > budget {
                continue;
            }
            let mut scratch = crate::memory_pool::MemoryReservation::new(
                ctx.memory_pool.clone(),
                "RuntimeFilterScratch",
            );
            if scratch.try_grow(scratch_bytes).is_err() {
                continue;
            }
            let mut values = Vec::with_capacity(probe.num_batches());
            let evaluated = probe.visit_batches(ctx.memory_pool.as_ref(), |batch| {
                ctx.check_cancelled()?;
                let key = if let Some(slot) = slot {
                    let column = batch.column(slot);
                    match batch.selection.as_ref() {
                        Some(active) if !active.is_all_selected() => {
                            column.take(&active.to_indices()).to_flat()
                        }
                        _ => column.to_flat(),
                    }
                } else {
                    crate::expr_eval::eval_expr(l, &batch.compact())?.to_flat()
                };
                values.push(key);
                Ok(())
            });
            if let Err(error) = evaluated {
                if error.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                    continue;
                }
                return Err(error);
            }
            if let Some(rf) = RuntimeFilter::from_key_vectors(name, &dt, &values) {
                if rf.allocated_bytes() > budget
                    || filter_charge.try_grow(rf.allocated_bytes()).is_err()
                {
                    continue;
                }
                filters.push(rf.with_selectivity(selectivity).advisory());
            }
        }
    }
    let source = PipelineSource::replay(probe, left.schema(), lp);
    super::pipeline::join_materialized_probe(plan, source, Some(filters), ctx)
}

// Walk resident vectors twice, first for the domain and then for membership. Even
// a sparse dictionary or selection retains only its original backing allocation.
fn integer_filter(
    probe: &BatchStream,
    slot: usize,
    name: &str,
    dt: &DataType,
    budget: usize,
    charge: &mut MemoryReservation,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<RuntimeFilter>, ExecError> {
    if budget < goose_vector::BloomFilter::estimated_bytes(0) {
        return Ok(None);
    }
    let visit = |observe: &mut dyn FnMut(i64)| {
        probe.visit_batches(ctx.memory_pool.as_ref(), |batch| {
            ctx.check_cancelled()?;
            let column = batch.column(slot);
            for value in batch
                .active_indices()
                .filter_map(|row| super::witness::integer(column, row))
            {
                observe(value);
            }
            Ok(())
        })
    };
    let (mut min, mut max) = (i64::MAX, i64::MIN);
    visit(&mut |v| {
        min = min.min(v);
        max = max.max(v);
    })?;
    if min > max {
        return Ok(Some(RuntimeFilter::empty(name)));
    }
    let span = i128::from(max) - i128::from(min);
    let n = probe.num_rows();
    let exact = goose_vector::exact_bitset_allowed_with_budget(span, n, budget);
    let bytes = if exact {
        (span as usize + 1).div_ceil(64) * 8
    } else {
        // The mask of a blocked Bloom addresses a power-of-two word count.
        goose_vector::BloomFilter::estimated_bytes(n).min(1 << budget.ilog2())
    };
    if charge.try_grow(bytes).is_err() {
        return Ok(None);
    }
    let mut words = vec![0; bytes / 8];
    visit(&mut |v| {
        if exact {
            let offset = v.abs_diff(min) as usize;
            words[offset / 64] |= 1 << (offset % 64);
        } else {
            goose_vector::BloomFilter::insert_block_hash(
                &mut words,
                goose_ir::hash::hash_u64(v as u64),
            );
        }
    })?;
    Ok(Some(RuntimeFilter::from_exchange_keys(
        &goose_ir::Field::new(name, dt.clone(), true),
        &goose_ir::ScanKeySet {
            slot,
            base: min,
            max,
            words: Arc::new(words),
        },
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integer_membership_covers_both_widths_with_bounded_shared_storage() {
        let cfg = ExecutionConfig::default();
        let catalog = HashMap::new();
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let mut charge = MemoryReservation::new(None, "test");
        let mut remaining = 520;
        for (dt, keys, exact) in [
            (
                DataType::Int32,
                vec![ScalarValue::Int32(-5), ScalarValue::Int32(9)],
                true,
            ),
            (
                DataType::Int64,
                vec![ScalarValue::Int64(i64::MIN), ScalarValue::Int64(i64::MAX)],
                false,
            ),
        ] {
            let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
                "k",
                dt.clone(),
                false,
            )]));
            let column = Arc::new(goose_vector::Vector::from_scalars(&dt, &keys).unwrap());
            let batch = RowVector::new(schema, vec![column.clone()]).unwrap();
            let stream = BatchStream::from_references(vec![batch]);
            let rf = integer_filter(&stream, 0, "k", &dt, remaining, &mut charge, &ctx)
                .unwrap()
                .unwrap();
            assert_eq!(rf.is_exact(), exact);
            assert_eq!(rf.eval_on_vector(&column, None).active_count(), keys.len());
            remaining -= rf.allocated_bytes();
            assert!(integer_filter(&stream, 0, "k", &dt, 0, &mut charge, &ctx)
                .unwrap()
                .is_none());
        }
        assert_eq!(remaining, 0);
        assert_eq!(charge.bytes(), 520);
    }
}
