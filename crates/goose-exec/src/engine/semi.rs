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

use goose_vector::FlatVector;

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
            let slot = crate::planner::filter_lineage::column_index(l, &left_schema);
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
fn visit_batch_integers(batch: &RowVector, slot: usize, mut observe: impl FnMut(i64)) {
    let column = batch.column(slot);
    match (column.as_ref(), batch.selection.as_ref()) {
        (
            Vector::Flat(FlatVector::Int64 {
                values,
                nulls: None,
            }),
            None,
        ) => {
            for &v in values.as_slice() {
                observe(v);
            }
        }
        (
            Vector::Flat(FlatVector::Int32 {
                values,
                nulls: None,
            }),
            None,
        ) => {
            for &v in values.as_slice() {
                observe(i64::from(v));
            }
        }
        (
            Vector::Flat(FlatVector::Int64 {
                values,
                nulls: Some(valid),
            }),
            None,
        ) => {
            let slice = values.as_slice();
            for row in valid.iter_set_bits() {
                observe(slice[row]);
            }
        }
        (
            Vector::Flat(FlatVector::Int32 {
                values,
                nulls: Some(valid),
            }),
            None,
        ) => {
            let slice = values.as_slice();
            for row in valid.iter_set_bits() {
                observe(i64::from(slice[row]));
            }
        }
        (Vector::Flat(FlatVector::Int64 { values, nulls }), Some(sel)) => {
            let slice = values.as_slice();
            match nulls {
                None => {
                    for row in sel.iter_selected() {
                        observe(slice[row]);
                    }
                }
                Some(valid) => {
                    for row in sel.iter_selected() {
                        if valid.is_set(row) {
                            observe(slice[row]);
                        }
                    }
                }
            }
        }
        (Vector::Flat(FlatVector::Int32 { values, nulls }), Some(sel)) => {
            let slice = values.as_slice();
            match nulls {
                None => {
                    for row in sel.iter_selected() {
                        observe(i64::from(slice[row]));
                    }
                }
                Some(valid) => {
                    for row in sel.iter_selected() {
                        if valid.is_set(row) {
                            observe(i64::from(slice[row]));
                        }
                    }
                }
            }
        }
        _ => {
            for value in batch
                .active_indices()
                .filter_map(|row| super::witness::integer(column, row))
            {
                observe(value);
            }
        }
    }
}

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
    let n = probe.num_rows();
    let workers = ctx.config.num_drivers.max(1);
    let resident = probe.memory_batches();
    let parallel = resident
        .as_ref()
        .is_some_and(|b| b.len() >= 2 && n >= 16_384 && workers >= 2);

    let (min, max) = if let (true, Some(batches)) = (parallel, resident.as_ref()) {
        let extrema = crate::pool::MorselThreadPool::global().map(
            batches.len(),
            workers.min(batches.len()),
            |bi| -> exn::Result<(i64, i64), ExecError> {
                ctx.check_cancelled()?;
                let (mut lo, mut hi) = (i64::MAX, i64::MIN);
                visit_batch_integers(&batches[bi], slot, |v| {
                    lo = lo.min(v);
                    hi = hi.max(v);
                });
                Ok((lo, hi))
            },
        );
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        for res in extrema {
            let (blo, bhi) = res?;
            lo = lo.min(blo);
            hi = hi.max(bhi);
        }
        (lo, hi)
    } else {
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        probe.visit_batches(ctx.memory_pool.as_ref(), |batch| {
            ctx.check_cancelled()?;
            visit_batch_integers(&batch, slot, |v| {
                lo = lo.min(v);
                hi = hi.max(v);
            });
            Ok(())
        })?;
        (lo, hi)
    };
    if min > max {
        return Ok(Some(RuntimeFilter::empty(name)));
    }
    let span = i128::from(max) - i128::from(min);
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
    let word_count = bytes / 8;
    let fill_exact = |words: &mut [u64]| -> exn::Result<(), ExecError> {
        if let (true, Some(batches)) = (parallel, resident.as_ref()) {
            let atomics = std::sync::atomic::AtomicU64::from_mut_slice(words);
            let results = crate::pool::MorselThreadPool::global().map(
                batches.len(),
                workers.min(batches.len()),
                |bi| -> exn::Result<(), ExecError> {
                    ctx.check_cancelled()?;
                    visit_batch_integers(&batches[bi], slot, |v| {
                        let offset = v.abs_diff(min) as usize;
                        let mask = 1u64 << (offset % 64);
                        let word = &atomics[offset / 64];
                        if word.load(std::sync::atomic::Ordering::Relaxed) & mask == 0 {
                            word.fetch_or(mask, std::sync::atomic::Ordering::Relaxed);
                        }
                    });
                    Ok(())
                },
            );
            for res in results {
                res?;
            }
        } else {
            probe.visit_batches(ctx.memory_pool.as_ref(), |batch| {
                ctx.check_cancelled()?;
                visit_batch_integers(&batch, slot, |v| {
                    let offset = v.abs_diff(min) as usize;
                    words[offset / 64] |= 1u64 << (offset % 64);
                });
                Ok(())
            })?;
        }
        Ok(())
    };
    if exact {
        let mut words = vec![0u64; word_count];
        fill_exact(&mut words)?;
        return Ok(Some(RuntimeFilter::from_exchange_keys(
            &goose_ir::Field::new(name, dt.clone(), true),
            &goose_ir::ScanKeySet {
                slot,
                base: min,
                max,
                is_bloom: false,
                words: Arc::new(words),
            },
        )));
    }

    let fill_bloom = |words: &mut [u64],
                      rb: Option<goose_vector::runtime_filter::RangeBlock>|
     -> exn::Result<(), ExecError> {
        let mask_len = words.len() - 1;
        if let (true, Some(batches)) = (parallel, resident.as_ref()) {
            let atomics = std::sync::atomic::AtomicU64::from_mut_slice(words);
            let results = crate::pool::MorselThreadPool::global().map(
                batches.len(),
                workers.min(batches.len()),
                |bi| -> exn::Result<(), ExecError> {
                    ctx.check_cancelled()?;
                    visit_batch_integers(&batches[bi], slot, |v| {
                        let h = goose_ir::hash::hash_u64(v as u64);
                        let (idx, mask) = if let Some(rb) = rb {
                            let Some(idx) = rb.block_index(v) else {
                                return;
                            };
                            (idx, goose_vector::runtime_filter::probe_mask_for_hash(h))
                        } else {
                            (
                                (h as usize) & mask_len,
                                goose_vector::runtime_filter::probe_mask_for_hash(h),
                            )
                        };
                        let word = &atomics[idx];
                        if word.load(std::sync::atomic::Ordering::Relaxed) & mask != mask {
                            word.fetch_or(mask, std::sync::atomic::Ordering::Relaxed);
                        }
                    });
                    Ok(())
                },
            );
            for res in results {
                res?;
            }
        } else {
            probe.visit_batches(ctx.memory_pool.as_ref(), |batch| {
                ctx.check_cancelled()?;
                visit_batch_integers(&batch, slot, |v| {
                    if let Some(rb) = rb {
                        if let Some(idx) = rb.block_index(v) {
                            let h = goose_ir::hash::hash_u64(v as u64);
                            words[idx] |= goose_vector::runtime_filter::probe_mask_for_hash(h);
                        }
                    } else {
                        goose_vector::BloomFilter::insert_block_hash(
                            words,
                            goose_ir::hash::hash_u64(v as u64),
                        );
                    }
                });
                Ok(())
            })?;
        }
        Ok(())
    };

    let mut words = vec![0u64; word_count];
    if let Some(rb) = goose_vector::runtime_filter::RangeBlock::try_new(min, max, word_count) {
        fill_bloom(&mut words, Some(rb))?;
        if goose_vector::BloomFilter::range_blocks_healthy(&words) {
            let capacity = (word_count as u64).saturating_mul(64).max(1);
            let occupied: u64 = words.iter().map(|w| u64::from(w.count_ones())).sum();
            let sel = (occupied as f64 / capacity as f64).powi(3);
            let bloom = goose_vector::BloomFilter::from_built_blocks(words, Some(rb));
            if let Some(rf) = RuntimeFilter::from_int_domain(name, dt, min, max, None, sel) {
                return Ok(rf.with_bloom(bloom));
            }
            return Ok(None);
        }
        words.fill(0);
    }
    fill_bloom(&mut words, None)?;
    Ok(Some(RuntimeFilter::from_exchange_keys(
        &goose_ir::Field::new(name, dt.clone(), true),
        &goose_ir::ScanKeySet {
            slot,
            base: min,
            max,
            is_bloom: true,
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
            assert!(
                integer_filter(&stream, 0, "k", &dt, 0, &mut charge, &ctx)
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(remaining, 0);
        assert_eq!(charge.bytes(), 520);
    }

    #[test]
    fn parallel_integer_membership_matches_serial_with_nulls_and_selection() {
        use goose_vector::SelectivityVector;

        let catalog = HashMap::new();
        let cfg_serial = ExecutionConfig::default().with_num_drivers(1);
        let cfg_parallel = ExecutionConfig::default().with_num_drivers(4);
        let ctx_serial = ExecutionContext::local(&cfg_serial, &catalog);
        let ctx_parallel = ExecutionContext::local(&cfg_parallel, &catalog);

        for dt in [DataType::Int64, DataType::Int32] {
            let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
                "k",
                dt.clone(),
                true,
            )]));
            // 4 batches × 5,000 rows = 20,000 rows (>= 16,384 parallel threshold),
            // mixing dense, nullable, and selected batches.
            let mut batches = Vec::new();
            let mut expected = std::collections::HashSet::new();
            for bi in 0..4usize {
                let mut scalars = Vec::with_capacity(5000);
                for i in 0..5000usize {
                    let raw = (bi * 7000 + i * 2) as i64 - 10_000;
                    let is_null = bi % 2 == 1 && i % 11 == 0;
                    if is_null {
                        scalars.push(ScalarValue::Null(dt.clone()));
                    } else if dt == DataType::Int64 {
                        scalars.push(ScalarValue::Int64(raw));
                    } else {
                        scalars.push(ScalarValue::Int32(raw as i32));
                    }
                }
                let col = Arc::new(goose_vector::Vector::from_scalars(&dt, &scalars).unwrap());
                let mut batch = RowVector::new(schema.clone(), vec![col]).unwrap();
                if bi >= 2 {
                    let mask: Vec<bool> = (0..5000).map(|i| i % 3 == 0).collect();
                    batch.selection = Some(SelectivityVector::from_bitmap(
                        goose_vector::Bitmap::from_bools(&mask),
                    ));
                }
                for row in batch.active_indices() {
                    match batch.column(0).get_scalar(row) {
                        ScalarValue::Int64(v) => {
                            expected.insert(v);
                        }
                        ScalarValue::Int32(v) => {
                            expected.insert(i64::from(v));
                        }
                        _ => {}
                    }
                }
                batches.push(batch);
            }

            let stream = BatchStream::from_references(batches);
            let mut charge_s = MemoryReservation::new(None, "serial");
            let mut charge_p = MemoryReservation::new(None, "parallel");
            let rf_s = integer_filter(&stream, 0, "k", &dt, 1 << 20, &mut charge_s, &ctx_serial)
                .unwrap()
                .unwrap();
            let rf_p = integer_filter(&stream, 0, "k", &dt, 1 << 20, &mut charge_p, &ctx_parallel)
                .unwrap()
                .unwrap();
            assert!(rf_s.is_exact());
            assert!(rf_p.is_exact());
            assert_eq!(charge_s.bytes(), charge_p.bytes());

            // Probe every integer in the full domain plus out-of-range sentinels.
            let probe_vals: Vec<ScalarValue> = (-10_005..=32_005i64)
                .map(|v| {
                    if dt == DataType::Int64 {
                        ScalarValue::Int64(v)
                    } else {
                        ScalarValue::Int32(v as i32)
                    }
                })
                .collect();
            let probe_vec = goose_vector::Vector::from_scalars(&dt, &probe_vals).unwrap();
            let sel_s = rf_s.eval_on_vector(&probe_vec, None);
            let sel_p = rf_p.eval_on_vector(&probe_vec, None);
            assert_eq!(sel_s.active_count(), expected.len());
            assert_eq!(sel_p.active_count(), expected.len());
            for (idx, val) in (-10_005..=32_005i64).enumerate() {
                assert_eq!(sel_p.is_selected(idx), expected.contains(&val));
                assert_eq!(sel_s.is_selected(idx), sel_p.is_selected(idx));
            }
        }
    }

    #[test]
    fn parallel_bloom_integer_filter_matches_serial_and_uses_range_block() {
        let cfg_serial = ExecutionConfig {
            num_drivers: 1,
            ..ExecutionConfig::default()
        };
        let cfg_parallel = ExecutionConfig {
            num_drivers: 4,
            ..ExecutionConfig::default()
        };
        let catalog = HashMap::new();
        let ctx_serial = ExecutionContext::local(&cfg_serial, &catalog);
        let ctx_parallel = ExecutionContext::local(&cfg_parallel, &catalog);
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "k",
            DataType::Int64,
            false,
        )]));

        // Wide uniform span (200M) with 24,000 keys exceeds 256 KiB exact budget -> Bloom with
        // RangeBlock, built in parallel on 4 drivers.
        let mut batches = Vec::new();
        let mut present = Vec::new();
        for bi in 0..4usize {
            let mut vals = Vec::with_capacity(6_000);
            for i in 0..6_000usize {
                let k = ((bi * 6_000 + i) as i64) * 8_000 + 1;
                vals.push(k);
                present.push(k);
            }
            let col = Arc::new(goose_vector::Vector::Flat(
                goose_vector::FlatVector::Int64 {
                    values: goose_vector::AlignedBuffer::from_slice(&vals),
                    nulls: None,
                },
            ));
            batches.push(RowVector::new(schema.clone(), vec![col]).unwrap());
        }
        let stream = BatchStream::from_references(batches);
        let budget = 256 * 1024;
        let mut charge_s = MemoryReservation::new(None, "serial_bloom");
        let mut charge_p = MemoryReservation::new(None, "parallel_bloom");
        let rf_s = integer_filter(
            &stream,
            0,
            "k",
            &DataType::Int64,
            budget,
            &mut charge_s,
            &ctx_serial,
        )
        .unwrap()
        .unwrap();
        let rf_p = integer_filter(
            &stream,
            0,
            "k",
            &DataType::Int64,
            budget,
            &mut charge_p,
            &ctx_parallel,
        )
        .unwrap()
        .unwrap();
        assert!(!rf_s.is_exact());
        assert!(!rf_p.is_exact());
        assert_eq!(charge_s.bytes(), charge_p.bytes());
        assert!(charge_p.bytes() <= budget);

        // Zero false negatives on all 24,000 inserted keys.
        let present_vec = goose_vector::Vector::Flat(goose_vector::FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&present),
            nulls: None,
        });
        assert_eq!(
            rf_s.eval_on_vector(&present_vec, None).active_count(),
            present.len()
        );
        assert_eq!(
            rf_p.eval_on_vector(&present_vec, None).active_count(),
            present.len()
        );

        // Absent keys between present entries should be heavily pruned (<5% false-positive rate).
        let absent: Vec<i64> = (0..20_000i64).map(|i| i * 8_000 + 4_000).collect();
        let absent_vec = goose_vector::Vector::Flat(goose_vector::FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&absent),
            nulls: None,
        });
        let fp_s = rf_s.eval_on_vector(&absent_vec, None).active_count();
        let fp_p = rf_p.eval_on_vector(&absent_vec, None).active_count();
        assert_eq!(fp_s, fp_p);
        assert!(
            fp_p < 1_000,
            "expected <5% false-positive rate on 20,000 absent keys, got {fp_p}"
        );
    }
}
