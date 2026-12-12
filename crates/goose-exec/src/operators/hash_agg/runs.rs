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

//! Clustered integral keys can reduce raw radix traffic before the scatter.

use super::*;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

/// Reduce a batch majority in registers and send only the remaining rows to
/// normal probing or radix scatter. Restrict this to exact, fixed-width
/// accumulators: reordering floating point or a saturating sum would be visible.
pub(super) fn fold_majority(
    state: &mut DriverAggState,
    key: &Vector,
    args: &[filtered::Argument],
    cold: &mut Vec<usize>,
    charge: &mut MemoryReservation,
) -> Option<()> {
    if key.len() < 256 || u32::try_from(key.len()).is_err() {
        return None;
    }
    fn visit<K: Copy + Eq + Into<i64>>(
        keys: &[K],
        state: &mut DriverAggState,
        args: &[filtered::Argument],
        cold: &mut Vec<usize>,
        charge: &mut MemoryReservation,
    ) -> Option<()> {
        // Boyer-Moore proposes the likely majority, then a sample checks that
        // the cost of a separate pass will be recovered. Actual equality
        // decides every row's destination.
        let sample = &keys[..32];
        let mut candidate = sample[0];
        let mut balance = 0;
        for &k in sample {
            if balance == 0 {
                candidate = k;
            }
            balance += if k == candidate { 1 } else { -1 };
        }
        if sample.iter().filter(|&&k| k == candidate).count() <= sample.len() / 2 {
            return None;
        }
        let hash = goose_ir::hash::hash_u64(candidate.into() as u64);
        let table = match state {
            DriverAggState::I64(AdaptiveState::Local { table, .. }) => table,
            DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) => {
                let p = (hash >> 48) as usize & (partitions.len() - 1);
                &mut partitions[p]
            }
            DriverAggState::Radix(stage) => stage.saved_integer_table(hash)?,
            _ => return None,
        };
        let group = table.primary_group(candidate.into(), hash)?;
        let mut sums = None;
        let mut counts = None;
        for (col, arg) in table.accs.cols.iter_mut().zip(args) {
            match (col, arg) {
                (TypedAccCol::Count(values), filtered::Argument::Ordinary(None))
                    if counts.is_none() =>
                {
                    counts = Some(&mut values[group])
                }
                (
                    TypedAccCol::SumI64 {
                        sums: values,
                        has_val,
                    },
                    filtered::Argument::Ordinary(Some(arg)),
                ) if sums.is_none() => {
                    let Vector::Flat(FlatVector::Int32 {
                        values: input,
                        nulls: None,
                    }) = arg.as_ref()
                    else {
                        return None;
                    };
                    // Even the worst intermediate prefix must fit the same
                    // restored i128 group accumulator used by ordinary SUM.
                    if values[group].unsigned_abs()
                        > i128::MAX as u128 - ((keys.len() as u128) << 31)
                    {
                        return None;
                    }
                    sums = Some((&mut values[group], &mut has_val[group], input.as_slice()));
                }
                _ => return None,
            }
        }
        charge
            .try_grow(keys.len().checked_mul(size_of::<usize>())?)
            .ok()?;
        cold.reserve_exact(keys.len());
        if let Some((sum, present, input)) = sums {
            // i32 * at most u32::MAX rows fits a signed i64 for every prefix.
            let mut subtotal = 0_i64;
            for (r, (&k, &v)) in keys.iter().zip(input).enumerate() {
                if k == candidate {
                    subtotal += i64::from(v);
                } else {
                    cold.push(r);
                }
            }
            *sum += i128::from(subtotal);
            *present = 1;
        } else {
            cold.extend(
                keys.iter()
                    .enumerate()
                    .filter_map(|(r, k)| (*k != candidate).then_some(r)),
            );
        }
        let hits = keys.len() - cold.len();
        if let Some(count) = counts {
            *count += hits as u64;
        }
        if let DriverAggState::I64(
            AdaptiveState::Local { rows_seen, .. } | AdaptiveState::Partitioned { rows_seen, .. },
        ) = state
        {
            *rows_seen += hits;
        }
        Some(())
    }
    match key {
        Vector::Flat(FlatVector::Int32 {
            values,
            nulls: None,
        }) => visit(values, state, args, cold, charge),
        Vector::Flat(FlatVector::Int64 {
            values,
            nulls: None,
        }) => visit(values, state, args, cold, charge),
        _ => None,
    }
}

type FoldedInput = (Arc<Vector>, Option<Arc<Vector>>, MemoryReservation);

pub(super) fn decimal_sum(
    keys: &[Arc<Vector>],
    args: &[Option<Arc<Vector>>],
    specs: &[AggSpec],
    pool: Option<Arc<MemoryPool>>,
) -> Option<FoldedInput> {
    let ([key], [Some(arg)], [spec]) = (keys, args, specs) else {
        return None;
    };
    let Vector::Flat(FlatVector::Decimal128 {
        values,
        precision,
        scale,
        nulls: None,
    }) = arg.as_ref()
    else {
        return None;
    };
    if spec.func != AggFunc::Sum || spec.distinct || *precision > 18 {
        return None;
    }
    fn starts<K: Eq>(
        keys: &[K],
        pool: Option<Arc<MemoryPool>>,
    ) -> Option<(Vec<u32>, MemoryReservation)> {
        if keys.len() < 32
            || u32::try_from(keys.len()).is_err()
            || keys[..16]
                .windows(2)
                .filter(|p| p[0] == p[1])
                .nth(3)
                .is_none()
        {
            return None;
        }
        let mut charge = MemoryReservation::new(pool, "HashAggRunFold");
        charge
            .try_grow(
                keys.len()
                    .checked_mul(size_of::<u32>() + size_of::<i128>() + size_of::<K>())?,
            )
            .ok()?;
        let mut heads = Vec::with_capacity(keys.len());
        heads.push(0);
        heads.extend(
            keys.windows(2)
                .enumerate()
                .filter(|(_, p)| p[0] != p[1])
                .map(|(i, _)| (i + 1) as u32),
        );
        (heads.len() <= keys.len() / 2).then_some((heads, charge))
    }
    let (heads, charge) = goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Date32, TimestampMicros] {
        match key.as_ref() {
            #(Vector::Flat(FlatVector::Kind { values, nulls: None }) => starts(values.as_slice(), pool),)*
            _ => None,
        }
    })?;
    let max = 10_u128.pow(u32::from(*precision));
    let ends = heads
        .iter()
        .skip(1)
        .map(|&i| i as usize)
        .chain(Some(values.len()));
    let mut sums = MutableBuffer::with_capacity(heads.len());
    for (&start, end) in heads.iter().zip(ends) {
        // A restored group may already be near an accumulator limit. A folded
        // run must reach both of its extreme prefixes at one of its endpoints.
        let mut sum = 0_i128;
        let mut lo = 0;
        let mut hi = 0;
        for &value in &values[start as usize..end] {
            sum = sum.checked_add(value)?;
            lo = lo.min(sum);
            hi = hi.max(sum);
        }
        if lo < sum.min(0) || hi > sum.max(0) || sum.unsigned_abs() >= max {
            return None;
        }
        sums.push(sum);
    }
    let sums = Vector::Flat(FlatVector::Decimal128 {
        values: sums.freeze(),
        precision: *precision,
        scale: *scale,
        nulls: None,
    });
    Some((Arc::new(key.take(&heads)), Some(Arc::new(sums)), charge))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interleaved_majority_preserves_cold_rows_and_wide_integer_state() {
        let schema = Schema::new(vec![Field::new("v", DataType::Int32, true)]);
        let specs = Arc::new(
            [goose_ir::sum(goose_ir::col("v")), goose_ir::count_star()]
                .iter()
                .map(|expr| AggSpec::from_expr(expr, &schema).unwrap())
                .collect(),
        );
        let keys = |with_null: bool| {
            let values = (0..512)
                .map(|i| {
                    if with_null && i == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(if i % 7 < 5 { -9 } else { i % 41 })
                    }
                })
                .collect::<Vec<_>>();
            Vector::from_scalars(&DataType::Int64, &values).unwrap()
        };
        let args = |null: bool| {
            let vals = (0..512)
                .map(|i| {
                    if null && i == 0 {
                        ScalarValue::Null(DataType::Int32)
                    } else {
                        ScalarValue::Int32(if i % 2 == 0 { i32::MAX } else { i32::MIN })
                    }
                })
                .collect::<Vec<_>>();
            [
                filtered::Argument::Ordinary(Some(Arc::new(
                    Vector::from_scalars(&DataType::Int32, &vals).unwrap(),
                ))),
                filtered::Argument::Ordinary(None),
            ]
        };
        let expected = (0..512).filter(|i| i % 7 >= 5).collect::<Vec<_>>();
        let sum: i128 = (0..512)
            .filter(|i| i % 7 < 5)
            .map(|i| i128::from(if i % 2 == 0 { i32::MAX } else { i32::MIN }))
            .sum();
        let make = |prior| {
            let mut local =
                AdaptiveState::<I64KeyStore>::new_local(&DataType::Int64, Arc::clone(&specs));
            let AdaptiveState::Local { table, .. } = &mut local else {
                unreachable!()
            };
            let group =
                table.find_or_insert(-9, goose_ir::hash::hash_u64((-9_i64) as u64)) as usize;
            let TypedAccCol::SumI64 { sums, .. } = &mut table.accs.cols[0] else {
                unreachable!()
            };
            sums[group] = prior;
            DriverAggState::I64(local)
        };
        for (prior, key_null, arg_null, budget, folds) in [
            (i128::from(i64::MAX), false, false, 16_384, true),
            (i128::MAX - 1, false, false, 16_384, false),
            (0, true, false, 16_384, false),
            (0, false, true, 16_384, false),
            (0, false, false, 32, false),
        ] {
            let mut state = make(prior);
            let mut rows = Vec::new();
            let mut charge = MemoryReservation::new(Some(MemoryPool::new(budget)), "test");
            assert_eq!(
                fold_majority(
                    &mut state,
                    &keys(key_null),
                    &args(arg_null),
                    &mut rows,
                    &mut charge
                )
                .is_some(),
                folds
            );
            let DriverAggState::I64(AdaptiveState::Local { table, .. }) = state else {
                unreachable!()
            };
            let [
                TypedAccCol::SumI64 { sums, has_val },
                TypedAccCol::Count(count),
            ] = &table.accs.cols[..]
            else {
                unreachable!()
            };
            if folds {
                assert_eq!(rows, expected);
                assert_eq!(
                    (sums[0], has_val[0], count[0]),
                    (prior + sum, 1, (512 - rows.len()) as u64)
                );
            } else {
                assert!(rows.is_empty());
                assert_eq!((sums[0], has_val[0], count[0]), (prior, 0, 0));
            }
        }
    }

    #[test]
    fn decimal_run_compression_checks_width_and_preserves_revisits() {
        let keys = (0..96)
            .map(|i| ScalarValue::Int32(i / 8 % 3))
            .collect::<Vec<_>>();
        let key = Arc::new(Vector::from_scalars(&DataType::Int32, &keys).unwrap());
        for (precision, expected) in [(1, false), (18, true), (38, false)] {
            let ty = DataType::Decimal(precision, 0);
            let values = vec![ScalarValue::Decimal128(9, precision, 0); 96];
            let arg = Some(Arc::new(Vector::from_scalars(&ty, &values).unwrap()));
            let schema = Schema::new(vec![Field::new("x", ty.clone(), false)]);
            let spec = AggSpec::from_expr(&goose_ir::sum(goose_ir::col("x")), &schema).unwrap();
            let fold = |pool| {
                decimal_sum(
                    std::slice::from_ref(&key),
                    std::slice::from_ref(&arg),
                    std::slice::from_ref(&spec),
                    Some(pool),
                )
            };
            let pool = MemoryPool::unbounded();
            if let Some((out, Some(sums), charge)) = fold(pool.clone()) {
                assert!(expected);
                assert_eq!(out.len(), 12);
                for row in 0..out.len() {
                    assert_eq!(out.get_scalar(row), ScalarValue::Int32((row % 3) as i32));
                    assert_eq!(
                        sums.get_scalar(row),
                        ScalarValue::Decimal128(72, precision, 0)
                    );
                }
                assert!(charge.bytes() > 0);
            } else {
                assert!(!expected);
            }
            assert_eq!(pool.reserved_bytes(), 0);
            assert!(fold(MemoryPool::new(1)).is_none());
            let mut mixed = vec![ScalarValue::Decimal128(0, precision, 0); 96];
            mixed[0] = ScalarValue::Decimal128(1, precision, 0);
            mixed[1] = ScalarValue::Decimal128(-1, precision, 0);
            let arg = Some(Arc::new(Vector::from_scalars(&ty, &mixed).unwrap()));
            assert!(decimal_sum(std::slice::from_ref(&key), &[arg], &[spec], Some(pool)).is_none());
        }
    }
}
