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

use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::MutableBitmap;
use goose_vector::Vector;

use super::*;
use crate::operators::tests::scalar_batch;

#[test]
fn direct_index_budget_tracks_headroom() {
    let mib = 1024 * 1024;
    let pool = MemoryPool::new(1024 * mib);
    assert_eq!(direct_memory_budget_from_pool(Some(&pool)), 512 * mib);
    let mut other = MemoryReservation::new(Some(pool.clone()), "other join");
    other.try_grow(896 * mib).unwrap();
    assert_eq!(direct_memory_budget_from_pool(Some(&pool)), 64 * mib);
    for unbounded in [None, Some(MemoryPool::new(usize::MAX))] {
        assert_eq!(
            direct_memory_budget_from_pool(unbounded.as_ref()),
            lookup::DEFAULT_MAX_DIRECT_BYTES
        );
    }
}

fn assert_unmatched_probe_rows(rows: &[ScalarValue]) {
    assert_eq!(rows.len(), 3);
    assert!(rows.contains(&ScalarValue::Float64(2.5)));
    assert!(rows.contains(&ScalarValue::Null(DataType::Float64)));
    assert!(rows.contains(&ScalarValue::Float64(5.0)));
}

#[test]
fn duplicate_build_keys_share_a_distinct_sized_filter_budget() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Utf8, false),
    ]));
    let n = 16_384;
    let ints = (0..n)
        .map(|i| ScalarValue::Int64((i % 3) as i64 * 1_000_000))
        .collect::<Vec<_>>();
    let strings = (0..n)
        .map(|i| ScalarValue::Utf8(format!("s{}", i % 3)))
        .collect::<Vec<_>>();
    let batch = scalar_batch(schema.clone(), &[&ints, &strings]);
    let pool = MemoryPool::new(4 * 1024 * 1024);
    let mut ht = HashJoinTable::build_with_drivers_and_pool(
        vec![batch],
        schema,
        &[col("a"), col("b")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
        4,
        Some(pool.clone()),
        &[],
    )
    .unwrap();
    let base = pool.reserved_bytes();
    let a = ht
        .build_runtime_filter_at(0, "a", &DataType::Int64, 0.1)
        .unwrap();
    let b = ht
        .build_runtime_filter_at(1, "b", &DataType::Utf8, 0.1)
        .unwrap();
    assert_eq!(a.allocated_bytes(), 512);
    assert_eq!(b.allocated_bytes(), 516);
    assert_eq!(
        pool.reserved_bytes() - base,
        a.allocated_bytes() + b.allocated_bytes()
    );
    ht.rf_memory_budget = a.allocated_bytes() + b.allocated_bytes();
    assert!(
        ht.build_runtime_filter_at(0, "a", &DataType::Int64, 1.0)
            .is_none()
    );
    let range = ht
        .build_runtime_filter_at(0, "a", &DataType::Int64, 0.5)
        .unwrap();
    assert_eq!(range.allocated_bytes(), 0);
    drop((ht, a, b));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn sparse_integer_membership_reserves_exact_storage_and_falls_back_with_less_room() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let min = i64::MIN;
    let mut keys = (0..1200i64)
        .map(|i| ScalarValue::Int64(min + i * 256))
        .collect::<Vec<_>>();
    keys.push(ScalarValue::Null(DataType::Int64));
    keys.push(ScalarValue::Int64(min));
    let batch = scalar_batch(schema.clone(), &[&keys]);
    let pool = MemoryPool::new(4 * 1024 * 1024);
    let make_table = || {
        HashJoinTable::build_with_drivers_and_pool(
            vec![batch.clone()],
            schema.clone(),
            &[col("k")],
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
            2,
            Some(pool.clone()),
            &[],
        )
        .unwrap()
    };
    let mut table = make_table();
    table.rf_memory_budget = 16 * 1024;
    let initial = pool.reserved_bytes();
    let rf = table
        .build_runtime_filter("probe", &DataType::Int64, 0.01)
        .unwrap();
    assert!(rf.is_exact());
    assert_eq!(pool.reserved_bytes() - initial, rf.allocated_bytes());
    let probes = [
        Some(min),
        Some(min + 1),
        Some(min + 63),
        Some(min + 64),
        Some(min + 255),
        Some(min + 256),
        Some(min + 1199 * 256),
        Some(i64::MAX),
        None,
    ]
    .map(|v| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
    let probes = Vector::from_scalars(&DataType::Int64, &probes).unwrap();
    assert_eq!(rf.eval_on_vector(&probes, None).to_indices(), [0, 5, 6]);
    drop((rf, table));
    assert_eq!(pool.reserved_bytes(), 0);
    let mut table = make_table();
    table.rf_memory_budget = 4096;
    let fallback = table
        .build_runtime_filter("probe", &DataType::Int64, 0.01)
        .unwrap();
    assert!(!fallback.is_exact());
    assert!(fallback.allocated_bytes() <= table.rf_memory_budget);
    let nonnull = fallback
        .eval_on_vector(&batch.columns[0], None)
        .to_indices();
    assert_eq!(nonnull.len(), keys.len() - 1);
    assert!(!nonnull.contains(&1200));
}

#[test]
fn sparse_row_group_keys_share_the_filter_reservation_and_degrade_to_bloom() {
    let dt = DataType::Int64;
    let schema = Arc::new(Schema::new(vec![Field::new("k", dt.clone(), true)]));
    let mut values: Vec<_> = (0..150)
        .map(|v| ScalarValue::Int64(v * 1_000_000))
        .collect();
    values.extend([ScalarValue::Int64(0), ScalarValue::Null(dt.clone())]);
    let batch = scalar_batch(schema.clone(), &[&values]);
    let pool = MemoryPool::new(4 * 1024 * 1024);
    let bloom = goose_vector::BloomFilter::estimated_bytes(150);
    let sidecar = values.len() * size_of::<i64>();
    for (budget, admitted) in [(bloom + sidecar, true), (bloom + sidecar - 1, false)] {
        let mut table = HashJoinTable::build_with_drivers_and_pool(
            vec![batch.clone()],
            schema.clone(),
            &[col("k")],
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
            1,
            Some(pool.clone()),
            &[],
        )
        .unwrap();
        table.rf_memory_budget = budget;
        let initial = pool.reserved_bytes();
        let filter = table.build_runtime_filter("probe", &dt, 0.01).unwrap();
        assert_eq!(
            filter.sorted_integer_keys(&dt).map(<[_]>::len),
            admitted.then_some(150)
        );
        assert_eq!(
            filter.allocated_bytes(),
            if admitted { bloom + sidecar } else { bloom }
        );
        assert_eq!(pool.reserved_bytes() - initial, filter.allocated_bytes());
        drop((filter, table));
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn selective_integer_filter_keeps_all_build_keys_at_half_capacity() {
    let dt = DataType::Int64;
    let schema = Arc::new(Schema::new(vec![Field::new("k", dt.clone(), true)]));
    let mut values: Vec<_> = (0..1800)
        .map(|i| ScalarValue::Int64(i * 1_000_003))
        .collect();
    values.extend([ScalarValue::Int64(0), ScalarValue::Null(dt.clone())]);
    let batch = scalar_batch(schema.clone(), &[&values]);
    for (budget, expected_bytes) in [(2048, 2048), (2047, 0)] {
        let pool = MemoryPool::new(4 << 20);
        let mut table = HashJoinTable::build_with_drivers_and_pool(
            vec![batch.clone()],
            schema.clone(),
            &[col("k")],
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
            1,
            Some(pool.clone()),
            &[],
        )
        .unwrap();
        table.rf_memory_budget = budget;
        let initial = pool.reserved_bytes();
        let filter = table.build_runtime_filter("probe", &dt, 0.1).unwrap();
        assert_eq!(filter.allocated_bytes(), expected_bytes);
        assert_eq!(pool.reserved_bytes() - initial, expected_bytes);
        let selected = filter.eval_on_vector(&batch.columns[0], None).to_indices();
        assert_eq!(selected, (0..(values.len() - 1) as u32).collect::<Vec<_>>());
        if expected_bytes > 0 {
            let probes: Vec<_> = (0..1800)
                .map(|i| ScalarValue::Int64(i * 1_000_003 + 1))
                .collect();
            let probes = Vector::from_scalars(&dt, &probes).unwrap();
            assert!(filter.eval_on_vector(&probes, None).to_indices().len() < 180);
        }
    }
}

#[test]
fn dense_unfiltered_keys_skip_large_membership_filter_when_bloom_cannot_fit() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let keys: Vec<i64> = (0..=524_288).collect();
    let column = Vector::Flat(FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from(keys),
        nulls: None,
    });
    let batch = RowVector::new(schema.clone(), vec![Arc::new(column)]).unwrap();
    let mut table = HashJoinTable::build(
        vec![batch],
        schema,
        &[col("k")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    table.rf_memory_budget = 128 * 1024;
    assert!(
        table
            .build_runtime_filter_at(0, "k", &DataType::Int64, 0.90)
            .is_none()
    );
    assert_eq!(table.rf_reservation.lock().bytes(), 0);
    let filtered = table
        .build_runtime_filter_at(0, "k", &DataType::Int64, 0.5)
        .unwrap();
    assert!(filtered.is_exact());
    assert!(filtered.allocated_bytes() > 64 * 1024);
}

#[test]
fn typed_exact_filters_guard_build_duplicates_scales_and_selected_rows() {
    for ty in [DataType::Decimal(7, 2), DataType::TimestampMicros] {
        let val = |x: i64| match ty {
            DataType::Decimal(p, s) => ScalarValue::Decimal128(x.into(), p, s),
            _ => ScalarValue::TimestampMicros(x),
        };
        let vals = [val(-2), val(-2), ScalarValue::Null(ty.clone()), val(5)];
        let schema = Arc::new(Schema::new(vec![Field::new("key", ty.clone(), true)]));
        let batch = scalar_batch(schema, &[&vals]);
        let build = |b, kind, target| {
            HashJoinTable::try_build_exact_rf_only(
                &[b],
                &col("key"),
                kind,
                "probe",
                target,
                0.2,
                &OperatorMetrics::new_arc(),
            )
            .unwrap()
        };
        assert!(build(batch.clone(), JoinType::Inner, &ty).is_none());
        let selected = batch.take(&[1, 2, 3]);
        for (b, kind) in [
            (batch.clone(), JoinType::LeftSemi),
            (selected, JoinType::Inner),
        ] {
            let rf = build(b, kind, &ty).unwrap();
            let mut probes = vals.to_vec();
            probes.push(val(-1));
            assert_eq!(
                rf.eval_on_vector(&Vector::from_scalars(&ty, &probes).unwrap(), None)
                    .to_indices(),
                [0, 1, 3]
            );
        }
        assert!(build(batch, JoinType::LeftSemi, &DataType::Decimal(7, 3)).is_none());
    }
    let ty = DataType::Decimal(25, 2);
    let vals = [
        ScalarValue::Decimal128(1, 25, 2),
        ScalarValue::Decimal128(10i128.pow(20), 25, 2),
    ];
    let keys = Vector::from_scalars(&ty, &vals).unwrap().to_flat();
    assert!(
        goose_vector::RuntimeFilter::from_key_vectors("d", &ty, std::slice::from_ref(&keys))
            .is_none()
    );
    let rf = goose_vector::RuntimeFilter::from_key_vectors("d", &DataType::Decimal(7, 2), &[keys])
        .unwrap();
    assert_eq!(
        rf.to_zone_map_expr(),
        col("d").eq(lit(ScalarValue::Decimal128(1, 7, 2)))
    );
}

#[test]
fn mixed_numeric_probe_keeps_build_row_ids_and_join_semantics() {
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("build_key", DataType::Int64, true),
        Field::new("payload", DataType::Int64, false),
    ]));
    let probe_schema = Arc::new(Schema::new(vec![Field::new(
        "probe_key",
        DataType::Float64,
        true,
    )]));
    let probe = scalar_batch(
        Arc::clone(&probe_schema),
        &[&[
            ScalarValue::Float64(2.0),
            ScalarValue::Float64(2.5),
            ScalarValue::Null(DataType::Float64),
            ScalarValue::Float64(5.0),
        ]],
    );
    let build_key = [col("build_key")];
    let probe_key = [col("probe_key")];
    let residual = lit(ScalarValue::Boolean(true));

    for high_key in [3, i64::MAX] {
        let build = scalar_batch(
            Arc::clone(&build_schema),
            &[
                &[
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(high_key),
                ],
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(11),
                    ScalarValue::Int64(12),
                    ScalarValue::Int64(13),
                ],
            ],
        );

        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
        ] {
            let table = HashJoinTable::build(
                vec![build.clone()],
                Arc::clone(&build_schema),
                &build_key,
                join_type,
                None,
                OperatorMetrics::new_arc(),
            )
            .unwrap();
            let output = if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                Arc::clone(&probe_schema)
            } else {
                Arc::new(probe_schema.merge(&build_schema))
            };
            for residual in [None, Some(&residual)] {
                let rows = table
                    .probe(&probe, &probe_key, residual, &output, None)
                    .unwrap()
                    .unwrap();
                if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                    assert!(rows.selection.is_some());
                }
                let rows = rows.compact();
                match join_type {
                    JoinType::Inner | JoinType::Right | JoinType::Left | JoinType::Full => {
                        let mut matched = Vec::new();
                        let mut unmatched = Vec::new();
                        for row in 0..rows.num_rows {
                            if let ScalarValue::Int64(payload) = rows.column(2).get_scalar(row) {
                                assert_eq!(
                                    rows.column(0).get_scalar(row),
                                    ScalarValue::Float64(2.0)
                                );
                                matched.push(payload);
                            } else {
                                unmatched.push(rows.column(0).get_scalar(row));
                            }
                        }
                        matched.sort_unstable();
                        assert_eq!(matched, [11, 12]);
                        if matches!(join_type, JoinType::Left | JoinType::Full) {
                            assert_unmatched_probe_rows(&unmatched);
                        } else {
                            assert!(unmatched.is_empty());
                        }
                    }
                    JoinType::LeftSemi => {
                        assert_eq!(rows.num_rows, 1);
                        assert_eq!(rows.column(0).get_scalar(0), ScalarValue::Float64(2.0));
                    }
                    JoinType::LeftAnti => {
                        let vals: Vec<_> = (0..rows.num_rows)
                            .map(|r| rows.column(0).get_scalar(r))
                            .collect();
                        assert_unmatched_probe_rows(&vals);
                    }
                    _ => unreachable!(),
                }
            }
            if matches!(join_type, JoinType::Right | JoinType::Full) {
                let matched: Vec<_> = table
                    .matched_build
                    .iter()
                    .map(|v| v.load(std::sync::atomic::Ordering::Relaxed))
                    .collect();
                assert_eq!(matched, [false, true, true, false]);
            }
        }
    }
}

#[test]
fn parallel_hash_join_build_direct_hashed_duplicates_and_exact_rf() {
    use goose_ir::Field;
    use goose_ir::col;
    use goose_vector::AlignedBuffer;
    use goose_vector::StringViewBuilder;

    let n: usize = 131_072 + 12_345;
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let probe_schema = Arc::new(Schema::new(vec![Field::new("pk", DataType::Int64, false)]));
    let out_schema = Arc::new(probe_schema.merge(&build_schema));

    // Build 4 multi-batch inputs with inline StringViews (<= 12 bytes) to trigger parallel
    // concat + build
    let make_batches = |key_fn: &dyn Fn(usize) -> i64, mixed_strings: bool| -> Vec<RowVector> {
        let chunk = n.div_ceil(4);
        (0..4)
            .map(|c| {
                let start = c * chunk;
                let end = (start + chunk).min(n);
                let len = end - start;
                let keys: Vec<i64> = (start..end).map(key_fn).collect();
                let mut sb = StringViewBuilder::with_capacity(len);
                for i in start..end {
                    if mixed_strings && i % 2 == 0 {
                        sb.append_str(&format!("out-of-line row {i:08}"));
                    } else {
                        sb.append_str(&format!("T#{}", i % 97));
                    }
                }
                RowVector::new_with_rows(
                    Arc::clone(&build_schema),
                    vec![
                        Arc::new(Vector::Flat(FlatVector::Int64 {
                            values: AlignedBuffer::from(keys),
                            nulls: None,
                        })),
                        Arc::new(Vector::Flat(sb.finish())),
                    ],
                    len,
                )
                .unwrap()
            })
            .collect()
    };

    // 1. Dense unique keys (span = 2*n <= 4*n -> parallel DirectInt unique + parallel exact RF)
    let dense_batches = make_batches(&|i| (i as i64) * 2 + 1, false);
    let rf_only = HashJoinTable::try_build_exact_rf_only(
        &dense_batches,
        &col("k"),
        JoinType::Inner,
        "pk",
        &DataType::Int64,
        0.5,
        &OperatorMetrics::new_arc(),
    )
    .unwrap()
    .expect("unique dense keys should produce parallel exact RF");
    assert!(rf_only.is_exact());

    let ht_direct = HashJoinTable::build(
        dense_batches,
        Arc::clone(&build_schema),
        &[col("k")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert!(ht_direct.index.as_ref().unwrap().is_unique_direct());
    let rf_direct = ht_direct
        .build_runtime_filter("pk", &DataType::Int64, 0.5)
        .expect("parallel DirectInt exact RF");
    assert!(rf_direct.is_exact());

    let probe_keys = vec![1i64, 2, 3, (n as i64 - 1) * 2 + 1, (n as i64) * 2 + 5];
    let probe = RowVector::new_with_rows(
        Arc::clone(&probe_schema),
        vec![Arc::new(Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from(probe_keys),
            nulls: None,
        }))],
        5,
    )
    .unwrap();
    let res = ht_direct
        .probe(&probe, &[col("pk")], None, &out_schema, None)
        .unwrap()
        .unwrap();
    assert_eq!(res.num_rows, 3);
    assert_eq!(res.column(0).get_scalar(0), ScalarValue::Int64(1));
    assert_eq!(res.column(2).get_scalar(0), ScalarValue::Utf8("T#0".into()));

    // 2. Dense keys with duplicates -> parallel DirectInt fallback to chained `next` and
    //    `try_build_exact_rf_only` returns None for Inner, Some for LeftSemi!
    let dup_batches = make_batches(&|i| (i / 2) as i64 + 10, false);
    assert!(
        HashJoinTable::try_build_exact_rf_only(
            &dup_batches,
            &col("k"),
            JoinType::Inner,
            "pk",
            &DataType::Int64,
            0.5,
            &OperatorMetrics::new_arc(),
        )
        .unwrap()
        .is_none()
    );
    assert!(
        HashJoinTable::try_build_exact_rf_only(
            &dup_batches,
            &col("k"),
            JoinType::LeftSemi,
            "pk",
            &DataType::Int64,
            0.5,
            &OperatorMetrics::new_arc(),
        )
        .unwrap()
        .is_some()
    );

    let ht_dup = HashJoinTable::build(
        dup_batches,
        Arc::clone(&build_schema),
        &[col("k")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert!(
        ht_dup.index.as_ref().unwrap().is_direct_int()
            && !ht_dup.index.as_ref().unwrap().is_unique_direct()
    );
    let probe_dup = RowVector::new_with_rows(
        Arc::clone(&probe_schema),
        vec![Arc::new(Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from(vec![10i64, 15, 999_999_999]),
            nulls: None,
        }))],
        3,
    )
    .unwrap();
    let res_dup = ht_dup
        .probe(&probe_dup, &[col("pk")], None, &out_schema, None)
        .unwrap()
        .unwrap();
    assert_eq!(res_dup.num_rows, 4);

    // 3. Wide and duplicated keys use the parallel hashed chains. Mixed string
    // widths require preserving distinct backing buffers across build batches.
    let sparse_key = |i| ((i / 2) as i64) * 1_000 + 7;
    let sparse_batches = make_batches(&sparse_key, true);
    let ht_hashed = HashJoinTable::build(
        sparse_batches,
        Arc::clone(&build_schema),
        &[col("k")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert!(!ht_hashed.index.as_ref().unwrap().is_direct_int());
    let probe_sparse = RowVector::new_with_rows(
        Arc::clone(&probe_schema),
        vec![Arc::new(Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from(vec![7i64, 1007, 1008, sparse_key(n - 1)]),
            nulls: None,
        }))],
        4,
    )
    .unwrap();
    let res_sparse = ht_hashed
        .probe(&probe_sparse, &[col("pk")], None, &out_schema, None)
        .unwrap()
        .unwrap();
    let actual: std::collections::BTreeSet<_> = (0..res_sparse.num_rows)
        .map(|row| res_sparse.column(2).get_scalar(row))
        .collect();
    let expected = [
        ScalarValue::Utf8("out-of-line row 00000000".into()),
        ScalarValue::Utf8("T#1".into()),
        ScalarValue::Utf8("out-of-line row 00000002".into()),
        ScalarValue::Utf8("T#3".into()),
        ScalarValue::Utf8(format!("out-of-line row {:08}", n - 1)),
    ]
    .into_iter()
    .collect();
    assert_eq!(res_sparse.num_rows, 5);
    assert_eq!(actual, expected);
}

#[test]
fn parallel_exact_filter_respects_selections_nulls_and_span_boundary() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let min = i64::MIN;
    let max_small = min + 32 * 1024 * 8 - 1;
    let batch_with_key = |key| {
        let n = 65_537;
        let mut keys = vec![ScalarValue::Null(DataType::Int64); n];
        keys[0] = ScalarValue::Int64(key);
        keys[n - 1] = ScalarValue::Int64(i64::MAX);
        let batch = scalar_batch(Arc::clone(&schema), &[&keys]);
        let mut selected = MutableBitmap::new_all_set(n);
        selected.set_val(n - 1, false);
        batch.with_selection(goose_vector::SelectivityVector::from_bitmap(
            selected.freeze(),
        ))
    };
    let make_rf = |hi| {
        HashJoinTable::try_build_exact_rf_only(
            &[batch_with_key(min), batch_with_key(hi)],
            &col("k"),
            JoinType::Inner,
            "pk",
            &DataType::Int64,
            0.5,
            &OperatorMetrics::new_arc(),
        )
        .unwrap()
    };
    let filter = make_rf(max_small).unwrap();
    assert!(filter.is_exact());
    let probes = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(min),
            ScalarValue::Int64(min + 1),
            ScalarValue::Int64(max_small),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Null(DataType::Int64),
        ],
    )
    .unwrap();
    assert_eq!(filter.eval_on_vector(&probes, None).to_indices(), [0, 2]);
    // Sparse 2-key spans above the cache-sized allowance
    // must decline exact bitset allocation to prevent adversarial 4 MiB blowup.
    assert!(make_rf(max_small + 1).is_none());
    assert!(make_rf(min + goose_vector::EXACT_BITSET_MAX_SPAN as i64).is_none());
}

#[test]
fn exact_elision_can_replace_a_larger_hash_lookup() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let keys: Vec<_> = (0..8193).map(|k| ScalarValue::Int64(k * 128)).collect();
    let batch = scalar_batch(schema, &[&keys]);
    let filter = HashJoinTable::try_build_exact_rf_only(
        &[batch],
        &col("k"),
        JoinType::Inner,
        "pk",
        &DataType::Int64,
        0.1,
        &OperatorMetrics::new_arc(),
    )
    .unwrap()
    .unwrap();
    assert!(filter.is_exact());
    assert_eq!(filter.allocated_bytes(), 131_080);
    let probe = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(128),
            ScalarValue::Int64(129),
            ScalarValue::Int64(8192 * 128),
        ],
    )
    .unwrap();
    assert_eq!(filter.eval_on_vector(&probe, None).to_indices(), [0, 2]);
}

#[test]
fn exact_join_elision_respects_the_query_filter_budget() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
    // 600,000 populated 64-bit words span more than the default 4 MiB bitset.
    let keys = (0..600_000)
        .map(|i| i * 64 - 20_000_000)
        .collect::<Vec<i32>>();
    let column = Vector::Flat(FlatVector::Int32 {
        values: goose_vector::AlignedBuffer::from(keys),
        nulls: None,
    });
    let batch = RowVector::new(schema, vec![Arc::new(column)]).unwrap();
    for (mib, admitted) in [(64, false), (256, true)] {
        let pool = MemoryPool::new(mib * 1024 * 1024);
        let mut charge = MemoryReservation::new(Some(pool.clone()), "RuntimeFilter");
        let filter = HashJoinTable::try_build_reserved_exact_rf(
            std::slice::from_ref(&batch),
            &col("k"),
            JoinType::LeftSemi,
            "pk",
            &DataType::Int32,
            0.5,
            &OperatorMetrics::new_arc(),
            &mut charge,
        )
        .unwrap();
        assert_eq!(filter.is_some(), admitted);
        if let Some(filter) = filter {
            assert_eq!(charge.bytes(), 600_000 * 8);
            assert_eq!(pool.reserved_bytes(), filter.allocated_bytes());
            let probes = Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(-20_000_000),
                    ScalarValue::Int32(-19_999_999),
                    ScalarValue::Int32(18_399_936),
                    ScalarValue::Null(DataType::Int32),
                ],
            )
            .unwrap();
            assert_eq!(filter.eval_on_vector(&probes, None).to_indices(), [0, 2]);
        } else {
            assert_eq!(charge.bytes(), 0);
        }
        drop(charge);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn sparse_adversarial_keys_avoid_direct_int_and_giant_bitset() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = scalar_batch(
        Arc::clone(&schema),
        &[&[ScalarValue::Int64(0), ScalarValue::Int64(262_144)]],
    );
    let ht = HashJoinTable::build(
        vec![batch],
        schema,
        &[col("k")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert!(
        !ht.index.as_ref().unwrap().is_direct_int(),
        "2 adversarial keys spanning 262_144 must use hashed lookup, not direct slots"
    );
    // Runtime filter for 2 keys spanning 262_144 must fall back to Bloom (not exact bitset).
    let rf = ht
        .build_runtime_filter("pk", &DataType::Int64, 0.01)
        .unwrap();
    assert!(!rf.is_exact());
}

#[test]
fn negative_keys_with_nulls_use_direct_lookup_and_probe_chunks_skewed_and_cross_joins() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let neg_build = scalar_batch(
        Arc::clone(&schema),
        &[&[
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(-50),
            ScalarValue::Int64(-10),
            ScalarValue::Int64(5),
        ]],
    );
    let neg_ht = HashJoinTable::build(
        vec![neg_build],
        Arc::clone(&schema),
        &[col("k")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert!(
        neg_ht.index.as_ref().unwrap().is_direct_int(),
        "negative keys with NULLs and small span must use direct-array lookup"
    );

    // Skewed inner join: 200 build rows with key 7 x 60 probe rows with key 7 = 12,000 rows,
    // emitted in <= 4,096-row chunks.
    let build_skew = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 200))],
    )
    .unwrap();
    let probe_skew = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(Vector::new_constant(ScalarValue::Int64(7), 60))],
    )
    .unwrap();
    let skew_ht = HashJoinTable::build(
        vec![build_skew],
        Arc::clone(&schema),
        &[col("k")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let out_schema = Arc::new(schema.merge(&schema));
    let chunks = skew_ht
        .probe_chunks(&probe_skew, &[col("k")], None, &out_schema, None, 4_096)
        .unwrap();
    assert_eq!(chunks.len(), 3);
    assert!(chunks.iter().all(|c| c.num_rows <= 4_096));
    assert_eq!(chunks.iter().map(|c| c.num_rows).sum::<usize>(), 12_000);

    // Cross join: 100 x 100 = 10,000 rows emitted in <= 4,096-row chunks.
    let build_cross = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(Vector::new_constant(ScalarValue::Int64(1), 100))],
    )
    .unwrap();
    let probe_cross = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(Vector::new_constant(ScalarValue::Int64(2), 100))],
    )
    .unwrap();
    let cross_ht = HashJoinTable::build(
        vec![build_cross],
        Arc::clone(&schema),
        &[],
        JoinType::Cross,
        None,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let cross_chunks = cross_ht
        .probe_chunks(&probe_cross, &[], None, &out_schema, None, 4_096)
        .unwrap();
    assert_eq!(cross_chunks.len(), 3);
    assert!(cross_chunks.iter().all(|c| c.num_rows <= 4_096));
    assert_eq!(
        cross_chunks.iter().map(|c| c.num_rows).sum::<usize>(),
        10_000
    );
}

#[test]
fn cross_join_probe_excludes_downstream_emit_time_from_wall_ns() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let out_schema = Arc::new(schema.merge(&schema));
    let build = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(Vector::new_constant(ScalarValue::Int64(1), 2))],
    )
    .unwrap();
    let probe = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(Vector::new_constant(ScalarValue::Int64(2), 2))],
    )
    .unwrap();
    let metrics = OperatorMetrics::new_arc();
    let ht = HashJoinTable::build(
        vec![build],
        Arc::clone(&schema),
        &[],
        JoinType::Cross,
        None,
        Arc::clone(&metrics),
    )
    .unwrap();
    let before = metrics.snapshot().wall_time_ns;
    let spec = super::ProbeSpec {
        probe_keys: &[],
        residual_filter: None,
        output_schema: &out_schema,
        output_projection: None,
        batch_size: 4_096,
    };
    let mut scratch = JoinProbeScratch::default();
    let mut rows = 0usize;
    ht.probe_with_scratch(&probe, &spec, &mut scratch, |batch| {
        std::thread::sleep(std::time::Duration::from_millis(40));
        rows += batch.num_rows;
        Ok(())
    })
    .unwrap();
    assert_eq!(rows, 4);
    let probe_wall_ns = metrics.snapshot().wall_time_ns.saturating_sub(before);
    assert!(
        probe_wall_ns < 20_000_000,
        "cross join wall_ns ({probe_wall_ns} ns) should exclude 40ms downstream emit"
    );
}

#[test]
fn exact_rf_visits_constant_and_dictionary_batches_with_sparse_selection_in_small_pool() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let phys_rows = 32_768usize;
    let dict_vals = Arc::new(Vector::Flat(FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from_slice(&[10, 20, 30, 40]),
        nulls: None,
    }));
    let raw_indices: Vec<u32> = (0..phys_rows).map(|i| (i % 4) as u32).collect();
    let indices = goose_vector::AlignedBuffer::from_slice(&raw_indices);
    let dict_vec = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
        indices,
        values: dict_vals,
        nulls: None,
    }));
    let const_vec = Arc::new(Vector::new_constant(ScalarValue::Int64(50), phys_rows));

    let sparse_sel = |picked: &[usize]| {
        let mut mb = goose_vector::MutableBitmap::new_all_unset(phys_rows);
        for &r in picked {
            mb.set(r);
        }
        goose_vector::SelectivityVector::from_bitmap(mb.freeze())
    };
    let dict_batch = RowVector::new(Arc::clone(&schema), vec![Arc::clone(&dict_vec)])
        .unwrap()
        .with_selection(sparse_sel(&[0, 1, 2]));
    let const_batch = RowVector::new(Arc::clone(&schema), vec![Arc::clone(&const_vec)])
        .unwrap()
        .with_selection(sparse_sel(&[100]));
    let batches = vec![dict_batch, const_batch];

    // Tiny bounded pool: far smaller than flattening all 65,536 physical i64 rows (~512 KiB).
    let pool = crate::MemoryPool::new(64 * 1024);
    let metrics = OperatorMetrics::new_arc();
    let mut charge = crate::memory_pool::MemoryReservation::new(Some(pool.clone()), "rf");
    let inner_rf = HashJoinTable::try_build_reserved_exact_rf(
        &batches,
        &col("k"),
        JoinType::Inner,
        "k",
        &DataType::Int64,
        0.1,
        &metrics,
        &mut charge,
    )
    .unwrap()
    .expect("unique sparse constant+dict keys should build exact bitset");
    assert!(inner_rf.is_exact());
    assert!(charge.bytes() <= 64);

    // Selecting two rows from the constant batch introduces a duplicate: Inner rejects and releases
    // charge, while LeftSemi still succeeds.
    let dup_batches = vec![
        RowVector::new(Arc::clone(&schema), vec![dict_vec])
            .unwrap()
            .with_selection(sparse_sel(&[0, 1])),
        RowVector::new(Arc::clone(&schema), vec![const_vec])
            .unwrap()
            .with_selection(sparse_sel(&[5, 9])),
    ];
    let mut dup_charge = crate::memory_pool::MemoryReservation::new(Some(pool.clone()), "rf");
    let inner_dup = HashJoinTable::try_build_reserved_exact_rf(
        &dup_batches,
        &col("k"),
        JoinType::Inner,
        "k",
        &DataType::Int64,
        0.1,
        &metrics,
        &mut dup_charge,
    )
    .unwrap();
    assert!(inner_dup.is_none());
    assert_eq!(dup_charge.bytes(), 0);

    let mut semi_charge = crate::memory_pool::MemoryReservation::new(Some(pool.clone()), "rf");
    let semi_rf = HashJoinTable::try_build_reserved_exact_rf(
        &dup_batches,
        &col("k"),
        JoinType::LeftSemi,
        "k",
        &DataType::Int64,
        0.1,
        &metrics,
        &mut semi_charge,
    )
    .unwrap()
    .expect("LeftSemi tolerates duplicate constant rows");
    assert!(semi_rf.is_exact());
    assert!(semi_charge.bytes() <= 64);

    // Short outer dictionary pointing into a 1M-row constant inner vector must not materialize
    // the inner vector on either pass, and must honor outer nulls and sparse selection.
    let huge_inner = Arc::new(Vector::new_constant(ScalarValue::Int64(77), 1_000_000));
    let mut outer_nulls = goose_vector::MutableBitmap::new_all_set(2);
    outer_nulls.unset(1);
    let nested_dict = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(&[999_999, 0]),
        values: huge_inner,
        nulls: Some(outer_nulls.freeze()),
    }));
    let nested_batch = RowVector::new(Arc::clone(&schema), vec![nested_dict]).unwrap();
    let mut nested_charge = crate::memory_pool::MemoryReservation::new(Some(pool), "rf");
    let nested_rf = HashJoinTable::try_build_reserved_exact_rf(
        &[nested_batch],
        &col("k"),
        JoinType::Inner,
        "k",
        &DataType::Int64,
        0.1,
        &metrics,
        &mut nested_charge,
    )
    .unwrap()
    .expect("short outer dict over huge constant inner must succeed without materializing inner");
    assert!(nested_rf.is_exact());
    assert!(matches!(
        nested_rf.kind,
        goose_vector::RuntimeFilterKind::Int64 {
            min: 77,
            max: 77,
            exact_bitset: Some(ref set),
            ..
        } if set.cardinality() == 1
    ));
    assert!(nested_charge.bytes() <= 64);
}

#[test]
fn empty_runtime_filters_preserve_logical_types() {
    for dt in [
        DataType::Date32,
        DataType::TimestampMicros,
        DataType::Decimal(15, 2),
    ] {
        let schema = Arc::new(Schema::new(vec![Field::new("k", dt.clone(), true)]));
        let empty_ht = HashJoinTable::build(
            vec![],
            Arc::clone(&schema),
            &[col("k")],
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let rf = empty_ht.build_runtime_filter_at(0, "k", &dt, 0.1).unwrap();
        assert!(matches!(rf.kind, goose_vector::RuntimeFilterKind::Empty));
        assert_eq!(rf.logical_type(), Some(&dt));

        let null_batch = RowVector::new(
            Arc::clone(&schema),
            vec![Arc::new(Vector::new_null(dt.clone(), 4))],
        )
        .unwrap();
        let null_ht = HashJoinTable::build(
            vec![null_batch],
            schema,
            &[col("k")],
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let null_rf = null_ht.build_runtime_filter_at(0, "k", &dt, 0.1).unwrap();
        assert!(matches!(
            null_rf.kind,
            goose_vector::RuntimeFilterKind::Empty
        ));
        assert_eq!(null_rf.logical_type(), Some(&dt));
    }
}

#[test]
fn typed_exact_rf_respects_pool_memory_budget() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        DataType::TimestampMicros,
        false,
    )]));
    let rows = 200_000;
    let bloom_bytes = goose_vector::BloomFilter::estimated_bytes(rows);
    let tight_pool = crate::MemoryPool::new(8 * 1024 * 1024);
    let generous_pool = crate::MemoryPool::new(32 * 1024 * 1024);
    assert!(
        bloom_bytes > super::rf_memory_budget_from_pool(Some(&tight_pool))
            && bloom_bytes <= super::rf_memory_budget_from_pool(Some(&generous_pool)),
        "expected bloom estimate ({bloom_bytes}) between tight and generous pool RF budgets"
    );

    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(Vector::new_constant(
            ScalarValue::TimestampMicros(42),
            rows,
        ))],
    )
    .unwrap();
    let metrics = OperatorMetrics::new_arc();
    let mut tight_charge = crate::memory_pool::MemoryReservation::new(Some(tight_pool), "rf");
    let tight = HashJoinTable::try_build_reserved_exact_rf(
        std::slice::from_ref(&batch),
        &col("k"),
        JoinType::LeftSemi,
        "k",
        &DataType::TimestampMicros,
        0.1,
        &metrics,
        &mut tight_charge,
    )
    .unwrap();
    assert!(
        tight.is_none(),
        "typed exact RF must respect the bounded pool RF budget"
    );

    let mut generous_charge = crate::memory_pool::MemoryReservation::new(Some(generous_pool), "rf");
    let generous = HashJoinTable::try_build_reserved_exact_rf(
        &[batch],
        &col("k"),
        JoinType::LeftSemi,
        "k",
        &DataType::TimestampMicros,
        0.1,
        &metrics,
        &mut generous_charge,
    )
    .unwrap();
    assert!(generous.is_some());

    // Bloom estimate passes the 8 MiB pool budget (262,144 B), while the actual
    // exact bitset for 100,000 TimestampMicros keys spaced by 32 requires 400,000 B.
    let spaced_rows = 100_000usize;
    let pool_8m = crate::MemoryPool::new(8 * 1024 * 1024);
    let budget_8m = super::rf_memory_budget_from_pool(Some(&pool_8m));
    assert_eq!(budget_8m, 262_144);
    assert!(
        goose_vector::BloomFilter::estimated_bytes(spaced_rows) <= budget_8m,
        "Bloom estimate should pass the 8 MiB pool RF budget"
    );
    let spaced_values: Vec<i64> = (0..spaced_rows).map(|i| (i as i64) * 32).collect();
    let spaced_batch = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(Vector::Flat(FlatVector::TimestampMicros {
            values: goose_vector::AlignedBuffer::from(spaced_values),
            nulls: None,
        }))],
    )
    .unwrap();
    let mut spaced_tight_charge = crate::memory_pool::MemoryReservation::new(Some(pool_8m), "rf");
    let spaced_tight = HashJoinTable::try_build_reserved_exact_rf(
        std::slice::from_ref(&spaced_batch),
        &col("k"),
        JoinType::LeftSemi,
        "k",
        &DataType::TimestampMicros,
        0.1,
        &metrics,
        &mut spaced_tight_charge,
    )
    .unwrap();
    assert!(
        spaced_tight.is_none(),
        "exact bitset requiring 400,000 B must fall back when pool RF budget is 262,144 B"
    );
    assert_eq!(
        spaced_tight_charge.bytes(),
        0,
        "rejected typed exact RF must release its reservation"
    );

    let pool_16m = crate::MemoryPool::new(16 * 1024 * 1024);
    let budget_16m = super::rf_memory_budget_from_pool(Some(&pool_16m));
    let mut spaced_ok_charge = crate::memory_pool::MemoryReservation::new(Some(pool_16m), "rf");
    let spaced_ok = HashJoinTable::try_build_reserved_exact_rf(
        &[spaced_batch],
        &col("k"),
        JoinType::LeftSemi,
        "k",
        &DataType::TimestampMicros,
        0.1,
        &metrics,
        &mut spaced_ok_charge,
    )
    .unwrap()
    .expect("exact bitset requiring 400,000 B fits inside 16 MiB pool RF budget");
    assert!(spaced_ok.is_exact());
    assert!(spaced_ok.allocated_bytes() <= budget_16m);
    assert_eq!(spaced_ok_charge.bytes(), spaced_ok.allocated_bytes());
}

mod multikey_rf_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    use crate::ExecutionConfig;
    use crate::ExecutionContext;
    use crate::OperatorMetrics;
    use crate::PhysicalPlan;
    use crate::execute_physical_plan;
    use crate::operators::hash_join::HashJoinTable;
    use crate::operators::tests::scalar_batch;

    #[test]
    fn multikey_runtime_filters_preserve_pairs_duplicates_dates_and_nulls() {
        let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        let mut make_scan =
            |name: &str, int: &str, date: &str, keys: &[i32], dates: &[Option<i32>]| {
                let schema = Schema::new(vec![
                    Field::new(int, DataType::Int32, false),
                    Field::new(date, DataType::Date32, true),
                ]);
                let dates = dates
                    .iter()
                    .map(|d| d.map_or(ScalarValue::Null(DataType::Date32), ScalarValue::Date32))
                    .collect::<Vec<_>>();
                let keys = keys
                    .iter()
                    .copied()
                    .map(ScalarValue::Int32)
                    .collect::<Vec<_>>();
                let batch = scalar_batch(Arc::new(schema.clone()), &[&keys, &dates]);
                cat.insert(
                    name.into(),
                    Arc::new(MemoryTableSource::new(
                        name,
                        schema.clone(),
                        vec![batch.clone()],
                    )),
                );
                (
                    PhysicalPlan::Scan {
                        spec: TableScanSpec::new(name, schema),
                    },
                    batch,
                )
            };
        let (left, _) = make_scan(
            "probe",
            "k",
            "d",
            &[1, 1, 2, 2, 3],
            &[Some(10), Some(11), Some(10), Some(11), None],
        );
        let (right, build) = make_scan(
            "build",
            "b",
            "z",
            &[1, 1, 2, 3],
            &[Some(11), Some(11), Some(10), None],
        );
        let schema = left.schema();
        let join = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            schema: schema.clone(),
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            on: vec![(col("k"), col("b")), (col("d"), col("z"))],
            filter: None,
            null_equals_null: Vec::new(),
            output_projection: Some((vec![0, 1], vec![])),
        };
        let config = ExecutionConfig::default();
        let (batches, profile) =
            execute_physical_plan(&join, &ExecutionContext::local(&config, &cat)).unwrap();
        let rows = RowVector::concat(Arc::new(schema), &batches).unwrap();
        let mut pairs = (0..rows.num_rows)
            .map(|i| rows.get_row(i))
            .collect::<Vec<_>>();
        pairs.sort();
        assert_eq!(
            pairs,
            vec![
                vec![ScalarValue::Int32(1), ScalarValue::Date32(11)],
                vec![ScalarValue::Int32(1), ScalarValue::Date32(11)],
                vec![ScalarValue::Int32(2), ScalarValue::Date32(10)]
            ]
        );
        let tree = profile.format_tree();
        assert!(
            tree.contains("RuntimeFilterExec ([k, d])") && !tree.contains("elided-exact-rf"),
            "{tree}"
        );
        let keys = [col("b"), col("z")];
        let ht = HashJoinTable::build(
            vec![build.clone()],
            build.schema.clone(),
            &keys,
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        assert!(
            ht.build_runtime_filter_at(1, "d", &DataType::Date32, 1.)
                .unwrap()
                .is_date32()
        );
        assert!(
            ht.build_runtime_filter_at(1, "integer", &DataType::Int32, 1.)
                .is_none()
        );
        let exact = HashJoinTable::try_build_exact_rf_only(
            &[build],
            &col("z"),
            JoinType::LeftSemi,
            "d",
            &DataType::Date32,
            0.5,
            &OperatorMetrics::new_arc(),
        )
        .unwrap()
        .unwrap();
        assert!(exact.is_exact() && exact.is_date32());

        // Multi-key integer columns emit exact bitsets per key even with repeated values.
        let rf0 = ht
            .build_runtime_filter_at(0, "k", &DataType::Int32, 0.2)
            .unwrap();
        let rf1 = ht
            .build_runtime_filter_at(1, "d", &DataType::Date32, 0.2)
            .unwrap();
        assert!(rf0.is_exact());
        assert!(rf1.is_exact() && rf1.is_date32());
        let probe_dates = Vector::from_scalars(
            &DataType::Date32,
            &[
                ScalarValue::Date32(9),
                ScalarValue::Date32(10),
                ScalarValue::Date32(11),
                ScalarValue::Date32(12),
            ],
        )
        .unwrap();
        assert_eq!(rf1.eval_on_vector(&probe_dates, None).to_indices(), [1, 2]);
    }

    #[test]
    fn residual_bound_rf_prunes_theta_join_and_handles_edges() {
        use goose_ir::BinaryOp;
        use goose_ir::Expr;
        use goose_vector::RuntimeFilterKind;

        let build_schema = Arc::new(Schema::new(vec![
            Field::new("b_key", DataType::Int64, false),
            Field::new("b_qty", DataType::Int64, true),
            Field::new("b_nulls", DataType::Int32, true),
            Field::new("b_min", DataType::Int32, false),
        ]));
        let build_batch = scalar_batch(
            Arc::clone(&build_schema),
            &[
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                ],
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Int64(100),
                ],
                &[
                    ScalarValue::Null(DataType::Int32),
                    ScalarValue::Null(DataType::Int32),
                    ScalarValue::Null(DataType::Int32),
                ],
                &[
                    ScalarValue::Int32(i32::MIN),
                    ScalarValue::Int32(i32::MIN),
                    ScalarValue::Int32(i32::MIN),
                ],
            ],
        );

        let ht = HashJoinTable::build(
            vec![build_batch.clone()],
            Arc::clone(&build_schema),
            &[col("b_key")],
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
        )
        .unwrap();

        // CAST(inv_qty AS BIGINT) < cs_qty (max=100) => inv_qty <= 99
        let rf_lt = ht
            .build_residual_bound_rf(1, BinaryOp::Lt, "inv_qty", &DataType::Int32)
            .unwrap();
        assert_eq!(
            rf_lt.kind,
            RuntimeFilterKind::Int32 {
                min: i32::MIN,
                max: 99,
                exact_bitset: None,
                bloom: None,
            }
        );
        let rf_gt = ht
            .build_residual_bound_rf(1, BinaryOp::Gt, "inv_qty", &DataType::Int32)
            .unwrap();
        assert_eq!(
            rf_gt.kind,
            RuntimeFilterKind::Int32 {
                min: 11,
                max: i32::MAX,
                exact_bitset: None,
                bloom: None,
            }
        );
        // All-NULL build column => Empty RF (no probe row can satisfy inequality).
        let rf_all_null = ht
            .build_residual_bound_rf(2, BinaryOp::LtEq, "inv_qty", &DataType::Int32)
            .unwrap();
        assert_eq!(rf_all_null.kind, RuntimeFilterKind::Empty);
        // Impossible bound: probe_i32 < i32::MIN => Empty RF.
        let rf_impossible = ht
            .build_residual_bound_rf(3, BinaryOp::Lt, "inv_qty", &DataType::Int32)
            .unwrap();
        assert_eq!(rf_impossible.kind, RuntimeFilterKind::Empty);
        // Vacuous bound: probe_i32 >= i32::MIN => None.
        assert!(
            ht.build_residual_bound_rf(3, BinaryOp::GtEq, "inv_qty", &DataType::Int32)
                .is_none()
        );

        // Left join must never push build-to-probe residual bounds.
        let ht_left = HashJoinTable::build(
            vec![build_batch],
            build_schema,
            &[col("b_key")],
            JoinType::Left,
            None,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        assert!(
            ht_left
                .build_residual_bound_rf(1, BinaryOp::Lt, "inv_qty", &DataType::Int32)
                .is_none()
        );

        // End-to-end theta join with CAST(inv_qty AS BIGINT) < cs_qty emits runtime filter
        // on inv_qty and produces exact rows.
        let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        let inv_schema = Schema::new(vec![
            Field::new("inv_item", DataType::Int64, false),
            Field::new("inv_qty", DataType::Int32, true),
        ]);
        let inv_batch = scalar_batch(
            Arc::new(inv_schema.clone()),
            &[
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                ],
                &[
                    ScalarValue::Int32(5),
                    ScalarValue::Int32(10),
                    ScalarValue::Int32(500),
                    ScalarValue::Null(DataType::Int32),
                ],
            ],
        );
        cat.insert(
            "inv".into(),
            Arc::new(MemoryTableSource::new(
                "inv",
                inv_schema.clone(),
                vec![inv_batch],
            )),
        );
        let cs_schema = Schema::new(vec![
            Field::new("cs_item", DataType::Int64, false),
            Field::new("cs_qty", DataType::Int64, false),
        ]);
        let cs_batch = scalar_batch(
            Arc::new(cs_schema.clone()),
            &[
                &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
                &[ScalarValue::Int64(10), ScalarValue::Int64(10)],
            ],
        );
        cat.insert(
            "cs".into(),
            Arc::new(MemoryTableSource::new(
                "cs",
                cs_schema.clone(),
                vec![cs_batch],
            )),
        );
        let join_schema = inv_schema.merge(&cs_schema);
        let filter = Expr::BinaryExpr {
            left: Box::new(Expr::Cast {
                expr: Box::new(col("inv_qty")),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Lt,
            right: Box::new(col("cs_qty")),
            data_type: DataType::Boolean,
        };
        let join = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            schema: join_schema.clone(),
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("inv", inv_schema),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("cs", cs_schema),
            }),
            join_type: JoinType::Inner,
            on: vec![(col("inv_item"), col("cs_item"))],
            filter: Some(filter),
            null_equals_null: Vec::new(),
            output_projection: None,
        };
        let cfg = ExecutionConfig::default();
        let (batches, profile) =
            execute_physical_plan(&join, &ExecutionContext::local(&cfg, &cat)).unwrap();
        let out = RowVector::concat(Arc::new(join_schema), &batches).unwrap();
        assert_eq!(out.num_rows, 1);
        assert_eq!(out.get_row(0)[1], ScalarValue::Int32(5));
        let root = profile.root.as_ref().unwrap();
        let producer = root.rf_meta.join_id;
        assert_ne!(producer, 0);
        let applied = &root.children[0].rf_meta.applied_producer_join_ids;
        assert!(applied.contains(&producer), "{root:?}");
        assert!(applied.iter().all(|id| *id == producer));
        assert!(
            profile.format_tree().contains("inv_qty"),
            "{}",
            profile.format_tree()
        );
    }

    #[test]
    fn right_join_advisory_rf_and_hashed_u64_probe_match_all_join_types() {
        let l_schema = Arc::new(Schema::new(vec![
            Field::new("lk0", DataType::Int64, true),
            Field::new("lk1", DataType::Int64, true),
            Field::new("lv", DataType::Int32, false),
        ]));
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("rk0", DataType::Int64, true),
            Field::new("rk1", DataType::Int64, true),
            Field::new("rv", DataType::Int32, false),
        ]));
        let l_batch = scalar_batch(
            Arc::clone(&l_schema),
            &[
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Int64(999),
                    ScalarValue::Null(DataType::Int64),
                ],
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                ],
                &[
                    ScalarValue::Int32(100),
                    ScalarValue::Int32(200),
                    ScalarValue::Int32(300),
                    ScalarValue::Int32(400),
                ],
            ],
        );
        let r_batch = scalar_batch(
            Arc::clone(&r_schema),
            &[
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(30),
                    ScalarValue::Null(DataType::Int64),
                ],
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(3),
                    ScalarValue::Int64(1),
                ],
                &[
                    ScalarValue::Int32(10),
                    ScalarValue::Int32(11),
                    ScalarValue::Int32(30),
                    ScalarValue::Int32(40),
                ],
            ],
        );

        let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        cat.insert(
            "l".into(),
            Arc::new(MemoryTableSource::new(
                "l",
                (*l_schema).clone(),
                vec![l_batch.clone()],
            )),
        );
        cat.insert(
            "r".into(),
            Arc::new(MemoryTableSource::new(
                "r",
                (*r_schema).clone(),
                vec![r_batch.clone()],
            )),
        );

        let cfg = ExecutionConfig::default().with_batch_size(2);
        for (jt, expected_rows) in [
            (JoinType::Inner, 2usize),
            (JoinType::Left, 5),
            (JoinType::Right, 4),
            (JoinType::Full, 7),
            (JoinType::LeftSemi, 1),
            (JoinType::LeftAnti, 3),
        ] {
            let out_schema = if matches!(jt, JoinType::LeftSemi | JoinType::LeftAnti) {
                (*l_schema).clone()
            } else {
                l_schema.merge(&r_schema)
            };
            let plan = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                schema: out_schema.clone(),
                left: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("l", (*l_schema).clone()),
                }),
                right: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("r", (*r_schema).clone()),
                }),
                join_type: jt,
                on: vec![(col("lk0"), col("rk0")), (col("lk1"), col("rk1"))],
                filter: None,
                null_equals_null: Vec::new(),
                output_projection: None,
            };
            let (batches, profile) =
                execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &cat)).unwrap();
            let total: usize = batches.iter().map(|b| b.active_rows()).sum();
            assert_eq!(total, expected_rows, "join_type={jt:?}");
            if jt == JoinType::Right {
                assert!(
                    profile.format_tree().contains("RuntimeFilterExec"),
                    "{}",
                    profile.format_tree()
                );
            }
        }

        let ht_right = HashJoinTable::build(
            vec![r_batch],
            r_schema,
            &[col("rk0"), col("rk1")],
            JoinType::Right,
            None,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        assert!(
            ht_right
                .build_runtime_filter_at(0, "lk0", &DataType::Int64, 0.2)
                .is_some()
        );
    }
}

#[test]
fn failed_hash_index_build_returns_the_collector_charge() {
    use crate::memory_pool::estimate_batches_bytes;

    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let keys = (0..512).map(ScalarValue::Int64).collect::<Vec<_>>();
    let column = Arc::new(Vector::from_scalars(&DataType::Int64, &keys).unwrap());
    let batches = vec![RowVector::new(schema.clone(), vec![column]).unwrap()];
    let bytes = estimate_batches_bytes(&batches);
    let pool = MemoryPool::new(bytes);
    let mut collector = MemoryReservation::new(Some(pool.clone()), "TestCollector");
    collector.try_grow(bytes).unwrap();

    let result = HashJoinTable::build_with_input_charge(
        batches.clone(),
        schema,
        &[col("k")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
        1,
        Some(pool.clone()),
        Some(&mut collector),
        &[],
    );
    let error = result
        .err()
        .expect("index must exceed the remaining budget");
    assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(collector.bytes(), bytes);
    assert_eq!(pool.reserved_bytes(), bytes);
    assert_eq!(
        batches[0].column(0).get_scalar(511),
        ScalarValue::Int64(511)
    );
    drop(collector);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn parallel_direct_lookup_matches_single_worker_for_unique_duplicate_and_nullable_keys() {
    let n = 70_000usize;
    let probe_vals: Vec<ScalarValue> = (0..1024i64)
        .map(|i| ScalarValue::Int64(i * 137))
        .chain([ScalarValue::Int64(-1), ScalarValue::Null(DataType::Int64)])
        .collect();
    let probe_vec = Vector::from_scalars(&DataType::Int64, &probe_vals)
        .unwrap()
        .to_flat();

    let cases: [(&str, Vec<ScalarValue>); 3] = [
        (
            "unique_sparse",
            (0..n).map(|i| ScalarValue::Int64((i as i64) * 2)).collect(),
        ),
        (
            "duplicate_fallback",
            (0..n)
                .map(|i| ScalarValue::Int64(((i % 35_000) as i64) * 2))
                .collect(),
        ),
        (
            "nullable_unique",
            (0..n)
                .map(|i| {
                    if i % 11 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64((i as i64) * 2)
                    }
                })
                .collect(),
        ),
    ];

    for (name, build_vals) in cases {
        let build_flat = Vector::from_scalars(&DataType::Int64, &build_vals)
            .unwrap()
            .to_flat();
        let seq = Lookup::build_with_budget(vec![build_flat.clone()], n, 1, 16 << 20).unwrap();
        for workers in [3usize, 4] {
            let par =
                Lookup::build_with_budget(vec![build_flat.clone()], n, workers, 16 << 20).unwrap();
            assert_eq!(
                seq.unique_direct_info().is_some(),
                par.unique_direct_info().is_some(),
                "{name} workers={workers}"
            );
            let (mut a64, mut a128) = (Vec::new(), Vec::new());
            let (mut b64, mut b128) = (Vec::new(), Vec::new());
            let p_seq = seq.probe(
                std::slice::from_ref(&probe_vec),
                probe_vals.len(),
                (&mut a64, &mut a128),
            );
            let p_par = par.probe(
                std::slice::from_ref(&probe_vec),
                probe_vals.len(),
                (&mut b64, &mut b128),
            );
            for row in 0..probe_vals.len() {
                let mut a = Vec::new();
                let mut b = Vec::new();
                p_seq.visit(row, |hit| {
                    a.push(hit);
                    true
                });
                p_par.visit(row, |hit| {
                    b.push(hit);
                    true
                });
                assert_eq!(a, b, "{name} workers={workers} row={row}");
            }
        }
    }
}

#[test]
fn parallel_sharded_and_atomic_lookup_match_single_worker() {
    let n = 135_000usize;
    let k0_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 97 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else if i % 19 == 0 {
                ScalarValue::Int64(7)
            } else {
                ScalarValue::Int64((i % 25_000) as i64)
            }
        })
        .collect();
    let k1_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 131 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else if i % 19 == 0 {
                ScalarValue::Int64(42)
            } else {
                ScalarValue::Int64(((i * 3) % 10_000) as i64)
            }
        })
        .collect();
    let k0 = Vector::from_scalars(&DataType::Int64, &k0_vals)
        .unwrap()
        .to_flat();
    let k1 = Vector::from_scalars(&DataType::Int64, &k1_vals)
        .unwrap()
        .to_flat();

    let probe_k0 = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(7),
            ScalarValue::Int64(1),
            ScalarValue::Int64(999_999),
            ScalarValue::Null(DataType::Int64),
        ],
    )
    .unwrap()
    .to_flat();
    let probe_k1 = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(42),
            ScalarValue::Int64(3),
            ScalarValue::Int64(999_999),
            ScalarValue::Int64(42),
        ],
    )
    .unwrap()
    .to_flat();
    let probe_keys = [probe_k0, probe_k1];

    let seq =
        Lookup::build_reserved(vec![k0.clone(), k1.clone()], n, 1, 0, &[], |_| Ok(())).unwrap();
    let (mut s64, mut s128) = (Vec::new(), Vec::new());
    let p_seq = seq.probe(&probe_keys, 4, (&mut s64, &mut s128));
    let expected: Vec<Vec<u32>> = (0..4)
        .map(|row| {
            let mut hits = Vec::new();
            p_seq.visit(row, |hit| {
                hits.push(hit);
                true
            });
            hits
        })
        .collect();
    assert!(!expected[0].is_empty());
    assert!(!expected[1].is_empty());
    assert!(expected[2].is_empty());
    assert!(expected[3].is_empty());

    // Sharded parallel path with both power-of-two and non-power-of-two driver counts.
    for workers in [3usize, 4] {
        let par =
            Lookup::build_reserved(vec![k0.clone(), k1.clone()], n, workers, 0, &[], |_| Ok(()))
                .unwrap();
        let (mut p64, mut p128) = (Vec::new(), Vec::new());
        let p_par = par.probe(&probe_keys, 4, (&mut p64, &mut p128));
        for (row, exp) in expected.iter().enumerate() {
            let mut got = Vec::new();
            p_par.visit(row, |hit| {
                got.push(hit);
                true
            });
            assert_eq!(&got, exp, "sharded workers={workers} row={row}");
        }
    }

    // Tight reserve callback denies the sharded workspace and exercises the parallel atomic
    // fallback.
    let mut retained_cap = None;
    let atomic = Lookup::build_reserved(vec![k0, k1], n, 4, 0, &[], |bytes| {
        if let Some(cap) = retained_cap {
            if bytes > cap {
                return Err(exn::Exn::new(ExecError::memory_limit_exceeded(
                    "decline sharded workspace",
                )));
            }
        } else {
            retained_cap = Some(bytes);
        }
        Ok(())
    })
    .unwrap();
    let (mut a64, mut a128) = (Vec::new(), Vec::new());
    let p_atomic = atomic.probe(&probe_keys, 4, (&mut a64, &mut a128));
    for (row, exp) in expected.iter().enumerate() {
        let mut got = Vec::new();
        p_atomic.visit(row, |hit| {
            got.push(hit);
            true
        });
        got.sort_unstable();
        let mut exp_sorted = exp.clone();
        exp_sorted.sort_unstable();
        assert_eq!(got, exp_sorted, "atomic fallback row={row}");
    }
}

#[test]
fn release_redundant_keys_drops_encoded_keys_shrinks_pool_and_preserves_probe() {
    let n = 2048usize;
    let pool = MemoryPool::new(64 * 1024 * 1024);

    // 1. Direct (dense unique single Int64 key)
    let direct_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let direct_batch = RowVector::new(
        direct_schema.clone(),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..n as i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..n as i64)
                        .map(|i| ScalarValue::Int64(i * 10))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    let mut direct_ht = HashJoinTable::build_with_input_charge(
        vec![direct_batch],
        direct_schema,
        &[col("k")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
        1,
        Some(pool.clone()),
        None,
        &[],
    )
    .unwrap();
    assert!(
        direct_ht
            .index
            .as_ref()
            .unwrap()
            .unique_direct_info()
            .is_some()
    );
    let before = direct_ht.pool_charge();
    direct_ht.release_redundant_keys(&[DataType::Int32]);
    assert!(direct_ht.pool_charge() < before);
    assert!(
        direct_ht
            .index
            .as_ref()
            .unwrap()
            .unique_direct_info()
            .is_some()
    );
    // Cross-type Int32 probe against Int64 Direct lookup still works after releasing keys.
    let probe_i32 = [Vector::from_scalars(
        &DataType::Int32,
        &[ScalarValue::Int32(7), ScalarValue::Int32(9999)],
    )
    .unwrap()
    .to_flat()];
    let (mut p64, mut p128) = (Vec::new(), Vec::new());
    let probe = direct_ht
        .index
        .as_ref()
        .unwrap()
        .probe(&probe_i32, 2, (&mut p64, &mut p128));
    let mut hits0 = Vec::new();
    probe.visit(0, |h| {
        hits0.push(h);
        true
    });
    let mut hits1 = Vec::new();
    probe.visit(1, |h| {
        hits1.push(h);
        true
    });
    assert_eq!(hits0, vec![7]);
    assert!(hits1.is_empty());
    drop(direct_ht);

    // 2. DomainU128 (wide multi-key Int64 + Int64)
    let wide_schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int64, false),
        Field::new("k1", DataType::Int64, false),
    ]));
    let wide_batch = RowVector::new(
        wide_schema.clone(),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..n as i64)
                        .map(|i| ScalarValue::Int64(i * 1_000_000_000_000))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..n as i64)
                        .map(|i| ScalarValue::Int64(i * 1_000_000_000_000 + 3))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    let mut wide_ht = HashJoinTable::build_with_input_charge(
        vec![wide_batch],
        wide_schema,
        &[col("k0"), col("k1")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
        1,
        Some(pool.clone()),
        None,
        &[],
    )
    .unwrap();
    let before = wide_ht.pool_charge();
    wide_ht.release_redundant_keys(&[DataType::Int64, DataType::Int64]);
    assert!(wide_ht.pool_charge() < before);
    let pk0 = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(42_000_000_000_000)])
        .unwrap()
        .to_flat();
    let pk1 = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(42_000_000_000_003)])
        .unwrap()
        .to_flat();
    let wide_probe = [pk0, pk1];
    let probe = wide_ht
        .index
        .as_ref()
        .unwrap()
        .probe(&wide_probe, 1, (&mut p64, &mut p128));
    let mut wide_hits = Vec::new();
    probe.visit(0, |h| {
        wide_hits.push(h);
        true
    });
    assert_eq!(wide_hits, vec![42]);
    drop(wide_ht);

    // 3. DomainU64 ShortUtf8 frees redundant keys; Generic (>16B Utf8) retains keys and charge.
    let utf8_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let short_utf8_batch = RowVector::new(
        utf8_schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..64)
                    .map(|i| ScalarValue::Utf8(format!("key_{i}")))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let mut short_ht = HashJoinTable::build_with_input_charge(
        vec![short_utf8_batch],
        utf8_schema.clone(),
        &[col("s")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
        1,
        Some(pool.clone()),
        None,
        &[],
    )
    .unwrap();
    let before = short_ht.pool_charge();
    short_ht.release_redundant_keys(&[DataType::Utf8]);
    assert!(short_ht.pool_charge() < before);
    let ps_short =
        Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("key_19".to_string())])
            .unwrap()
            .to_flat();
    let short_probe = [ps_short];
    let probe = short_ht
        .index
        .as_ref()
        .unwrap()
        .probe(&short_probe, 1, (&mut p64, &mut p128));
    let mut short_hits = Vec::new();
    probe.visit(0, |h| {
        short_hits.push(h);
        true
    });
    assert_eq!(short_hits, vec![19]);
    drop(short_ht);

    let long_utf8_batch = RowVector::new(
        utf8_schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..64)
                    .map(|i| ScalarValue::Utf8(format!("long_generic_key_value_{i:016}")))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let mut utf8_ht = HashJoinTable::build_with_input_charge(
        vec![long_utf8_batch],
        utf8_schema,
        &[col("s")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
        1,
        Some(pool.clone()),
        None,
        &[],
    )
    .unwrap();
    let before = utf8_ht.pool_charge();
    utf8_ht.release_redundant_keys(&[DataType::Utf8]);
    assert_eq!(utf8_ht.pool_charge(), before);
    let ps = Vector::from_scalars(
        &DataType::Utf8,
        &[ScalarValue::Utf8(format!(
            "long_generic_key_value_{:016}",
            19
        ))],
    )
    .unwrap()
    .to_flat();
    let utf8_probe = [ps];
    let probe = utf8_ht
        .index
        .as_ref()
        .unwrap()
        .probe(&utf8_probe, 1, (&mut p64, &mut p128));
    let mut utf8_hits = Vec::new();
    probe.visit(0, |h| {
        utf8_hits.push(h);
        true
    });
    assert_eq!(utf8_hits, vec![19]);
    drop(utf8_ht);

    // 4. Incompatible probe type (Int64 probe against Float64 DomainU64 Scalar build)
    // must retain keys so the linear cross-type fallback compares actual values.
    let f64_schema = Arc::new(Schema::new(vec![Field::new("f", DataType::Float64, false)]));
    let f64_batch = RowVector::new(
        f64_schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Float64,
                &[ScalarValue::Float64(1.0), ScalarValue::Float64(3.0)],
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let mut f64_ht = HashJoinTable::build_with_input_charge(
        vec![f64_batch],
        f64_schema,
        &[col("f")],
        JoinType::Inner,
        None,
        OperatorMetrics::new_arc(),
        1,
        Some(pool.clone()),
        None,
        &[],
    )
    .unwrap();
    let before = f64_ht.pool_charge();
    f64_ht.release_redundant_keys(&[DataType::Int64]);
    assert_eq!(f64_ht.pool_charge(), before);
    let probe_i64 = [Vector::from_scalars(
        &DataType::Int64,
        &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
    )
    .unwrap()
    .to_flat()];
    let probe = f64_ht
        .index
        .as_ref()
        .unwrap()
        .probe(&probe_i64, 2, (&mut p64, &mut p128));
    let mut hits0 = Vec::new();
    probe.visit(0, |h| {
        hits0.push(h);
        true
    });
    let mut hits1 = Vec::new();
    probe.visit(1, |h| {
        hits1.push(h);
        true
    });
    assert_eq!(hits0, vec![0]);
    assert!(hits1.is_empty());
    drop(f64_ht);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn existence_int_bitset_handles_semi_anti_nulls_selection_rf_and_fallbacks() {
    use goose_vector::Bitmap;
    use goose_vector::DictionaryVector;
    use goose_vector::SelectivityVector;

    // 1. Multi-batch parallel LeftSemi & LeftAnti on Int64 & Int32 with duplicates, negative keys,
    //    nulls, build/probe selections, and zero-copy LeftSemi RF.
    for (dt, probe_dt) in [
        (DataType::Int64, DataType::Int64),
        (DataType::Int32, DataType::Int32),
        (DataType::Int64, DataType::Int32),
        (DataType::Date32, DataType::Date32),
        (DataType::TimestampMicros, DataType::TimestampMicros),
    ] {
        let make_scalar = |t: &DataType, v: i64| match t {
            DataType::Int64 => ScalarValue::Int64(v),
            DataType::Int32 => ScalarValue::Int32(v as i32),
            DataType::Date32 => ScalarValue::Date32(v as i32),
            DataType::TimestampMicros => ScalarValue::TimestampMicros(v),
            _ => unreachable!(),
        };
        let build_schema = Arc::new(Schema::new(vec![Field::new("rk", dt.clone(), true)]));
        let probe_schema = Arc::new(Schema::new(vec![Field::new("lk", probe_dt.clone(), true)]));

        // 4 batches × 6,000 rows = 24,000 rows (>= 16,384 parallel threshold), heavy duplicates.
        let mut build_batches = Vec::new();
        let mut present = std::collections::HashSet::new();
        for bi in 0..4usize {
            let vals: Vec<ScalarValue> = (0..6000usize)
                .map(|i| {
                    if i % 17 == 0 {
                        ScalarValue::Null(dt.clone())
                    } else {
                        let k = ((bi * 1000 + (i % 2500)) as i64) * 2 - 2000;
                        make_scalar(&dt, k)
                    }
                })
                .collect();
            let col_vec = Arc::new(Vector::from_scalars(&dt, &vals).unwrap());
            let mut batch = RowVector::new(build_schema.clone(), vec![col_vec]).unwrap();
            if bi == 3 {
                let mask: Vec<bool> = (0..6000).map(|i| i % 2 == 0).collect();
                batch.selection = Some(SelectivityVector::from_bitmap(Bitmap::from_bools(&mask)));
            }
            for r in batch.active_indices() {
                match batch.column(0).get_scalar(r) {
                    ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => {
                        present.insert(v);
                    }
                    ScalarValue::Int32(v) | ScalarValue::Date32(v) => {
                        present.insert(i64::from(v));
                    }
                    _ => {}
                }
            }
            build_batches.push(batch);
        }

        let probe_raw: Vec<Option<i64>> = (-2010..=11_010i64)
            .step_by(7)
            .enumerate()
            .map(|(idx, v)| if idx % 13 == 0 { None } else { Some(v) })
            .collect();
        let probe_scalars: Vec<ScalarValue> = probe_raw
            .iter()
            .map(|opt| match opt {
                Some(v) => make_scalar(&probe_dt, *v),
                None => ScalarValue::Null(probe_dt.clone()),
            })
            .collect();
        let probe_vec = Arc::new(Vector::from_scalars(&probe_dt, &probe_scalars).unwrap());
        let mut probe_batch = RowVector::new(probe_schema.clone(), vec![probe_vec]).unwrap();
        let probe_mask: Vec<bool> = (0..probe_raw.len()).map(|i| i % 3 != 1).collect();
        probe_batch.selection = Some(SelectivityVector::from_bitmap(Bitmap::from_bools(
            &probe_mask,
        )));

        for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
            let pool = MemoryPool::new(64 << 20);
            let table = HashJoinTable::build_with_drivers_and_pool(
                build_batches.clone(),
                build_schema.clone(),
                &[col("rk")],
                join_type,
                Some(&[]),
                OperatorMetrics::new_arc(),
                4,
                Some(pool.clone()),
                &[],
            )
            .unwrap();
            assert!(
                table.index.as_ref().unwrap().int_bitset_info().is_some(),
                "expected IntBitset for {join_type:?} {dt:?}"
            );
            assert!(
                pool.reserved_bytes() < 16_384,
                "final bitset reservation should be tiny, got {}",
                pool.reserved_bytes()
            );

            // Check RF publication: LeftSemi publishes exact RF; LeftAnti publishes None.
            let rf = table.build_runtime_filter_at(0, "lk", &probe_dt, 0.2);
            if join_type == JoinType::LeftSemi {
                let rf = rf.expect("LeftSemi IntBitset must emit exact RF");
                assert!(rf.is_exact());
            } else {
                assert!(rf.is_none());
            }

            let expected: Vec<Option<i64>> = probe_raw
                .iter()
                .enumerate()
                .filter(|(i, _)| probe_mask[*i])
                .filter(|(_, opt)| {
                    let hit = opt.is_some_and(|v| present.contains(&v));
                    if join_type == JoinType::LeftAnti {
                        !hit
                    } else {
                        hit
                    }
                })
                .map(|(_, opt)| *opt)
                .collect();

            let mut scratch = JoinProbeScratch::default();
            let mut got = Vec::new();
            let spec = ProbeSpec {
                probe_keys: &[col("lk")],
                residual_filter: None,
                output_schema: &probe_schema,
                output_projection: None,
                batch_size: 4096,
            };
            table
                .probe_with_scratch(&probe_batch, &spec, &mut scratch, |out| {
                    for r in out.active_indices() {
                        got.push(match out.column(0).get_scalar(r) {
                            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Some(v),
                            ScalarValue::Int32(v) | ScalarValue::Date32(v) => Some(i64::from(v)),
                            ScalarValue::Null(_) => None,
                            other => panic!("unexpected scalar {other:?}"),
                        });
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                got, expected,
                "mismatch for {join_type:?} {dt:?}->{probe_dt:?}"
            );
        }
    }

    // 2. Dictionary probe key exercises Lookup::probe + Probe::visit fallback on IntBitset.
    let i64_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let b_vec = Arc::new(
        Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(10),
                ScalarValue::Int64(20),
                ScalarValue::Int64(30),
            ],
        )
        .unwrap(),
    );
    let b_batch = RowVector::new(i64_schema.clone(), vec![b_vec]).unwrap();
    let anti_table = HashJoinTable::build_with_drivers_and_pool(
        vec![b_batch],
        i64_schema.clone(),
        &[col("k")],
        JoinType::LeftAnti,
        Some(&[]),
        OperatorMetrics::new_arc(),
        2,
        None,
        &[],
    )
    .unwrap();
    assert!(
        anti_table
            .index
            .as_ref()
            .unwrap()
            .int_bitset_info()
            .is_some()
    );
    let dict_vals = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(10),
            ScalarValue::Int64(15),
            ScalarValue::Null(DataType::Int64),
        ],
    )
    .unwrap();
    let dict_indices = goose_vector::AlignedBuffer::from_slice(&[0u32, 1, 2, 1, 0, 1]);
    let dict_vec = Arc::new(Vector::Dictionary(DictionaryVector {
        indices: dict_indices,
        values: Arc::new(dict_vals),
        nulls: None,
    }));
    let dict_probe = RowVector::new(i64_schema.clone(), vec![dict_vec]).unwrap();
    let mut dict_got = Vec::new();
    let mut scratch = JoinProbeScratch::default();
    let spec = ProbeSpec {
        probe_keys: &[col("k")],
        residual_filter: None,
        output_schema: &i64_schema,
        output_projection: None,
        batch_size: 4096,
    };
    anti_table
        .probe_with_scratch(&dict_probe, &spec, &mut scratch, |out| {
            for r in out.active_indices() {
                dict_got.push(out.column(0).get_scalar(r));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        dict_got,
        vec![
            ScalarValue::Int64(15),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(15),
            ScalarValue::Int64(15),
        ]
    );

    // 3. All-null build produces Storage::Empty (zero bytes) + empty LeftSemi RF; sparse
    //    i64::MIN..i64::MAX falls back to general lookup; null_equals_null skips bitset.
    let null_batch = RowVector::new(
        i64_schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &vec![ScalarValue::Null(DataType::Int64); 8],
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let empty_semi = HashJoinTable::build_with_drivers_and_pool(
        vec![null_batch],
        i64_schema.clone(),
        &[col("k")],
        JoinType::LeftSemi,
        Some(&[]),
        OperatorMetrics::new_arc(),
        2,
        None,
        &[],
    )
    .unwrap();
    assert!(empty_semi.index.as_ref().unwrap().is_empty_storage());
    assert!(
        empty_semi
            .build_runtime_filter_at(0, "k", &DataType::Int64, 0.1)
            .is_some()
    );

    let sparse_batch = RowVector::new(
        i64_schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(i64::MIN), ScalarValue::Int64(i64::MAX)],
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let sparse_table = HashJoinTable::build_with_drivers_and_pool(
        vec![sparse_batch.clone()],
        i64_schema.clone(),
        &[col("k")],
        JoinType::LeftAnti,
        Some(&[]),
        OperatorMetrics::new_arc(),
        2,
        None,
        &[],
    )
    .unwrap();
    assert!(
        sparse_table
            .index
            .as_ref()
            .unwrap()
            .int_bitset_info()
            .is_none()
    );

    let null_safe_table = HashJoinTable::build_with_drivers_and_pool(
        vec![sparse_batch],
        i64_schema,
        &[col("k")],
        JoinType::LeftAnti,
        Some(&[]),
        OperatorMetrics::new_arc(),
        2,
        None,
        &[true],
    )
    .unwrap();
    assert!(
        null_safe_table
            .index
            .as_ref()
            .unwrap()
            .int_bitset_info()
            .is_none()
    );
}

#[test]
fn existence_int_bitset_budget_admits_wide_dense_domain_and_respects_guards() {
    let i64_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    // Single 16K-row chunk shallow-cloned across batches keeps test input allocation tiny (~128
    // KiB) while driving realistic SF100-scale active row counts (9.5M) over a 600M integer
    // span (~71.5 MiB).
    let chunk_vals: Vec<ScalarValue> = (1_i64..=16_384).map(ScalarValue::Int64).collect();
    let chunk_batch = RowVector::new(
        i64_schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int64, &chunk_vals).unwrap(),
        )],
    )
    .unwrap();
    let span: i64 = 600_000_000;
    let bounds_batch = RowVector::new(
        i64_schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(1), ScalarValue::Int64(1 + span)],
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let expected_bitset_bytes = ((span as usize) / 64 + 1) * std::mem::size_of::<u64>();
    assert!(
        expected_bitset_bytes > 64 * 1024 * 1024,
        "test domain must exceed the legacy 64 MiB cap"
    );

    let probe_batch = RowVector::new(
        i64_schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(42),
                    ScalarValue::Int64(16_385),
                    ScalarValue::Int64(span),
                    ScalarValue::Int64(1 + span),
                    ScalarValue::Int64(2 + span),
                    ScalarValue::Null(DataType::Int64),
                ],
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let probe_spec = ProbeSpec {
        probe_keys: &[col("k")],
        residual_filter: None,
        output_schema: &i64_schema,
        output_projection: None,
        batch_size: 4096,
    };
    let run_probe = |table: &HashJoinTable| {
        let mut got = Vec::new();
        let mut scratch = JoinProbeScratch::default();
        table
            .probe_with_scratch(&probe_batch, &probe_spec, &mut scratch, |out| {
                for r in out.active_indices() {
                    got.push(out.column(0).get_scalar(r));
                }
                Ok(())
            })
            .unwrap();
        got
    };
    let expected_hits = vec![
        ScalarValue::Int64(1),
        ScalarValue::Int64(42),
        ScalarValue::Int64(1 + span),
    ];

    // 1. Dense >64 MiB domain (9.5M active rows => density_cap ~76 MiB > 71.5 MiB) is admitted into
    //    IntBitset, accounts for the full bitset in MemoryPool reservation & peak_bytes, and probes
    //    identically.
    let mut dense_batches = vec![chunk_batch.clone(); 580];
    dense_batches.push(bounds_batch.clone());
    let wide_pool = MemoryPool::new(512 * 1024 * 1024);
    let wide_table = HashJoinTable::build_with_drivers_and_pool(
        dense_batches.clone(),
        i64_schema.clone(),
        &[col("k")],
        JoinType::LeftSemi,
        Some(&[]),
        OperatorMetrics::new_arc(),
        4,
        Some(wide_pool.clone()),
        &[],
    )
    .unwrap();
    assert!(
        wide_table
            .index
            .as_ref()
            .unwrap()
            .int_bitset_info()
            .is_some(),
        "dense 600M-span LeftSemi build should use IntBitset under DEFAULT_MAX_DIRECT_BYTES"
    );
    assert!(
        wide_pool.reserved_bytes() >= expected_bitset_bytes,
        "retained pool reservation ({}) must reflect the 71.5 MiB bitset ({expected_bitset_bytes})",
        wide_pool.reserved_bytes()
    );
    assert!(
        wide_pool.peak_bytes() >= expected_bitset_bytes,
        "pool peak_bytes ({}) must reflect the 71.5 MiB bitset ({expected_bitset_bytes})",
        wide_pool.peak_bytes()
    );
    assert_eq!(run_probe(&wide_table), expected_hits);
    drop(wide_table);
    assert_eq!(wide_pool.reserved_bytes(), 0);

    // 2. Sparse 600M domain (~1M rows => density_cap ~8 MiB << 71.5 MiB) is rejected by density_cap
    //    and falls back cleanly to general lookup.
    let mut sparse_batches = vec![chunk_batch.clone(); 61];
    sparse_batches.push(bounds_batch);
    let sparse_pool = MemoryPool::new(512 * 1024 * 1024);
    let sparse_table = HashJoinTable::build_with_drivers_and_pool(
        sparse_batches,
        i64_schema.clone(),
        &[col("k")],
        JoinType::LeftSemi,
        Some(&[]),
        OperatorMetrics::new_arc(),
        4,
        Some(sparse_pool.clone()),
        &[],
    )
    .unwrap();
    assert!(
        sparse_table
            .index
            .as_ref()
            .unwrap()
            .int_bitset_info()
            .is_none(),
        "sparse 600M-span build with ~1M rows must be rejected by density_cap"
    );
    assert_eq!(run_probe(&sparse_table), expected_hits);
    drop(sparse_table);
    assert_eq!(sparse_pool.reserved_bytes(), 0);

    // 3. Tight MemoryPool (128 MiB => max_direct_bytes = 64 MiB < 71.5 MiB) refuses IntBitset and
    //    triggers MemoryLimitExceeded cleanly (allowing build_one_join to Grace-spill) with zero
    //    leaked reservation.
    let tight_pool = MemoryPool::new(128 * 1024 * 1024);
    let tight_err = match HashJoinTable::build_with_drivers_and_pool(
        dense_batches,
        i64_schema,
        &[col("k")],
        JoinType::LeftSemi,
        Some(&[]),
        OperatorMetrics::new_arc(),
        4,
        Some(tight_pool.clone()),
        &[],
    ) {
        Ok(_) => panic!(
            "128 MiB pool must reject 71.5 MiB bitset via pool/2 guard and fail fallback build cleanly for Grace spill"
        ),
        Err(err) => err,
    };
    assert_eq!(tight_err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert_eq!(tight_pool.reserved_bytes(), 0);

    // 4. End-to-end execution through `build_one_join`: when a tight memory pool (`pool / 2`)
    //    rejects `IntBitset` and the fallback build hits `MemoryLimitExceeded`, `build_one_join`
    //    catches the error and completes via Grace hash-join spill with exact output parity.
    let e2e_span: i64 = 32_000_000; // ~3.81 MiB bitset
    let e2e_bounds = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)])),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(1), ScalarValue::Int64(1 + e2e_span)],
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let e2e_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    // 37 × 16,384 ≈ 606K rows => density_cap ≈ 4.6 MiB > 3.81 MiB bitset;
    // 6 MiB pool => max_direct_bytes ≈ 3 MiB < 3.81 MiB (rejects IntBitset, triggers Grace spill).
    let mut e2e_build_batches = vec![chunk_batch; 37];
    e2e_build_batches.push(e2e_bounds);
    let e2e_probe_batch = RowVector::new(
        e2e_schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(42),
                    ScalarValue::Int64(16_385),
                    ScalarValue::Int64(1 + e2e_span),
                    ScalarValue::Null(DataType::Int64),
                ],
            )
            .unwrap(),
        )],
    )
    .unwrap();
    let mut catalog: std::collections::HashMap<String, Arc<dyn goose_vector::TableSource>> =
        std::collections::HashMap::new();
    catalog.insert(
        "probe_t".to_string(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "probe_t",
            e2e_schema.as_ref().clone(),
            vec![e2e_probe_batch],
        )),
    );
    catalog.insert(
        "build_t".to_string(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "build_t",
            e2e_schema.as_ref().clone(),
            e2e_build_batches,
        )),
    );
    let plan = crate::planner::PhysicalPlan::HashJoin {
        left: Box::new(crate::planner::PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new("probe_t", e2e_schema.as_ref().clone()),
        }),
        right: Box::new(crate::planner::PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new("build_t", e2e_schema.as_ref().clone()),
        }),
        join_type: JoinType::LeftSemi,
        on: vec![(col("k"), col("k"))],
        null_equals_null: vec![false],
        filter: None,
        schema: e2e_schema.as_ref().clone(),
        output_projection: Some((vec![0], vec![])),
        build_side: Default::default(),
    };
    let spill_dir = std::env::temp_dir().join(format!(
        "goose_existence_bitset_grace_spill_{}",
        std::process::id()
    ));
    let _ = std::fs::create_dir_all(&spill_dir);
    let spill_cfg = crate::ExecutionConfig {
        num_drivers: 4,
        memory_limit_bytes: Some(6 * 1024 * 1024),
        ..Default::default()
    };
    let mut spill_ctx = crate::ExecutionContext::local(&spill_cfg, &catalog);
    spill_ctx.memory_pool = Some(MemoryPool::new(6 * 1024 * 1024));
    spill_ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(&spill_dir)));
    let (out_batches, profile) = crate::execute_physical_plan(&plan, &spill_ctx).unwrap();
    let mut got_e2e = Vec::new();
    for b in &out_batches {
        for r in b.active_indices() {
            match b.column(0).get_scalar(r) {
                ScalarValue::Int64(v) => got_e2e.push(v),
                other => panic!("unexpected scalar {other:?}"),
            }
        }
    }
    got_e2e.sort_unstable();
    assert_eq!(got_e2e, vec![1, 42, 1 + e2e_span]);
    assert!(
        profile.root.as_ref().unwrap().metrics.spilled_bytes > 0,
        "tight memory budget should complete via Grace hash-join spill"
    );
    let _ = std::fs::remove_dir_all(&spill_dir);
}

#[test]
fn hash_join_build_drains_input_columns_incrementally_and_preserves_all_key_modes() {
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;

    let build_schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("v0", DataType::Int64, false),
        Field::new("v1", DataType::Decimal(15, 2), false),
        Field::new("dead", DataType::Int64, false),
    ]));

    let make_batches = |with_selection: bool| {
        let mut batches = Vec::new();
        let mut weaks = Vec::new();
        for b in 0..8_i32 {
            let mut k0 = Vec::with_capacity(256);
            let mut k1 = Vec::with_capacity(256);
            let mut v0 = Vec::with_capacity(256);
            let mut v1 = Vec::with_capacity(256);
            let mut dead = Vec::with_capacity(256);
            for r in 0..256_i32 {
                let id = b * 256 + r;
                k0.push(ScalarValue::Int32(id));
                k1.push(ScalarValue::Int32(id * 3));
                v0.push(ScalarValue::Int64(i64::from(id) * 10));
                v1.push(ScalarValue::Decimal128(i128::from(id) * 100, 15, 2));
                dead.push(ScalarValue::Int64(-i64::from(id)));
            }
            let cols: Vec<Arc<Vector>> = vec![
                Arc::new(Vector::from_scalars(&DataType::Int32, &k0).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int32, &k1).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &v0).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Decimal(15, 2), &v1).unwrap()),
                Arc::new(Vector::from_scalars(&DataType::Int64, &dead).unwrap()),
            ];
            for c in &cols {
                weaks.push(Arc::downgrade(c));
            }
            let mut rv = RowVector::new(build_schema.clone(), cols).unwrap();
            if with_selection && b % 2 == 1 {
                let mask: Vec<bool> = (0..256).map(|i| i % 2 == 0).collect();
                rv = rv.with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&mask)));
            }
            batches.push(rv);
        }
        (batches, weaks)
    };

    // 1. Multi-batch Right join with pruned key columns (k0, k1), unused column (dead), and mixed
    //    SelectionVectors: verifies all input batch column Arcs are dropped and probe matches exact
    //    rows.
    let (batches, weaks) = make_batches(true);
    let pool = MemoryPool::new(64 * 1024 * 1024);
    let table = HashJoinTable::build_with_drivers_and_pool(
        batches,
        build_schema.clone(),
        &[col("k0"), col("k1")],
        JoinType::Right,
        Some(&[2, 3]),
        OperatorMetrics::new_arc(),
        4,
        Some(pool.clone()),
        &[false, false],
    )
    .unwrap();
    assert!(
        weaks.iter().all(|w| w.strong_count() == 0),
        "all multi-batch input column Arcs must be released after column-by-column drain"
    );
    assert_eq!(table.build_batch.columns.len(), 2);
    assert_eq!(table.build_batch.num_rows, 4 * 256 + 4 * 128);

    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("pk0", DataType::Int32, false),
        Field::new("pk1", DataType::Int32, false),
    ]));
    // id=0 (in batch 0, kept), id=256 (batch 1 r=0, even -> kept), id=257 (batch 1 r=1, filtered).
    let probe_batch = RowVector::new(
        probe_schema.clone(),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[
                        ScalarValue::Int32(0),
                        ScalarValue::Int32(256),
                        ScalarValue::Int32(257),
                    ],
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int32,
                    &[
                        ScalarValue::Int32(0),
                        ScalarValue::Int32(256 * 3),
                        ScalarValue::Int32(257 * 3),
                    ],
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("pk0", DataType::Int32, true),
        Field::new("v0", DataType::Int64, true),
        Field::new("v1", DataType::Decimal(15, 2), true),
    ]));
    let out_proj = (vec![0], vec![2, 3]);
    let spec = ProbeSpec {
        probe_keys: &[col("pk0"), col("pk1")],
        residual_filter: None,
        output_schema: &out_schema,
        output_projection: Some(&out_proj),
        batch_size: 4096,
    };
    let mut got = Vec::new();
    let mut scratch = JoinProbeScratch::default();
    table
        .probe_with_scratch(&probe_batch, &spec, &mut scratch, |out| {
            for r in out.active_indices() {
                got.push((
                    out.column(0).get_scalar(r),
                    out.column(1).get_scalar(r),
                    out.column(2).get_scalar(r),
                ));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        got,
        vec![
            (
                ScalarValue::Int32(0),
                ScalarValue::Int64(0),
                ScalarValue::Decimal128(0, 15, 2),
            ),
            (
                ScalarValue::Int32(256),
                ScalarValue::Int64(2560),
                ScalarValue::Decimal128(25600, 15, 2),
            ),
        ]
    );
    drop(table);
    assert_eq!(pool.reserved_bytes(), 0);

    // 2. Duplicate pruned bare-column key (`k0` used twice) must deduplicate cleanly without
    //    double-taking `col_vecs[0]`.
    let (dup_batches, dup_weaks) = make_batches(false);
    let dup_table = HashJoinTable::build_with_drivers_and_pool(
        dup_batches,
        build_schema.clone(),
        &[col("k0"), col("k0")],
        JoinType::Inner,
        Some(&[2]),
        OperatorMetrics::new_arc(),
        4,
        Some(pool.clone()),
        &[false, false],
    )
    .unwrap();
    assert!(dup_weaks.iter().all(|w| w.strong_count() == 0));
    assert_eq!(dup_table.build_batch.num_rows, 8 * 256);
    drop(dup_table);
    assert_eq!(pool.reserved_bytes(), 0);

    // 3. Mixed computed expression key (`k0 + 1`) + bare pruned column key (`k1`).
    let (expr_batches, expr_weaks) = make_batches(false);
    let expr_key = Expr::BinaryExpr {
        left: Box::new(col("k0")),
        op: goose_ir::BinaryOp::Add,
        right: Box::new(Expr::Literal(ScalarValue::Int32(1))),
        data_type: DataType::Int32,
    };
    let expr_table = HashJoinTable::build_with_drivers_and_pool(
        expr_batches,
        build_schema.clone(),
        &[expr_key, col("k1")],
        JoinType::Inner,
        Some(&[2]),
        OperatorMetrics::new_arc(),
        4,
        Some(pool.clone()),
        &[false, false],
    )
    .unwrap();
    assert!(expr_weaks.iter().all(|w| w.strong_count() == 0));
    let expr_probe = RowVector::new(
        probe_schema,
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(11)]).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(30)]).unwrap()),
        ],
    )
    .unwrap();
    let expr_out_schema = Arc::new(Schema::new(vec![
        Field::new("pk0", DataType::Int32, true),
        Field::new("v0", DataType::Int64, true),
    ]));
    let expr_proj = (vec![0], vec![2]);
    let expr_spec = ProbeSpec {
        probe_keys: &[col("pk0"), col("pk1")],
        residual_filter: None,
        output_schema: &expr_out_schema,
        output_projection: Some(&expr_proj),
        batch_size: 4096,
    };
    let mut expr_got = Vec::new();
    expr_table
        .probe_with_scratch(&expr_probe, &expr_spec, &mut scratch, |out| {
            for r in out.active_indices() {
                expr_got.push(out.column(1).get_scalar(r));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(expr_got, vec![ScalarValue::Int64(100)]);
    drop(expr_table);
    assert_eq!(pool.reserved_bytes(), 0);

    // 4. Cross join with pruned columns skips key evaluation and drains cleanly.
    let (cross_batches, cross_weaks) = make_batches(false);
    let cross_table = HashJoinTable::build_with_drivers_and_pool(
        cross_batches,
        build_schema,
        &[],
        JoinType::Cross,
        Some(&[2]),
        OperatorMetrics::new_arc(),
        4,
        Some(pool.clone()),
        &[],
    )
    .unwrap();
    assert!(cross_weaks.iter().all(|w| w.strong_count() == 0));
    assert_eq!(cross_table.build_batch.columns.len(), 1);
    assert_eq!(cross_table.build_batch.num_rows, 8 * 256);
    drop(cross_table);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn int_bitset_semi_anti_match_cross_type_numeric_probes() {
    let build_values = [-3i64, 0, 7, 40];
    let probes: Vec<(DataType, Vec<ScalarValue>, Vec<bool>)> = vec![
        (
            DataType::Int16,
            vec![
                ScalarValue::Int16(-3),
                ScalarValue::Int16(1),
                ScalarValue::Int16(40),
                ScalarValue::Null(DataType::Int16),
            ],
            vec![true, false, true, false],
        ),
        (
            DataType::UInt32,
            vec![
                ScalarValue::UInt32(7),
                ScalarValue::UInt32(u32::MAX),
                ScalarValue::UInt32(0),
            ],
            vec![true, false, true],
        ),
        (
            DataType::UInt64,
            vec![
                ScalarValue::UInt64(u64::MAX),
                ScalarValue::UInt64(40),
                ScalarValue::UInt64(6),
            ],
            vec![false, true, false],
        ),
        (
            DataType::Float64,
            vec![
                ScalarValue::Float64(7.0),
                ScalarValue::Float64(7.5),
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(f64::NAN),
                ScalarValue::Float64(f64::INFINITY),
                ScalarValue::Float64(-3.0),
                ScalarValue::Null(DataType::Float64),
            ],
            vec![true, false, true, false, false, true, false],
        ),
        (
            DataType::Decimal(10, 2),
            vec![
                ScalarValue::Decimal128(700, 10, 2),
                ScalarValue::Decimal128(701, 10, 2),
                ScalarValue::Decimal128(-300, 10, 2),
                ScalarValue::Decimal128(4_000, 10, 2),
                ScalarValue::Null(DataType::Decimal(10, 2)),
            ],
            vec![true, false, true, true, false],
        ),
    ];
    for build_dt in [DataType::Int32, DataType::Int64] {
        let build_schema = Arc::new(Schema::new(vec![Field::new("rk", build_dt.clone(), true)]));
        let build_scalars: Vec<ScalarValue> = build_values
            .iter()
            .map(|&v| match build_dt {
                DataType::Int32 => ScalarValue::Int32(v as i32),
                _ => ScalarValue::Int64(v),
            })
            .collect();
        let build_vec = Arc::new(Vector::from_scalars(&build_dt, &build_scalars).unwrap());
        let build_batch = RowVector::new(build_schema.clone(), vec![build_vec]).unwrap();
        for (probe_dt, probe_scalars, hits) in &probes {
            let probe_schema =
                Arc::new(Schema::new(vec![Field::new("lk", probe_dt.clone(), true)]));
            let probe_vec = Arc::new(Vector::from_scalars(probe_dt, probe_scalars).unwrap());
            let probe_batch = RowVector::new(probe_schema.clone(), vec![probe_vec]).unwrap();
            for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
                let table = HashJoinTable::build_with_drivers_and_pool(
                    vec![build_batch.clone()],
                    build_schema.clone(),
                    &[col("rk")],
                    join_type,
                    Some(&[]),
                    OperatorMetrics::new_arc(),
                    2,
                    None,
                    &[],
                )
                .unwrap();
                assert!(
                    table.index.as_ref().unwrap().int_bitset_info().is_some(),
                    "expected an integer bitset for {build_dt:?}"
                );
                let expected: Vec<usize> = (0..probe_scalars.len())
                    .filter(|&row| hits[row] == (join_type == JoinType::LeftSemi))
                    .collect();
                let spec = ProbeSpec {
                    probe_keys: &[col("lk")],
                    residual_filter: None,
                    output_schema: &probe_schema,
                    output_projection: None,
                    batch_size: 4096,
                };
                let mut got = Vec::new();
                table
                    .probe_with_scratch(
                        &probe_batch,
                        &spec,
                        &mut JoinProbeScratch::default(),
                        |out| {
                            for r in out.active_indices() {
                                let value = out.column(0).get_scalar(r);
                                let row = probe_scalars
                                    .iter()
                                    .position(|s| match (s, &value) {
                                        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                                            a.to_bits() == b.to_bits()
                                        }
                                        _ => *s == value,
                                    })
                                    .unwrap();
                                got.push(row);
                            }
                            Ok(())
                        },
                    )
                    .unwrap();
                got.sort_unstable();
                assert_eq!(
                    got, expected,
                    "{join_type:?} {build_dt:?} build against {probe_dt:?} probe"
                );
            }
        }
    }
}

#[test]
fn int_bitset_semi_anti_match_date32_utf8_and_timestamp_probes() {
    let build_schema = Arc::new(Schema::new(vec![Field::new("rk", DataType::Date32, true)]));
    // 1970-01-01 = 0, 1970-01-11 = 10, 1970-01-21 = 20
    let build_scalars = vec![
        ScalarValue::Date32(0),
        ScalarValue::Date32(10),
        ScalarValue::Date32(20),
    ];
    let build_vec = Arc::new(Vector::from_scalars(&DataType::Date32, &build_scalars).unwrap());
    let build_batch = RowVector::new(build_schema.clone(), vec![build_vec]).unwrap();

    let probes: Vec<(DataType, Vec<ScalarValue>, Vec<bool>)> = vec![
        (
            DataType::Utf8,
            vec![
                ScalarValue::Utf8("1970-01-11".into()),
                ScalarValue::Utf8("1970-01-12".into()),
                ScalarValue::Utf8("not-a-date".into()),
                ScalarValue::Utf8("1970-01-01".into()),
                ScalarValue::Null(DataType::Utf8),
            ],
            vec![true, false, false, true, false],
        ),
        (
            DataType::TimestampMicros,
            vec![
                ScalarValue::TimestampMicros(10 * 86_400_000_000),
                ScalarValue::TimestampMicros(10 * 86_400_000_000 + 1),
                ScalarValue::TimestampMicros(20 * 86_400_000_000),
                ScalarValue::Null(DataType::TimestampMicros),
            ],
            vec![true, false, true, false],
        ),
    ];

    for (probe_dt, probe_scalars, hits) in &probes {
        let probe_schema = Arc::new(Schema::new(vec![Field::new("lk", probe_dt.clone(), true)]));
        let probe_vec = Arc::new(Vector::from_scalars(probe_dt, probe_scalars).unwrap());
        let probe_batch = RowVector::new(probe_schema.clone(), vec![probe_vec]).unwrap();
        for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
            let table = HashJoinTable::build_with_drivers_and_pool(
                vec![build_batch.clone()],
                build_schema.clone(),
                &[col("rk")],
                join_type,
                Some(&[]),
                OperatorMetrics::new_arc(),
                2,
                None,
                &[],
            )
            .unwrap();
            assert!(table.index.as_ref().unwrap().int_bitset_info().is_some());
            let expected: Vec<usize> = (0..probe_scalars.len())
                .filter(|&row| hits[row] == (join_type == JoinType::LeftSemi))
                .collect();
            let spec = ProbeSpec {
                probe_keys: &[col("lk")],
                residual_filter: None,
                output_schema: &probe_schema,
                output_projection: None,
                batch_size: 4096,
            };
            let mut got = Vec::new();
            table
                .probe_with_scratch(
                    &probe_batch,
                    &spec,
                    &mut JoinProbeScratch::default(),
                    |out| {
                        for r in out.active_indices() {
                            let value = out.column(0).get_scalar(r);
                            let row = probe_scalars.iter().position(|s| *s == value).unwrap();
                            got.push(row);
                        }
                        Ok(())
                    },
                )
                .unwrap();
            got.sort_unstable();
            assert_eq!(got, expected, "{join_type:?} Date32 vs {probe_dt:?}");
        }
    }
}

/// One hot build key cannot be split by repartitioning, so the spilled join falls
/// back to joining build chunks. Semi and anti joins must still record only the
/// probe rows that matched, including under a residual comparing both sides.
#[test]
fn hot_key_grace_semi_and_anti_joins_record_only_matching_probe_rows() {
    const BUILD_ROWS: i64 = 400_000;
    let probe_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let build_schema = Schema::new(vec![
        Field::new("bk", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ]);
    let probe_rows = [
        (Some(1), -1),
        (Some(1), BUILD_ROWS + 10),
        (Some(2), 0),
        (None, 0),
        (Some(1), BUILD_ROWS - 2),
        (Some(1), BUILD_ROWS - 1),
    ];
    let probe = RowVector::new(
        Arc::new(probe_schema.clone()),
        vec![
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &probe_rows
                        .iter()
                        .map(|(k, _)| {
                            k.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
                        })
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
            Arc::new(
                Vector::from_scalars(
                    &DataType::Int64,
                    &probe_rows
                        .iter()
                        .map(|(_, v)| ScalarValue::Int64(*v))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    let build: Vec<RowVector> = (0..BUILD_ROWS)
        .step_by(16_384)
        .map(|start| {
            let end = (start + 16_384).min(BUILD_ROWS);
            RowVector::new(
                Arc::new(build_schema.clone()),
                vec![
                    Arc::new(Vector::Flat(goose_vector::FlatVector::Int64 {
                        values: goose_vector::AlignedBuffer::from(vec![
                            1i64;
                            (end - start) as usize
                        ]),
                        nulls: None,
                    })),
                    Arc::new(Vector::Flat(goose_vector::FlatVector::Int64 {
                        values: goose_vector::AlignedBuffer::from((start..end).collect::<Vec<_>>()),
                        nulls: None,
                    })),
                ],
            )
            .unwrap()
        })
        .collect();
    let mut catalog: std::collections::HashMap<String, Arc<dyn goose_vector::TableSource>> =
        std::collections::HashMap::new();
    catalog.insert(
        "probe_t".into(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "probe_t",
            probe_schema.clone(),
            vec![probe],
        )),
    );
    catalog.insert(
        "build_t".into(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "build_t",
            build_schema.clone(),
            build,
        )),
    );
    for (join_type, expected) in [
        (
            JoinType::LeftSemi,
            vec![(Some(1), -1), (Some(1), BUILD_ROWS - 2)],
        ),
        (
            JoinType::LeftAnti,
            vec![
                (None, 0),
                (Some(1), BUILD_ROWS - 1),
                (Some(1), BUILD_ROWS + 10),
                (Some(2), 0),
            ],
        ),
    ] {
        let plan = crate::planner::PhysicalPlan::HashJoin {
            left: Box::new(crate::planner::PhysicalPlan::Scan {
                spec: goose_ir::TableScanSpec::new("probe_t", probe_schema.clone()),
            }),
            right: Box::new(crate::planner::PhysicalPlan::Scan {
                spec: goose_ir::TableScanSpec::new("build_t", build_schema.clone()),
            }),
            join_type,
            on: vec![(col("k"), col("bk"))],
            null_equals_null: vec![false],
            filter: Some(goose_ir::binary(
                col("bv"),
                goose_ir::BinaryOp::Gt,
                col("v"),
            )),
            schema: probe_schema.clone(),
            output_projection: None,
            build_side: Default::default(),
        };
        let collect = |batches: &[RowVector]| {
            let mut rows = Vec::new();
            for b in batches {
                for r in b.active_indices() {
                    let k = match b.column(0).get_scalar(r) {
                        ScalarValue::Int64(k) => Some(k),
                        _ => None,
                    };
                    let ScalarValue::Int64(v) = b.column(1).get_scalar(r) else {
                        panic!("unexpected payload");
                    };
                    rows.push((k, v));
                }
            }
            rows.sort_unstable();
            rows
        };
        let unbounded = crate::ExecutionConfig::default();
        let (batches, _) = crate::execute_physical_plan(
            &plan,
            &crate::ExecutionContext::local(&unbounded, &catalog),
        )
        .unwrap();
        assert_eq!(collect(&batches), expected, "{join_type:?} in memory");

        let spill_dir = std::env::temp_dir().join(format!(
            "goose_hot_key_grace_{join_type:?}_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&spill_dir).unwrap();
        let cfg = crate::ExecutionConfig {
            num_drivers: 2,
            memory_limit_bytes: Some(2 << 20),
            ..Default::default()
        };
        let mut ctx = crate::ExecutionContext::local(&cfg, &catalog);
        ctx.memory_pool = Some(MemoryPool::new(2 << 20));
        ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(&spill_dir)));
        let (batches, profile) = crate::execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(collect(&batches), expected, "{join_type:?} after spilling");
        assert!(
            profile.root.as_ref().unwrap().metrics.spilled_bytes > 0,
            "{join_type:?} must spill under a 2 MiB pool"
        );
        drop(ctx);
        let _ = std::fs::remove_dir_all(&spill_dir);
    }
}

#[test]
fn rf_memory_budget_scales_with_large_pools_and_bloom_steps_down_gracefully() {
    let pool_8m = MemoryPool::new(8 * 1024 * 1024);
    let pool_32m = MemoryPool::new(32 * 1024 * 1024);
    let pool_4g = MemoryPool::new(4usize * 1024 * 1024 * 1024);
    let pool_96g = MemoryPool::new(96usize * 1024 * 1024 * 1024);

    assert_eq!(
        super::rf_memory_budget_from_pool(Some(&pool_8m)),
        256 * 1024
    );
    assert_eq!(
        super::rf_memory_budget_from_pool(Some(&pool_32m)),
        1024 * 1024
    );
    assert_eq!(
        super::rf_memory_budget_from_pool(Some(&pool_4g)),
        128 * 1024 * 1024
    );
    assert_eq!(
        super::rf_memory_budget_from_pool(Some(&pool_96g)),
        512 * 1024 * 1024
    );
    assert_eq!(super::rf_memory_budget_from_pool(None), 128 * 1024 * 1024);

    // 150,000 wide-span keys: default Bloom needs 512 KiB, half-Bloom needs 256 KiB;
    // under a 128 KiB budget (16,384 blocks = ~6.99 bits/key >= 6 bits/key), graceful step-down
    // must still build a selective Bloom instead of dropping to a no-op min-max range.
    let n = 150_000usize;
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let vals: Vec<i64> = (0..n as i64).map(|i| i * 10_000 + 1).collect();
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![Arc::new(Vector::Flat(FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&vals),
            nulls: None,
        }))],
    )
    .unwrap();
    let metrics = OperatorMetrics::new_arc();
    let mut table = HashJoinTable::build(
        vec![batch],
        schema,
        &[col("k")],
        JoinType::Inner,
        None,
        metrics,
    )
    .unwrap();
    table.rf_memory_budget = 128 * 1024;
    let rf = table
        .build_runtime_filter_at(0, "k", &DataType::Int64, 0.1)
        .expect("runtime filter");
    assert!(
        rf.allocated_bytes() > 0 && rf.allocated_bytes() <= 128 * 1024,
        "expected stepped-down Bloom within 128 KiB budget, got {} bytes",
        rf.allocated_bytes()
    );
    let absent: Vec<i64> = (0..10_000i64).map(|i| i * 10_000 + 5_000).collect();
    let absent_vec = Vector::Flat(FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from_slice(&absent),
        nulls: None,
    });
    let surviving = rf.eval_on_vector(&absent_vec, None).active_count();
    assert!(
        surviving < 2_000,
        "expected stepped-down Bloom to prune >80% of absent keys, got {surviving}/10000"
    );
}

/// A right semi join with swapped inputs returns exactly the rows of the preserved
/// input that a left semi join returns: once per build row, including duplicate build
/// keys, across residual filters, null-safe keys, parallel drivers, spill and the wire.
#[test]
fn right_semi_join_matches_left_semi_join_with_swapped_inputs() {
    use std::collections::HashMap;

    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    use crate::planner::PhysicalPlan;

    const PRESERVED: i64 = 40_000;
    let null = |ty: DataType| ScalarValue::Null(ty);
    let a_schema = Schema::new(vec![
        Field::new("a_k", DataType::Int64, true),
        Field::new("a_pay", DataType::Utf8, false),
        Field::new("a_v", DataType::Int64, false),
    ]);
    let b_schema = Schema::new(vec![
        Field::new("b_k", DataType::Int64, true),
        Field::new("b_w", DataType::Int64, false),
    ]);
    // Every preserved key appears twice with a distinct payload. Keys at or above
    // PRESERVED / 3 never reach the probe side.
    let a_key = |i: i64| (i % 17 != 0).then_some(i / 2);
    let a_cols: [Vec<ScalarValue>; 3] = [
        (0..PRESERVED)
            .map(|i| a_key(i).map_or(null(DataType::Int64), ScalarValue::Int64))
            .collect(),
        (0..PRESERVED)
            .map(|i| ScalarValue::Utf8(format!("payload-{i}")))
            .collect(),
        (0..PRESERVED).map(|i| ScalarValue::Int64(i % 7)).collect(),
    ];
    // Probe keys repeat, include NULLs, and include keys absent from the build side.
    let b_key = |j: i64| match j {
        _ if j % 13 == 0 => None,
        _ if j % 11 == 0 => Some(PRESERVED + j),
        _ => Some(j % (PRESERVED / 6)),
    };
    let probe_rows = PRESERVED * 3;
    let b_cols: [Vec<ScalarValue>; 2] = [
        (0..probe_rows)
            .map(|j| b_key(j).map_or(null(DataType::Int64), ScalarValue::Int64))
            .collect(),
        (0..probe_rows).map(|j| ScalarValue::Int64(j % 5)).collect(),
    ];
    let batches = |schema: &Schema, cols: &[Vec<ScalarValue>]| {
        let rows = cols[0].len();
        (0..rows)
            .step_by(8_192)
            .map(|start| {
                let end = (start + 8_192).min(rows);
                let slices: Vec<&[ScalarValue]> = cols.iter().map(|c| &c[start..end]).collect();
                scalar_batch(Arc::new(schema.clone()), &slices)
            })
            .collect::<Vec<_>>()
    };
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "a".to_owned(),
            Arc::new(MemoryTableSource::new(
                "a",
                a_schema.clone(),
                batches(&a_schema, &a_cols),
            )) as Arc<dyn TableSource>,
        ),
        (
            "b".to_owned(),
            Arc::new(MemoryTableSource::new(
                "b",
                b_schema.clone(),
                batches(&b_schema, &b_cols),
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let scan = |name: &str, schema: &Schema| {
        Box::new(PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new(name, schema.clone()),
        })
    };
    let join = |kind: JoinType, filter: Option<Expr>, null_safe: bool| {
        let (left, right, on) = if kind == JoinType::LeftSemi {
            (
                scan("a", &a_schema),
                scan("b", &b_schema),
                (col("a_k"), col("b_k")),
            )
        } else {
            (
                scan("b", &b_schema),
                scan("a", &a_schema),
                (col("b_k"), col("a_k")),
            )
        };
        PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left,
            right,
            join_type: kind,
            on: vec![on],
            null_equals_null: vec![null_safe],
            filter,
            schema: a_schema.clone(),
            output_projection: (kind == JoinType::RightSemi).then(|| (vec![], vec![0, 1, 2])),
        }
    };
    let rows = |batches: &[RowVector]| {
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| b.active_indices().map(|i| b.get_row(i)).collect::<Vec<_>>())
            .map(|row| format!("{row:?}"))
            .collect();
        rows.sort_unstable();
        rows
    };
    let run = |plan: &PhysicalPlan, drivers: usize, spill: Option<&std::path::Path>| {
        let config = crate::ExecutionConfig {
            num_drivers: drivers,
            ..Default::default()
        };
        let mut ctx = crate::ExecutionContext::local(&config, &catalog);
        if let Some(dir) = spill {
            ctx.memory_pool = Some(MemoryPool::new(1 << 20));
            ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(dir)));
        }
        let (batches, profile) = crate::execute_physical_plan(plan, &ctx).unwrap();
        (rows(&batches), profile.root.unwrap().metrics.spilled_bytes)
    };
    let spill_dir = std::env::temp_dir().join(format!("goose_right_semi_{}", std::process::id()));
    std::fs::create_dir_all(&spill_dir).unwrap();

    let mut widest: HashMap<Option<i64>, i64> = HashMap::new();
    for j in 0..probe_rows {
        let w = widest.entry(b_key(j)).or_insert(0);
        *w = (*w).max(j % 5);
    }
    let residual = goose_ir::binary(col("a_v"), goose_ir::BinaryOp::Lt, col("b_w"));
    for filter in [None, Some(residual)] {
        for null_safe in [false, true] {
            let expected = {
                let mut rows: Vec<_> = (0..PRESERVED)
                    .filter(|&i| {
                        let key = a_key(i);
                        let w = (key.is_some() || null_safe)
                            .then(|| widest.get(&key))
                            .flatten();
                        w.is_some_and(|&w| filter.is_none() || i % 7 < w)
                    })
                    .map(|i| {
                        let row: Vec<_> = a_cols.iter().map(|c| c[i as usize].clone()).collect();
                        format!("{row:?}")
                    })
                    .collect();
                rows.sort_unstable();
                rows
            };
            let left = join(JoinType::LeftSemi, filter.clone(), null_safe);
            let right = join(JoinType::RightSemi, filter.clone(), null_safe);
            assert_eq!(run(&left, 4, None).0, expected);
            for drivers in [1, 4] {
                assert_eq!(run(&right, drivers, None).0, expected, "drivers={drivers}");
            }
            let (spilled, bytes) = run(&right, 4, Some(&spill_dir));
            assert_eq!(spilled, expected, "spilled right semi join");
            assert!(
                bytes > 0,
                "a 1 MiB pool must spill the preserved build side"
            );

            let mut writer = crate::distributed::protocol::BufWriter::new();
            crate::distributed::protocol::encode_physical_plan(&mut writer, &right);
            let decoded = crate::distributed::protocol::decode_physical_plan(
                &mut crate::distributed::protocol::BufReader::new(&writer.buf),
            )
            .unwrap();
            assert!(matches!(
                decoded,
                PhysicalPlan::HashJoin {
                    join_type: JoinType::RightSemi,
                    ..
                }
            ));
            let (batches, _) =
                crate::Coordinator::execute(&decoded, &crate::ExecutionConfig::default(), &catalog)
                    .unwrap();
            assert_eq!(rows(&batches), expected);
        }
    }
    let _ = std::fs::remove_dir_all(&spill_dir);
}
