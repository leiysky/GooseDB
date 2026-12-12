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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::col;
use goose_ir::count_star;

use super::*;
use crate::operators::tests::scalar_batch;

#[test]
fn string_group_tags_survive_rehash_and_full_hash_collisions() {
    let mut table = Utf8AggTable::new(Arc::new(vec![]), 16);
    let inputs: Vec<_> = (0..128u64)
        .map(|i| {
            let key = StringView::new_inline(&i.to_le_bytes());
            // All keys initially probe the same bucket. Pairs also share a full hash.
            (key, ((i / 2).wrapping_mul(0x9e3779b9) << 32) | 7)
        })
        .collect();
    for _ in 0..2 {
        for (index, &(key, hash)) in inputs.iter().enumerate() {
            assert_eq!(table.find_or_insert_view(key, &[], hash), index as u32);
        }
    }
}

#[test]
fn batch_probe_checks_keys_at_wrapped_neighbor_before_reusing_a_group() {
    let mut table = GenericAggTable::new(vec![DataType::Int32], Arc::new(vec![]), 16);
    let col =
        Vector::from_scalars(&DataType::Int32, &[10, 20, 30].map(ScalarValue::Int32)).unwrap();
    let resolved = ResolvedKeyVec::from_vector(&col);
    let readers = [resolved.as_reader()];
    let mask = table.slots.len() - 1;
    let [home, other]: [u64; 2] = (0u64..)
        .filter(|&h| super::table::slot_hash(h) as usize & mask == mask)
        .take(2)
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let hashes = [home, other, other];
    let mut groups = Vec::new();

    table.probe_batch(None, &readers, &hashes, &[0, 1], &mut groups);
    assert_eq!(groups, [0, 1]);
    assert_eq!(table.slots[0], 1);

    groups.clear();
    table.probe_batch(None, &readers, &hashes, &[2, 1, 2, 0], &mut groups);
    assert_eq!(groups, [2, 1, 2, 0]);
    assert_eq!(table.num_groups, 3);
}

#[test]
fn hash_table_reservation_counts_unused_group_capacity_and_shared_slabs() {
    let mut table =
        GenericAggTable::new(vec![DataType::Int32, DataType::Utf8], Arc::new(vec![]), 16);
    let before = table.approx_memory_bytes();
    let groups = 512;
    table.reserve_for_additional(groups);
    assert_eq!(table.num_groups, 0);
    let slots = table.slots.capacity() * size_of::<u32>();
    let retained = groups * (size_of::<u64>() + size_of::<i32>() + size_of::<StringView>());
    assert!(table.approx_memory_bytes() >= slots + retained);
    assert!(table.approx_memory_bytes() > before);

    let mut strings = Utf8AggTable::new(Arc::new(vec![]), 16);
    let mut backing = Vec::with_capacity(1024);
    backing.extend_from_slice(b"a shared string with spare capacity");
    let bytes = backing.capacity();
    let buf = goose_vector::StringBuffer::from(backing);
    strings.keys.arena.buffers.extend([buf.clone(), buf]);
    let mut slabs = crate::memory_pool::SharedSlabs::default();
    let first = strings.approx_memory_bytes_dedup(&mut slabs);
    assert_eq!(slabs.values().sum::<usize>(), bytes);
    assert_eq!(first - strings.approx_memory_bytes_dedup(&mut slabs), bytes);
}

#[test]
fn sealed_buffers_survive_colliding_merges_split_and_emit() {
    let specs = Arc::new(vec![]);
    let mut base = Utf8AggTable::new(specs.clone(), 16);
    let backing = Arc::new(b"common prefix on distinct strings".to_vec());
    let input = [goose_vector::StringBuffer::Owned(backing.clone())];
    let long = StringView::new_out_of_line(&backing, 0, 0);
    base.find_or_insert_view(StringView::new_inline(b"in"), &[], 7);
    base.find_or_insert_null();
    let mut peer = Utf8AggTable::new(specs, 16);
    peer.find_or_insert_view(long, &input, 7);
    peer.keys.arena.seal();
    let original = peer.keys.arena.buffers[0].clone();
    base.merge_from(
        &mut peer,
        &mut crate::memory_pool::MemoryReservation::new(None, "test"),
    )
    .unwrap();
    assert_eq!(
        base.keys.arena.buffers[0].identity_key(),
        original.identity_key()
    );
    assert_eq!(base.find_or_insert_view(long, &input, 7), 2);
    let mut part = base.split_into_partitions(4).remove(0);
    assert_eq!(part.num_groups, 3);
    let buffers = part.keys.arena.finish();
    assert_eq!(buffers[0].as_ptr(), original.as_ptr());
    assert_eq!(part.keys.views[2].as_bytes(&buffers), &original[..]);
}

#[test]
fn packed_short_strings_keep_groups_when_a_shared_slab_outlives_layout_widening() {
    let mut table = GenericAggTable::new(vec![DataType::Utf8, DataType::Int64], Arc::default(), 16);
    let mut builder = goose_vector::StringViewBuilder::with_capacity(3);
    for word in ["ab", "ab", "unused external string on the shared slab"] {
        builder.append_str(word);
    }
    let strings = Vector::Flat(builder.finish()).slice(0, 2);
    for (nums, expected) in [([1, 2], [0, 1]), ([1, -5], [0, 2]), ([-5, 2], [2, 1])] {
        let numbers =
            Vector::from_scalars(&DataType::Int64, &nums.map(ScalarValue::Int64)).unwrap();
        let keys = [&strings, &numbers].map(ResolvedKeyVec::from_vector);
        let readers = keys.each_ref().map(ResolvedKeyVec::as_reader);
        table.keys.prepare_batch_readers(&readers, usize::MAX);
        let packed =
            packed::Packed::batch(std::slice::from_ref(&table), &readers, 2, None).unwrap();
        let mut gids = Vec::new();
        table.probe_batch(Some(&packed), &readers, &[17; 2], &[], &mut gids);
        assert_eq!(gids, expected);
    }
}

#[test]
fn packed_merge_preserves_collision_checks_at_both_word_widths() {
    for ty in [DataType::Int32, DataType::Int64] {
        let types = vec![DataType::Int32, ty.clone()];
        let make = |xs: &[i32]| {
            let mut t = GenericAggTable::new(types.clone(), Arc::new(vec![]), 16);
            let columns: Vec<_> = types
                .iter()
                .map(|ty| {
                    Vector::from_scalars(
                        ty,
                        &xs.iter()
                            .map(|&n| ScalarValue::Int32(n).cast_to(ty).unwrap())
                            .collect::<Vec<_>>(),
                    )
                    .unwrap()
                })
                .collect();
            let keys: Vec<_> = columns.iter().map(ResolvedKeyVec::from_vector).collect();
            let readers: Vec<_> = keys.iter().map(ResolvedKeyVec::as_reader).collect();
            let packed = packed::Packed::batch(std::slice::from_ref(&t), &readers, xs.len(), None);
            t.probe_batch(
                packed.as_ref(),
                &readers,
                &vec![17; xs.len()],
                &[],
                &mut vec![],
            );
            t
        };
        let mut t = make(&[1, 2, 3]);
        t.merge_from(
            &mut make(&[3, 4, 5]),
            &mut crate::memory_pool::MemoryReservation::new(None, "test"),
        )
        .unwrap();
        let mut parts = t.split_into_partitions(4);
        parts[0]
            .merge_from(
                &mut make(&[5, 6]),
                &mut crate::memory_pool::MemoryReservation::new(None, "test"),
            )
            .unwrap();
        assert_eq!(parts[0].num_groups, 6);
        assert_eq!(parts[0].keys.packed.as_ref().unwrap().len(), 6);
        let keys = parts[0].keys.key_cols[0].emit_slice(0, 6, &Arc::new(vec![]));
        for i in 0..6 {
            assert_eq!(keys.get_scalar(i), ScalarValue::Int32(i as i32 + 1));
        }
    }
}

#[test]
fn sparse_split_returns_only_nonempty_buckets_and_preserves_packed_keys() {
    let types = vec![
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt8,
        DataType::Int32,
        DataType::Int32,
    ];
    let mut t = GenericAggTable::new(types.clone(), Arc::new(vec![]), 16);
    let cols = [
        Arc::new(
            Vector::from_scalars(&DataType::UInt8, &[0, 1, 2, 3].map(ScalarValue::UInt8)).unwrap(),
        ),
        Arc::new(
            Vector::from_scalars(
                &DataType::UInt16,
                &[10, 20, 30, 40].map(ScalarValue::UInt16),
            )
            .unwrap(),
        ),
        Arc::new(
            Vector::from_scalars(&DataType::UInt8, &[1, 1, 2, 2].map(ScalarValue::UInt8)).unwrap(),
        ),
        Arc::new(
            Vector::from_scalars(
                &DataType::Int32,
                &[1999, 1999, 2000, 2000].map(ScalarValue::Int32),
            )
            .unwrap(),
        ),
        Arc::new(
            Vector::from_scalars(&DataType::Int32, &[1, 2, 3, 4].map(ScalarValue::Int32)).unwrap(),
        ),
    ];
    let resolved: Vec<_> = cols
        .iter()
        .map(|c| ResolvedKeyVec::from_vector(c.as_ref()))
        .collect();
    let readers: Vec<_> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
    let packed = packed::Packed::batch(std::slice::from_ref(&t), &readers, 4, None).unwrap();
    // Force all 4 keys into 2 distinct buckets out of 256.
    let hashes = [5u64 << 48, 5u64 << 48, 200u64 << 48, 200u64 << 48];
    let mut gids = Vec::new();
    t.probe_batch(Some(&packed), &readers, &hashes, &[], &mut gids);
    assert_eq!(gids, vec![0, 1, 2, 3]);

    let nonempty = t.split_into_partitions_nonempty(256);
    assert_eq!(nonempty.len(), 2);
    assert_eq!(nonempty[0].0, 5);
    assert_eq!(nonempty[0].1.num_groups, 2);
    assert_eq!(nonempty[0].1.keys.packed.as_ref().unwrap().len(), 2);
    assert_eq!(nonempty[1].0, 200);
    assert_eq!(nonempty[1].1.num_groups, 2);
    assert_eq!(nonempty[1].1.keys.packed.as_ref().unwrap().len(), 2);
}

#[test]
fn string_group_counts_survive_parallel_reduction_and_mixed_promotion() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("i", DataType::Int32, false),
    ]));
    for keys in [vec![col("s")], vec![col("s"), col("i")]] {
        let mut fields = schema.fields[..keys.len()].to_vec();
        fields.push(Field::new("n", DataType::Int64, false));
        let agg = HashAggExec::new(
            keys.clone(),
            &[count_star()],
            &schema,
            HashAggMode::Single,
            Arc::new(Schema::new(fields)),
            8,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        for sizes in [[500, 430, 520, 340, 300], [4900, 130, 80, 420, 300]] {
            let mut counts = HashMap::new();
            let mut states = vec![];
            for (d, n) in sizes.into_iter().enumerate() {
                let mut strings = vec![];
                let mut ints = vec![];
                for row in 0..n {
                    let id = row + d * 21;
                    let text = match id % 23 {
                        0 => ScalarValue::Null(DataType::Utf8),
                        1 => ScalarValue::Utf8("short".into()),
                        _ => ScalarValue::Utf8(format!("long-string-key-{id}")),
                    };
                    let num = ScalarValue::Int32((id % 5) as i32);
                    let mut key = vec![text.clone()];
                    if keys.len() == 2 {
                        key.push(num.clone());
                    }
                    *counts.entry(key).or_insert(0i64) += 1;
                    strings.push(text);
                    ints.push(num);
                }
                let batch = scalar_batch(schema.clone(), &[&strings, &ints]);
                let mut state = agg.new_driver_state();
                agg.ingest_batch(&mut state, &batch).unwrap();
                if let DriverAggState::Row(AdaptiveState::Local { table, .. }) = &state {
                    assert_eq!(table.keys.compare_order, vec![1, 0]);
                }
                states.push(state);
            }
            for b in agg.finalize_parallel(states, 4, 77).unwrap() {
                for r in 0..b.num_rows {
                    let key = b.columns[..keys.len()]
                        .iter()
                        .map(|v| v.get_scalar(r))
                        .collect::<Vec<_>>();
                    assert_eq!(
                        b.columns[keys.len()].get_scalar(r),
                        ScalarValue::Int64(counts.remove(&key).unwrap())
                    );
                }
            }
            assert!(counts.is_empty());
        }
    }
}

#[test]
fn cached_inline_groups_reject_new_keys_and_distinguish_null_from_empty() {
    let mut table = Utf8AggTable::new(Arc::new(vec![]), 16);
    let empty = StringView::new_inline(b"");
    let one = StringView::new_inline(b"x");
    table.find_or_insert_null();
    let mut ids = Vec::new();
    assert!(!table.try_inline_groups(&[empty; 128], &mut ids));
    let first = table.find_or_insert_view(empty, &[], 71);
    let second = table.find_or_insert_view(one, &[], 93);
    let rows = [empty, one].repeat(64);
    assert!(table.try_inline_groups(&rows, &mut ids));
    assert_eq!(ids, [first, second].repeat(64));
    let mut changed = rows;
    changed[127] = StringView::new_inline(b"unseen");
    assert!(!table.try_inline_groups(&changed, &mut ids));
    assert_eq!(table.num_groups, 3);
}

#[test]
fn shared_utf8_slabs_adopt_zero_copy_while_transient_slabs_copy() {
    use goose_vector::StringViewBuilder;

    // Build one shared dimension-like slab with 6,000 distinct out-of-line strings (> 12 bytes).
    let mut builder = StringViewBuilder::with_capacity(6_000);
    for i in 0..6_000usize {
        builder.append_str(&format!("dimension_product_name_{i:06}"));
    }
    let dim_vec = Vector::Flat(builder.finish());

    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("i", DataType::Int32, false),
    ]));

    // Test both single-column Utf8KeyStore and multi-column RowKeyStore across promotion (> 4096).
    for keys in [vec![col("s")], vec![col("s"), col("i")]] {
        let mut fields = schema.fields[..keys.len()].to_vec();
        fields.push(Field::new("n", DataType::Int64, false));
        let agg = HashAggExec::new(
            keys.clone(),
            &[count_star()],
            &schema,
            HashAggMode::Single,
            Arc::new(Schema::new(fields)),
            8,
            OperatorMetrics::new_arc(),
        )
        .unwrap();

        let mut expected = HashMap::new();
        let mut states = Vec::new();
        for d in 0..4usize {
            let mut state = agg.new_driver_state();
            // Feed 4 batches that all share the EXACT SAME backing Arc via `take_shared`.
            for b in 0..4usize {
                let start = (b * 1_500 + d * 250) % 6_000;
                let idxs: Vec<u32> = (0..1_500).map(|j| ((start + j) % 6_000) as u32).collect();
                let s_col = Arc::new(dim_vec.take_shared(&idxs));
                let i_vals: Vec<ScalarValue> = idxs
                    .iter()
                    .map(|&idx| ScalarValue::Int32((idx % 3) as i32))
                    .collect();
                let i_col = Arc::new(Vector::from_scalars(&DataType::Int32, &i_vals).unwrap());
                for r in 0..idxs.len() {
                    let mut key = vec![s_col.get_scalar(r)];
                    if keys.len() == 2 {
                        key.push(i_col.get_scalar(r));
                    }
                    *expected.entry(key).or_insert(0i64) += 1;
                }
                let batch = RowVector::new(schema.clone(), vec![s_col, i_col]).unwrap();
                agg.ingest_batch(&mut state, &batch).unwrap();
            }

            // After 4 batches (6,000 groups > ADAPTIVE_SPILL_THRESHOLD), the state promoted to
            // Partitioned and every partition inherited the adopted shared slab with empty tail.
            match &state {
                DriverAggState::Utf8(AdaptiveState::Partitioned { partitions, .. }) => {
                    assert!(
                        partitions
                            .iter()
                            .all(|p| p.keys.arena.adopted_inputs.len() == 1
                                && p.keys.arena.tail.is_empty())
                    );
                }
                DriverAggState::Row(AdaptiveState::Partitioned { partitions, .. }) => {
                    for p in partitions {
                        let StoredKeyCol::Bytes { arena, .. } = &p.keys.key_cols[0] else {
                            unreachable!()
                        };
                        assert_eq!(arena.adopted_inputs.len(), 1);
                        assert!(arena.tail.is_empty());
                    }
                }
                _ => panic!("expected partitioned state after 6,000 distinct groups"),
            }
            states.push(state);
        }

        let pool = crate::MemoryPool::unbounded();
        let mut charges = Vec::new();
        let mut total_private = 0;
        let mut distinct = crate::memory_pool::SharedSlabs::default();
        for state in &states {
            let (private, slabs) = state.memory_breakdown();
            assert!(!slabs.is_empty());
            distinct.extend(slabs.clone());
            total_private += private;
            let mut charge =
                crate::memory_pool::MemoryReservation::new(Some(pool.clone()), "HashAgg");
            charge.try_resize(private).unwrap();
            charge.sync_shared_slabs(slabs).unwrap();
            charges.push(charge);
        }
        assert_eq!(
            pool.reserved_bytes(),
            total_private + distinct.values().sum::<usize>()
        );
        drop(charges);
        assert_eq!(pool.reserved_bytes(), 0);
        let out = agg.finalize_parallel(states, 4, 512).unwrap();
        for b in out {
            for r in 0..b.num_rows {
                let key: Vec<_> = b.columns[..keys.len()]
                    .iter()
                    .map(|v| v.get_scalar(r))
                    .collect();
                assert_eq!(
                    b.columns[keys.len()].get_scalar(r),
                    ScalarValue::Int64(expected.remove(&key).unwrap())
                );
            }
        }
        assert!(expected.is_empty());
    }

    // Transient per-batch slabs (distinct Arc per batch, dropped after every batch so the
    // allocator can reuse heap addresses) must NEVER be adopted or suffer ABA pointer aliasing.
    let agg = HashAggExec::new(
        vec![col("s")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("n", DataType::Int64, false),
        ])),
        8,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut state = agg.new_driver_state();
    for b in 0..32usize {
        let mut sb = StringViewBuilder::with_capacity(64);
        for r in 0..64usize {
            // Vary length across batches so any mistaken ABA adoption immediately panics or
            // mismatches.
            let pad = "x".repeat(b % 7);
            sb.append_str(&format!("transient_morsel_batch_{b}_row_{r:04}_{pad}"));
        }
        let flat = sb.finish();
        let FlatVector::Utf8 { buffers, .. } = &flat else {
            unreachable!()
        };
        let upstream = buffers
            .iter()
            .map(|buf| {
                let goose_vector::StringBuffer::Owned(bytes) = buf else {
                    unreachable!()
                };
                Arc::downgrade(bytes)
            })
            .collect::<Vec<_>>();
        let s_col = Arc::new(Vector::Flat(flat));
        let i_col = Arc::new(Vector::new_constant(ScalarValue::Int32(0), 64));
        let batch = RowVector::new(schema.clone(), vec![s_col, i_col]).unwrap();
        agg.ingest_batch(&mut state, &batch).unwrap();
        drop(batch);
        assert!(upstream.iter().all(|slab| slab.upgrade().is_none()));
    }
    let out = agg.finalize_parallel(vec![state], 1, 256).unwrap();
    let total_rows: usize = out.iter().map(|b| b.num_rows).sum();
    assert_eq!(total_rows, 32 * 64);
}

#[test]
fn shared_partitioned_micro_scatter_matches_exact_counts_and_sums_across_key_kinds() {
    use goose_ir::sum;
    use goose_vector::StringViewBuilder;

    let schema = Arc::new(Schema::new(vec![
        Field::new("k_i64", DataType::Int64, true),
        Field::new("k_str", DataType::Utf8, true),
        Field::new("k_yr", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_HASH_AGG_RADIX_MIN_ROWS", "0")
        .build();
    let _guard = host.enter();
    // Shared backing slab for out-of-line strings (> 12 bytes).
    let mut sb = StringViewBuilder::with_capacity(6_000);
    for i in 0..6_000usize {
        sb.append_str(&format!("shared_item_desc_{i:06}"));
    }
    let dim_str = Vector::Flat(sb.finish());

    for keys in [
        vec![col("k_i64")],
        vec![col("k_str")],
        vec![col("k_i64"), col("k_yr")],
        vec![col("k_str"), col("k_yr")],
    ] {
        let mut out_fields: Vec<Field> =
            keys.iter().map(|e| e.to_field(&schema).unwrap()).collect();
        out_fields.push(Field::new("cnt", DataType::Int64, false));
        out_fields.push(Field::new("tot", DataType::Int64, true));
        let mut agg = HashAggExec::new(
            keys.clone(),
            &[count_star(), sum(col("v"))],
            &schema,
            HashAggMode::Single,
            Arc::new(Schema::new(out_fields)),
            64,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        agg.enable_shared_partitions(&schema, 4, None, false);

        let mut expected: HashMap<Vec<ScalarValue>, (i64, Option<i64>)> = HashMap::new();
        let mut states = Vec::new();
        // Driver 0 and 1 exceed ADAPTIVE_SPILL_THRESHOLD (> 4,096 groups -> promote to Shared);
        // driver 2 stays below threshold (Local) to exercise mixed Local + Shared finalization.
        for (d, n_batches) in [(0usize, 8usize), (1, 8), (2, 1)] {
            let mut state = agg.new_driver_state();
            for b in 0..n_batches {
                let len = 1_200usize;
                let mut i64s = Vec::with_capacity(len);
                let mut yrs = Vec::with_capacity(len);
                let mut vals = Vec::with_capacity(len);
                let mut str_idxs = Vec::with_capacity(len);
                for r in 0..len {
                    let g = (b * 900 + d * 350 + r) % 5_500;
                    i64s.push(if g % 97 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(g as i64)
                    });
                    yrs.push(ScalarValue::Int64(2000 + (g % 3) as i64));
                    vals.push(if r % 19 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64((g % 50) as i64)
                    });
                    str_idxs.push((g % 5_500) as u32);
                }
                let c_i64 = Arc::new(Vector::from_scalars(&DataType::Int64, &i64s).unwrap());
                let c_str = Arc::new(dim_str.take_shared(&str_idxs));
                let c_yr = Arc::new(Vector::from_scalars(&DataType::Int64, &yrs).unwrap());
                let c_v = Arc::new(Vector::from_scalars(&DataType::Int64, &vals).unwrap());
                let batch = RowVector::new(
                    schema.clone(),
                    vec![c_i64.clone(), c_str.clone(), c_yr.clone(), c_v.clone()],
                )
                .unwrap();
                for r in 0..len {
                    let key_tuple: Vec<ScalarValue> = keys
                        .iter()
                        .map(|e| match e {
                            Expr::Column { name, .. } if name == "k_i64" => c_i64.get_scalar(r),
                            Expr::Column { name, .. } if name == "k_str" => c_str.get_scalar(r),
                            Expr::Column { name, .. } if name == "k_yr" => c_yr.get_scalar(r),
                            _ => unreachable!(),
                        })
                        .collect();
                    let entry = expected.entry(key_tuple).or_insert((0, None));
                    entry.0 += 1;
                    if let ScalarValue::Int64(x) = c_v.get_scalar(r) {
                        entry.1 = Some(entry.1.unwrap_or(0) + x);
                    }
                }
                agg.ingest_batch(&mut state, &batch).unwrap();
            }
            if n_batches > 1 {
                assert!(matches!(state, DriverAggState::Radix(_)));
            }
            states.push(state);
        }

        let out = agg.finalize_parallel(states, 4, 256).unwrap();
        for b in out {
            for r in 0..b.num_rows {
                let key_tuple: Vec<ScalarValue> = b.columns[..keys.len()]
                    .iter()
                    .map(|c| c.get_scalar(r))
                    .collect();
                let (exp_cnt, exp_sum) = expected
                    .remove(&key_tuple)
                    .expect("unexpected group emitted");
                assert_eq!(
                    b.columns[keys.len()].get_scalar(r),
                    ScalarValue::Int64(exp_cnt)
                );
                let got_sum = match b.columns[keys.len() + 1].get_scalar(r) {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Int64(x) => Some(x),
                    other => panic!("unexpected sum scalar {other:?}"),
                };
                assert_eq!(got_sum, exp_sum);
            }
        }
        assert!(expected.is_empty(), "missing groups: {}", expected.len());
    }
}

#[test]
fn adaptive_radix_cost_model_and_thresholds_scale_with_width_drivers_and_memory() {
    // Narrow keys get a larger L2 group threshold than wide Utf8/Decimal rows.
    let narrow_entry = est_agg_entry_bytes(&[DataType::Int32], &[]);
    let wide_entry = est_agg_entry_bytes(
        &[DataType::Utf8, DataType::Utf8, DataType::Decimal(18, 2)],
        &[],
    );
    assert!(
        compute_local_spill_threshold(narrow_entry) > compute_local_spill_threshold(wide_entry)
    );

    // Radix partitions scale with drivers and shrink under tight query memory limits.
    let p2 = shared::compute_radix_partitions(2, 16, None);
    let p16 = shared::compute_radix_partitions(16, 16, None);
    let p64 = shared::compute_radix_partitions(64, 16, None);
    assert!(p2 < p16 && p16 < p64);
    let tight = shared::compute_radix_partitions(16, 64, Some(4 * 1024 * 1024));
    assert!(tight < p16 && tight.is_power_of_two());
    assert_eq!(shared::compute_radix_partitions(16, 64, Some(65536)), 4);
    let pool = crate::memory_pool::MemoryPool::new(65536);
    assert_eq!(crate::memory_pool::spill_partitions(65536, Some(&pool)), 4);
    assert_eq!(
        crate::memory_pool::spill_partitions(1 << 24, Some(&pool)),
        64
    );

    // Single driver never uses radix; narrow high-reduction (100x) stays Partitioned;
    // high-cardinality uses Radix.
    assert!(!should_use_radix_scatter(5_000, 5_000, 16, 33, 1));
    assert!(!should_use_radix_scatter(500, 50_000, 16, 33, 16));
    assert!(should_use_radix_scatter(4_500, 5_000, 16, 33, 16));
    // Wide Utf8 with 50x reduction stays Partitioned, high-NDV switches to Radix.
    assert!(!should_use_radix_scatter(1_000, 50_000, 120, 110, 16));
    assert!(should_use_radix_scatter(4_000, 5_000, 120, 110, 16));
    // Narrow packed keys with moderate early uniqueness (~60%) must stay Partitioned
    // rather than staging raw rows across 256 radix buffers.
    assert!(!should_use_radix_scatter(3_000, 5_000, 36, 45, 16));
}

#[test]
fn buffered_rollup_sizes_partitions_from_rows_and_available_memory() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let pool = crate::MemoryPool::new(96 << 20);
    let for_rows = |rows| {
        let mut agg = HashAggExec::new(
            vec![col("k")],
            &[],
            &schema,
            HashAggMode::Single,
            schema.clone(),
            256,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        agg.enable_shared_partitions(&schema, 16, Some(pool.limit_bytes()), false);
        agg.size_rollup_partitions(rows, 16);
        agg
    };
    assert_eq!(for_rows(16_384).num_partitions, 1);
    assert_eq!(for_rows(138_626).num_partitions, 16);
    assert_eq!(for_rows(usize::MAX).num_partitions, 256);

    let mut other = crate::MemoryReservation::new(Some(pool.clone()), "other buffers");
    other.try_grow(pool.available_bytes() - (1 << 20)).unwrap();
    let agg = for_rows(16_384);
    let needed = (16_384 * agg.est_entry_bytes).div_ceil((1 << 20) / 16 / 2);
    assert!(agg.num_partitions >= needed && agg.num_partitions.is_power_of_two());
    assert!(agg.num_partitions > 1);
}

#[test]
fn wide_keys_promote_and_duplicate_tail_folds_staged_rows() {
    let make = |ty: DataType| {
        let schema = Arc::new(Schema::new(vec![Field::new("k", ty, false)]));
        let out = Arc::new(Schema::new(vec![
            schema.field(0).clone(),
            Field::new("n", DataType::Int64, false),
        ]));
        let agg = HashAggExec::new(
            vec![col("k")],
            &[count_star()],
            &schema,
            HashAggMode::Single,
            out,
            8,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        (schema, agg)
    };
    let (schema, wide) = make(DataType::Utf8);
    let keys = (0..256)
        .map(|i| ScalarValue::Utf8(format!("{i:01024}")))
        .collect::<Vec<_>>();
    let b = scalar_batch(schema, &[&keys]);
    let mut state = wide.new_driver_state();
    wide.ingest_batch(&mut state, &b).unwrap();
    assert!(matches!(
        state,
        DriverAggState::Utf8(AdaptiveState::Partitioned { .. })
    ));
    let (schema, mut agg) = make(DataType::Int64);
    agg.enable_shared_partitions(&schema, 4, None, false);
    let mut state = agg.new_driver_state();
    for duplicate in [false, true] {
        let keys = (0..16384)
            .map(|i| ScalarValue::Int64(if duplicate { i % 2 } else { i }))
            .collect::<Vec<_>>();
        let batch = scalar_batch(schema.clone(), &[&keys]);
        agg.ingest_batch(&mut state, &batch).unwrap();
        assert_eq!(matches!(state, DriverAggState::Radix(_)), !duplicate);
    }
    let out = agg.finalize_parallel(vec![state], 4, 512).unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 16384);
    assert!(out.iter().any(|b| {
        (0..b.num_rows).any(|i| {
            b.column(0).get_scalar(i) == ScalarValue::Int64(0)
                && b.column(1).get_scalar(i) == ScalarValue::Int64(8193)
        })
    }));
}

#[test]
fn radix_utf8_groups_preserve_slabs_and_merge_dictionary_nulls() {
    use goose_vector::ConstantVector;

    use crate::operators::hash_agg::shared::SavedLocal;

    let long_const = "long_constant_grouping_value_exceeding_inline_limit";
    let long_flat = "long_flat_row_value_with_its_own_backing_slab";
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)]));
    let mut agg = HashAggExec::new(
        vec![col("k")],
        &[],
        &schema,
        HashAggMode::Single,
        Arc::clone(&schema),
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    agg.enable_shared_partitions(&schema, 4, None, false);
    let radix_parts = shared::compute_radix_partitions(4, 56, None);

    let const_batch = |rows: usize| {
        let key_col = Arc::new(Vector::Constant(ConstantVector {
            value: ScalarValue::Utf8(long_const.to_owned()),
            len: rows,
        }));
        RowVector::new(schema.clone(), vec![key_col]).unwrap()
    };
    let flat_batch = |rows: usize, tag: &str| {
        let key_vals = (0..rows)
            .map(|i| ScalarValue::Utf8(format!("{long_flat}_{tag}_{i}")))
            .collect::<Vec<_>>();
        scalar_batch(schema.clone(), &[&key_vals])
    };

    for const_first in [true, false] {
        let mut local = Utf8AggTable::new(Arc::new(Vec::new()), 4);
        local.find_or_insert_null();
        let saved = SavedLocal::Utf8(vec![local]);
        let mut stage =
            shared::DriverRadixStage::new(saved, 0, &[DataType::Utf8], &[], false, radix_parts);
        let first = if const_first {
            const_batch(3)
        } else {
            flat_batch(4, "a")
        };
        let second = if const_first {
            flat_batch(4, "a")
        } else {
            const_batch(3)
        };
        let third = flat_batch(2, "b");
        let dictionary = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::new(
                Vector::from_scalars(
                    &DataType::Utf8,
                    &[
                        ScalarValue::Utf8(long_const.to_owned()),
                        ScalarValue::Null(DataType::Utf8),
                    ],
                )
                .unwrap(),
            ),
            indices: vec![0, 1, 0].into(),
            nulls: Some(Bitmap::from_bools(&[false, true, true])),
        }));
        let fourth = RowVector::new(schema.clone(), vec![dictionary]).unwrap();
        for b in [first, second, third, fourth] {
            stage.hash_buf.resize(b.num_rows, 0);
            goose_vector::hash_vector(b.column(0), &mut stage.hash_buf, false);
            stage
                .scatter_batch(&[Arc::clone(b.column(0))], &[], &[], b.num_rows)
                .unwrap();
        }
        assert!(
            stage.memory_with_slabs(&mut crate::memory_pool::SharedSlabs::default())
                >= long_const.len()
        );
        let out = agg
            .finalize_parallel(vec![DriverAggState::Radix(Box::new(stage))], 4, 256)
            .unwrap();
        let mut keys = Vec::new();
        let mut null_groups = 0;
        for batch in out {
            for r in 0..batch.num_rows {
                match batch.column(0).get_scalar(r) {
                    ScalarValue::Null(_) => null_groups += 1,
                    ScalarValue::Utf8(k) => keys.push(k),
                    _ => panic!("expected nullable Utf8 key"),
                }
            }
        }
        assert_eq!(null_groups, 1);
        keys.sort();
        assert_eq!(
            keys,
            vec![
                long_const.to_owned(),
                format!("{long_flat}_a_0"),
                format!("{long_flat}_a_1"),
                format!("{long_flat}_a_2"),
                format!("{long_flat}_a_3"),
                format!("{long_flat}_b_0"),
                format!("{long_flat}_b_1"),
            ]
        );
    }
}

#[test]
fn compact_dictionary_groups_only_selected_codes_across_batches() {
    use goose_vector::AlignedBuffer;
    use goose_vector::Bitmap;
    use goose_vector::DictionaryVector;
    use goose_vector::SelectivityVector;
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let agg = HashAggExec::new(
        vec![col("s")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        Arc::new(Schema::new(vec![
            schema.fields[0].clone(),
            Field::new("n", DataType::Int64, false),
        ])),
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut state = agg.new_driver_state();
    let mut counts = HashMap::new();
    for name in ["first", "second"] {
        let values = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8(name.into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("common".into()),
                ScalarValue::Utf8("unused".into()),
            ],
        )
        .unwrap();
        let vec = Arc::new(Vector::Dictionary(DictionaryVector {
            values: Arc::new(values),
            indices: AlignedBuffer::from_slice(
                &(0..256).map(|i| (i % 3) as u32).collect::<Vec<_>>(),
            ),
            nulls: Some(Bitmap::from_bools(
                &(0..256).map(|i| i % 7 != 0).collect::<Vec<_>>(),
            )),
        }));
        let selected = (0..256).map(|i| i % 5 != 0).collect::<Vec<_>>();
        for (i, &keep) in selected.iter().enumerate() {
            if keep {
                *counts.entry(vec.get_scalar(i)).or_insert(0i64) += 1;
            }
        }
        let batch = RowVector::new(schema.clone(), vec![vec])
            .unwrap()
            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(
                &selected,
            )));
        for start in (0..256).step_by(64) {
            let mut slice = batch.slice(start, 64);
            if start == 128 {
                // A flat batch can reuse the same local hash scratch between dictionary slices.
                slice.columns[0] = Arc::new(Vector::Flat(slice.columns[0].to_flat()));
            }
            agg.ingest_batch(&mut state, &slice).unwrap();
        }
    }
    for batch in agg.finalize_parallel(vec![state], 1, 128).unwrap() {
        for i in 0..batch.num_rows {
            assert_eq!(
                batch.column(1).get_scalar(i),
                ScalarValue::Int64(counts.remove(&batch.column(0).get_scalar(i)).unwrap())
            );
        }
    }
    assert!(counts.is_empty());
}

#[test]
fn dictionary_pair_groups_use_observed_values_across_codebooks() {
    let mut table = GenericAggTable::new(vec![DataType::Utf8; 2], Arc::new(vec![]), 16);
    let mut expected = HashMap::new();
    for offset in [0, 1] {
        let values = ["same", "same", "long out-of-line value", "unused"]
            .map(|s| ScalarValue::Utf8(s.into()));
        let mut values = values.to_vec();
        values.push(ScalarValue::Null(DataType::Utf8));
        values.rotate_left(offset);
        let keys = [1, 3].map(|stride| {
            Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                values: Arc::new(Vector::from_scalars(&DataType::Utf8, &values).unwrap()),
                indices: (0..2048u32)
                    .map(|r| r / stride % 5)
                    .collect::<Vec<_>>()
                    .into(),
                nulls: None,
            }))
        });
        // The second batch sees new pairs in the same codebooks, the third only known pairs.
        let repeated: Vec<_> = (0..2048).step_by(15).collect();
        for rows in [repeated.clone(), (0..256).step_by(2).collect(), repeated] {
            let mut gids = Vec::new();
            table
                .dictionary_pairs(&keys, &rows, rows.len(), &mut gids)
                .unwrap();
            for (&r, gid) in rows.iter().zip(gids) {
                let pair = keys.each_ref().map(|col| col.get_scalar(r));
                let next = expected.len() as u32;
                assert_eq!(gid, *expected.entry(pair).or_insert(next));
            }
        }
        assert_eq!(table.num_groups, expected.len());
    }
}

#[test]
fn adjacent_integer_groups_reuse_lookups_only_with_exact_active_key_equality() {
    use std::collections::HashMap;

    fn check(keys: &[Option<i64>], rows: &[usize], expected_lookups: usize) {
        let mut table = HashMap::new();
        let mut probes = 0;
        let mut out = Vec::new();
        super::table::integer_group_ids(
            rows.iter().copied(),
            |r| keys[r],
            |_, key| {
                probes += 1;
                let next = table.len() as u32;
                *table.entry(key).or_insert(next)
            },
            &mut out,
        );
        let mut reference = HashMap::new();
        let expected: Vec<_> = rows
            .iter()
            .map(|&r| {
                let n = reference.len() as u32;
                *reference.entry(keys[r]).or_insert(n)
            })
            .collect();
        assert_eq!(out, expected);
        assert_eq!(probes, expected_lookups);
    }

    // Equal keys recur after different groups and across raw NULL payloads.
    let keys: Vec<_> = (0..128)
        .map(|r| [Some(i64::MIN), None, Some(i64::MAX), None][r / 4 % 4])
        .collect();
    let all: Vec<_> = (0..128).collect();
    check(&keys, &all, 32);
    check(
        &keys,
        &all.iter().copied().step_by(2).collect::<Vec<_>>(),
        32,
    );
    check(&[None; 128], &all, 1);
    let independent: Vec<_> = (0..128).map(|r| Some(r % 9)).collect();
    check(&independent, &all, 128);
    // Partial and final aggregate batches may have long equal prefixes followed by unique groups.
    let mut partial = vec![Some(42); 32];
    partial.extend((0..96).map(|n| Some(n + 100)));
    check(&partial, &all, 97);
}

#[test]
fn integer_group_reuse_merges_every_selected_partial() {
    let key = Field::new("k", DataType::Int64, true);
    let output = Arc::new(Schema::new(vec![
        key.clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &Schema::new(vec![key]),
        HashAggMode::Single,
        output,
        2,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut state = agg.new_driver_state();
    let mut expected = HashMap::new();
    for batch_number in 0..2 {
        let mut keys = vec![];
        let mut counts = vec![];
        let mut selected = vec![];
        for i in 0..128 {
            let k = if (i / 8) % 3 == 1 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i / 8 % 5) as i64)
            };
            let n = 17 * batch_number + i as i64 + 1;
            let active = i % 3 != 0;
            if active {
                *expected.entry(k.clone()).or_insert(0i64) += n;
            }
            keys.push(k);
            counts.push(ScalarValue::Int64(n));
            selected.push(active);
        }
        let batch = scalar_batch(agg.partial_state_schema(), &[&keys, &counts]).with_selection(
            goose_vector::SelectivityVector::from_bitmap(Bitmap::from_bools(&selected)),
        );
        agg.ingest_partial_batch(&mut state, &batch, None).unwrap();
    }
    for batch in agg.finalize_parallel(vec![state], 1, 11).unwrap() {
        for r in 0..batch.num_rows {
            let k = batch.column(0).get_scalar(r);
            assert_eq!(
                batch.column(1).get_scalar(r),
                ScalarValue::Int64(expected.remove(&k).unwrap())
            );
        }
    }
    assert!(expected.is_empty());
}

#[test]
fn short_categorical_pairs_require_exact_values_and_only_visit_selected_rows() {
    let mut table =
        GenericAggTable::new(vec![DataType::Utf8, DataType::Utf8], Arc::new(vec![]), 16);
    let pairs = [
        (Some(""), None),
        (None, Some("")),
        (Some("a"), Some("é")),
        (Some("a\0"), Some("é")),
        // Both pairs start at the same cache slot.
        (Some("A"), Some("F")),
        (Some("a\0"), Some("F")),
    ];
    let values = |pairs: &[(Option<&str>, Option<&str>)]| {
        [0, 1].map(|column| {
            Vector::from_scalars(
                &DataType::Utf8,
                &pairs
                    .iter()
                    .map(|&(a, b)| {
                        (if column == 0 { a } else { b })
                            .map_or(ScalarValue::Null(DataType::Utf8), |s| {
                                ScalarValue::Utf8(s.into())
                            })
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap()
        })
    };
    let seeds = values(&pairs);
    let seed_keys = seeds.each_ref().map(ResolvedKeyVec::from_vector);
    let seeds = seed_keys.each_ref().map(ResolvedKeyVec::as_reader);
    let mut out = vec![];
    table.probe_batch(None, &seeds, &[17; 6], &[], &mut out);
    assert_eq!(out, vec![0, 1, 2, 3, 4, 5]);
    let mut batch = (0..192).map(|r| pairs[r % 6]).collect::<Vec<_>>();
    batch[17] = (Some("external value spanning buffers"), Some("y"));
    batch[18] = (Some("A"), Some("O"));
    let input = values(&batch);
    let identity = (0..192).collect::<Vec<u32>>();
    let mixed = [
        Vector::Dictionary(goose_vector::DictionaryVector {
            values: Arc::new(input[0].clone()),
            indices: goose_vector::AlignedBuffer::from_slice(&identity),
            nulls: None,
        }),
        input[1].clone(),
    ];
    for input in [&input, &mixed] {
        let input_keys = input.each_ref().map(ResolvedKeyVec::from_vector);
        let readers = input_keys.each_ref().map(ResolvedKeyVec::as_reader);
        let selected = (0..192)
            .filter(|&r| r != 17 && r != 18 && r % 7 != 1)
            .collect::<Vec<_>>();
        assert!(
            table
                .short_pair_groups(&readers, &selected, selected.len(), &mut out)
                .is_some()
        );
        assert_eq!(
            out,
            selected.iter().map(|r| (r % 6) as u32).collect::<Vec<_>>()
        );
        assert!(
            table
                .short_pair_groups(&readers, &[], 192, &mut out)
                .is_none()
        );
        let with_new_pair = (0..192).filter(|&r| r != 17).collect::<Vec<_>>();
        assert!(
            table
                .short_pair_groups(&readers, &with_new_pair, with_new_pair.len(), &mut out)
                .is_none()
        );
    }

    // The ordinary insertion path can establish a new group between cached probes.
    let added = values(&[batch[18]]);
    let added_keys = added.each_ref().map(ResolvedKeyVec::from_vector);
    let added_readers = added_keys.each_ref().map(ResolvedKeyVec::as_reader);
    out.clear();
    table.probe_batch(None, &added_readers, &[17], &[], &mut out);
    assert_eq!(out, [6]);
    let repeated = values(&[batch[18]; 64]);
    let repeated_keys = repeated.each_ref().map(ResolvedKeyVec::from_vector);
    let readers = repeated_keys.each_ref().map(ResolvedKeyVec::as_reader);
    table
        .short_pair_groups(&readers, &[], 64, &mut out)
        .unwrap();
    assert_eq!(out, [6; 64]);
}

#[test]
fn staged_groups_survive_radix_partition_budget_miss_before_emission() {
    use goose_vector::SpillRuntime;

    use crate::memory_pool::MemoryPool;
    use crate::memory_pool::MemoryReservation;

    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("n", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
    ]));
    let candidates = (0..24000).map(ScalarValue::Int64).collect::<Vec<_>>();
    let values = Vector::from_scalars(&DataType::Int64, &candidates).unwrap();
    let mut hashes = vec![0; values.len()];
    goose_vector::hash_vector(&values, &mut hashes, false);
    let keys = candidates
        .into_iter()
        .zip(hashes)
        .filter(|(_, h)| (h >> 48) & 3 == 0)
        .take(4096)
        .map(|(v, _)| v)
        .collect::<Vec<_>>();
    assert_eq!(keys.len(), 4096);
    let keys_vec = Arc::new(Vector::from_scalars(&DataType::Int64, &keys).unwrap());
    for (headroom, expect_spill) in [(4 << 20, false), (240 << 10, true)] {
        let pool = MemoryPool::new(4 << 20);
        let mut exec = HashAggExec::new(
            vec![col("k")],
            &[count_star(), goose_ir::sum(col("k"))],
            &schema,
            HashAggMode::Single,
            output.clone(),
            4,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        exec.enable_shared_partitions(&schema, 2, Some(1), true);
        let exec = Arc::new(exec);
        let scratch = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let coord =
            spill::AggSpillCoordinator::new(exec.clone(), scratch.clone(), 256, Some(&pool), 2);
        let mut states = Vec::new();
        for driver in 0..2 {
            let mut charge = MemoryReservation::new(Some(pool.clone()), "RadixTestInput");
            if driver == 0 {
                // The driver reservation is released before external replay.
                charge.try_grow(pool.limit_bytes() - headroom).unwrap();
            }
            let saved = shared::SavedLocal::I64(vec![I64AggTable::with_config(
                &DataType::Int64,
                exec.agg_specs.clone(),
                16,
            )]);
            let mut stage = shared::DriverRadixStage::new(
                saved,
                0,
                &[DataType::Int64],
                &[None, Some(DataType::Int64)],
                false,
                4,
            );
            stage.hash_buf.resize(keys.len(), 0);
            goose_vector::hash_vector(&keys_vec, &mut stage.hash_buf, false);
            stage
                .scatter_batch(
                    std::slice::from_ref(&keys_vec),
                    &[None, Some(keys_vec.clone())],
                    &[],
                    keys.len(),
                )
                .unwrap();
            states.push((DriverAggState::Radix(Box::new(stage)), charge));
        }
        let result = coord
            .finalize(states, None, Some(pool.clone()), None, None)
            .unwrap();
        let mut expected = keys.iter().cloned().collect::<HashSet<_>>();
        result
            .visit_batches(Some(&pool), |b| {
                for r in 0..b.num_rows {
                    let key = b.column(0).get_scalar(r);
                    assert!(expected.remove(&key));
                    assert_eq!(b.column(1).get_scalar(r), ScalarValue::Int64(2));
                    assert_eq!(
                        b.column(2).get_scalar(r).as_integer(),
                        key.as_integer().map(|k| k * 2)
                    );
                }
                Ok(())
            })
            .unwrap();
        assert!(expected.is_empty());
        assert_eq!(coord.has_spilled(), expect_spill);
        assert_eq!(scratch.bytes_spilled() > 0, expect_spill);
        drop(result);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn centered_integer_stddev_preserves_nulls_and_small_spreads_in_radix() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("dev", DataType::Float64, true),
    ]));
    let expr = Expr::Aggregate {
        func: AggFunc::StddevSampCentered,
        args: vec![col("v")],
        data_type: DataType::Float64,
        distinct: false,
        filter: None,
        order_by: vec![],
    };
    for (mode, radix) in [
        (HashAggMode::Single, false),
        (HashAggMode::Single, true),
        (HashAggMode::Partial, true),
    ] {
        let stage_output = if mode == HashAggMode::Partial {
            let mut fields = vec![schema.field(0).clone()];
            fields.extend(
                AggSpec::from_expr(&expr, &schema)
                    .unwrap()
                    .partial_fields(0),
            );
            Arc::new(Schema::new(fields))
        } else {
            output.clone()
        };
        let mut agg = HashAggExec::new(
            vec![col("k")],
            std::slice::from_ref(&expr),
            &schema,
            mode.clone(),
            stage_output.clone(),
            8,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        if radix {
            let host = goose_ir::GlobalContext::isolated()
                .env("GOOSE_HASH_AGG_RADIX_MIN_ROWS", "0")
                .build();
            let _guard = host.enter();
            agg.enable_shared_partitions(&schema, 2, None, false);
        }
        let mut states = Vec::new();
        for driver in 0..2 {
            let mut state = agg.new_driver_state();
            let keys: Vec<_> = (0..8192).map(ScalarValue::Int64).collect();
            let vals: Vec<_> = (0..8192)
                .map(|k| match (k, driver) {
                    (0, _) | (1, 1) => ScalarValue::Null(DataType::Int64),
                    _ => ScalarValue::Int64(i64::MAX - driver),
                })
                .collect();
            agg.ingest_batch(&mut state, &scalar_batch(schema.clone(), &[&keys, &vals]))
                .unwrap();
            assert_eq!(matches!(state, DriverAggState::Radix(_)), radix);
            agg.ingest_batch(
                &mut state,
                &scalar_batch(
                    schema.clone(),
                    &[
                        &[ScalarValue::Int64(2)],
                        &[ScalarValue::Int64(i64::MAX - 2 - driver)],
                    ],
                ),
            )
            .unwrap();
            states.push(state);
        }
        let mut batches = agg.finalize_parallel(states, 2, 1024).unwrap();
        if mode == HashAggMode::Partial {
            let mut final_agg = HashAggExec::new(
                vec![col("k")],
                std::slice::from_ref(&expr),
                &stage_output,
                HashAggMode::Final,
                output.clone(),
                8,
                OperatorMetrics::new_arc(),
            )
            .unwrap();
            final_agg.enable_shared_partitions(&stage_output, 2, None, false);
            let mut states = vec![final_agg.new_driver_state(), final_agg.new_driver_state()];
            for (index, batch) in batches.iter().enumerate() {
                let state = &mut states[index % 2];
                final_agg.ingest_batch(state, batch).unwrap();
            }
            batches = final_agg.finalize_parallel(states, 2, 1024).unwrap();
        }
        assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 8192);
        for b in batches {
            for i in 0..b.num_rows {
                let key = b.column(0).get_scalar(i).as_integer().unwrap();
                let value = b.column(1).get_scalar(i);
                if key < 2 {
                    assert_eq!(value, ScalarValue::Null(DataType::Float64));
                } else {
                    let expected = if key == 2 {
                        (5.0_f64 / 3.0).sqrt()
                    } else {
                        0.5_f64.sqrt()
                    };
                    let ScalarValue::Float64(v) = value else {
                        panic!("missing standard deviation")
                    };
                    assert!((v - expected).abs() < 1e-12);
                }
            }
        }
    }
}

#[test]
fn row_probe_index_expands_under_load_only_when_replacement_fits() {
    use crate::memory_pool::MemoryReservation;
    let mut t = GenericAggTable::new(vec![DataType::Int64, DataType::Int64], Arc::new(vec![]), 64);
    let col = Vector::from_scalars(
        &DataType::Int64,
        &(0..23).map(ScalarValue::Int64).collect::<Vec<_>>(),
    )
    .unwrap();
    let resolved = ResolvedKeyVec::from_vector(&col);
    let readers = [resolved.as_reader(), resolved.as_reader()];
    let pool = crate::MemoryPool::new(768);
    let mut retained = MemoryReservation::new(Some(Arc::clone(&pool)), "test");
    retained.try_grow(256).unwrap();
    let mut other = MemoryReservation::new(Some(pool.clone()), "other driver");
    for r in 0..22 {
        assert_eq!(t.find_or_insert_row(&readers, r, r as u64), r as u32);
    }
    t.reserve_probe_slots(Some(&mut retained));
    assert_eq!(t.slots.len(), 64);
    assert_eq!(t.find_or_insert_row(&readers, 22, 22), 22);
    other.try_grow(1).unwrap();
    t.reserve_probe_slots(Some(&mut retained));
    assert_eq!((t.slots.len(), retained.bytes()), (64, 256));
    other.shrink(1);
    t.reserve_probe_slots(Some(&mut retained));
    assert_eq!((t.slots.len(), retained.bytes()), (128, 512));
    assert_eq!(pool.peak_bytes(), 768);
    t.reserve_probe_slots(Some(&mut retained));
    assert_eq!(t.slots.len(), 128);
    for r in 0..23 {
        assert_eq!(t.find_or_insert_row(&readers, r, r as u64), r as u32);
    }
    drop(t);
    drop(retained);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn probe_slot_growth_stays_charged_between_ingest_and_state_measurement() {
    use crate::memory_pool::MemoryReservation;
    fn slot_bytes(state: &DriverAggState) -> usize {
        match state {
            DriverAggState::Row(AdaptiveState::Local { table, .. }) => {
                size_of_val(table.slots.as_slice())
            }
            DriverAggState::Row(AdaptiveState::Partitioned { partitions, .. }) => partitions
                .iter()
                .map(|part| size_of_val(part.slots.as_slice()))
                .sum(),
            _ => unreachable!(),
        }
    }
    for partitions in [1, 2] {
        let pool = crate::MemoryPool::new(1 << 20);
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("n", DataType::Int64, false),
        ]));
        let agg = HashAggExec::new(
            vec![col("s"), col("n")],
            &[],
            &schema,
            HashAggMode::Single,
            schema.clone(),
            partitions,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        let strings = vec![ScalarValue::Utf8("inline-key".into()); 38];
        let ints = (0..38).map(ScalarValue::Int64).collect::<Vec<_>>();
        let batch = scalar_batch(schema, &[&strings, &ints]);
        let mut state = agg.new_driver_state();
        let mut retained = MemoryReservation::new(Some(pool.clone()), "driver A");
        agg.ingest_batch(&mut state, &batch.slice(0, 1)).unwrap();
        state.promote_if_needed(partitions, 0);
        agg.ingest_batch(&mut state, &batch).unwrap();
        let (private, slabs) = state.memory_breakdown();
        retained.resize_state(private, slabs).unwrap();
        let slots_before = slot_bytes(&state);
        let available_before = pool.available_bytes();

        agg.ingest_driver_batch(&mut state, &batch, Some(&mut retained))
            .unwrap();
        let growth = slot_bytes(&state) - slots_before;
        assert!(
            growth > 0,
            "expected a larger index in {partitions} partition(s)"
        );
        let mut competitor = MemoryReservation::new(Some(pool.clone()), "driver B");
        assert!(
            competitor.try_grow(available_before - growth + 1).is_err(),
            "driver B could reserve driver A's live slots"
        );
        competitor.try_grow(pool.available_bytes()).unwrap();
        let (private, slabs) = state.memory_breakdown();
        retained.resize_state(private, slabs).unwrap();
        drop(state);
        drop(retained);
        drop(competitor);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn mandatory_slot_growth_reserves_replacement_before_updating_counts() {
    use crate::memory_pool::MemoryReservation;
    let schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, false),
        Field::new("k", DataType::Int64, false),
    ]));
    let mut fields = schema.fields.clone();
    fields.push(Field::new("n", DataType::Int64, false));
    let pool = crate::MemoryPool::new(1 << 20);
    let agg = HashAggExec::new(
        vec![col("s"), col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        Arc::new(Schema::new(fields)),
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    let make = |keys: &[i64]| {
        let names = vec![ScalarValue::Utf8("composite".into()); keys.len()];
        let ints = keys
            .iter()
            .copied()
            .map(ScalarValue::Int64)
            .collect::<Vec<_>>();
        scalar_batch(schema.clone(), &[&names, &ints])
    };
    let mut state = agg.new_driver_state();
    let mut retained = MemoryReservation::new(Some(pool.clone()), "driver");
    agg.ingest_driver_batch(
        &mut state,
        &make(&(0..20).collect::<Vec<_>>()),
        Some(&mut retained),
    )
    .unwrap();
    let (private, slabs) = state.memory_breakdown();
    retained.resize_state(private, slabs).unwrap();
    let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
    // 64 old slots are already charged. Growing to 128 requires another 512 bytes.
    competitor.try_grow(pool.available_bytes() - 511).unwrap();
    let batch = make(&std::iter::once(0).chain(20..45).collect::<Vec<_>>());
    let denied = agg.ingest_driver_batch(&mut state, &batch, Some(&mut retained));
    assert_eq!(
        denied.unwrap_err().code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
    competitor.shrink(1);
    agg.ingest_driver_batch(&mut state, &batch, Some(&mut retained))
        .unwrap();
    // The old array was freed. The new one remains live before the driver's measurement.
    assert_eq!(pool.peak_bytes(), pool.limit_bytes());
    assert!(competitor.try_grow(257).is_err());
    drop(competitor);
    let mut seen = std::collections::BTreeMap::new();
    for b in agg.finalize_parallel(vec![state], 1, 128).unwrap() {
        for row in 0..b.num_rows {
            let key = b.column(1).get_scalar(row).as_integer().unwrap();
            let count = b.column(2).get_scalar(row).as_integer().unwrap();
            assert!(seen.insert(key, count).is_none());
        }
    }
    assert_eq!(seen.len(), 45);
    for key in 0..45 {
        assert_eq!(seen[&key], if key == 0 { 2 } else { 1 });
    }
}

#[test]
fn merging_existing_groups_needs_no_replacement_and_a_new_key_pays_the_peak() {
    use crate::memory_pool::MemoryReservation;
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let make = |keys: std::ops::Range<i64>| {
        let mut state = agg.new_driver_state();
        let keys = keys.map(ScalarValue::Int64).collect::<Vec<_>>();
        agg.ingest_batch(&mut state, &scalar_batch(schema.clone(), &[&keys]))
            .unwrap();
        let DriverAggState::I64(AdaptiveState::Local { table, .. }) = state else {
            unreachable!()
        };
        table
    };
    let mut table = make(0..44);
    let pool = crate::MemoryPool::new(768);
    let mut retained = MemoryReservation::new(Some(pool.clone()), "destination index");
    retained.try_grow(256).unwrap();
    let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
    competitor.try_grow(512).unwrap();
    table.merge_from(&mut make(0..44), &mut retained).unwrap();
    assert_eq!(
        (table.num_groups, table.slots.len(), retained.bytes()),
        (44, 64, 256)
    );
    competitor.shrink(511);
    assert_eq!(
        table
            .merge_from(&mut make(43..45), &mut retained)
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
    assert_eq!(table.num_groups, 44);
    competitor.shrink(1);
    table.merge_from(&mut make(43..45), &mut retained).unwrap();
    assert_eq!(
        (table.num_groups, table.slots.len(), retained.bytes()),
        (45, 128, 512)
    );
    assert!(competitor.try_grow(257).is_err());
    let counts = table.accs.emit_columns(0, 45, HashAggMode::Single).unwrap();
    for group in 0..45 {
        let expected = match group {
            43 => 3,
            44 => 1,
            _ => 2,
        };
        assert_eq!(counts[0].get_scalar(group), ScalarValue::Int64(expected));
    }
}

#[test]
fn partitioned_final_retry_does_not_merge_a_sparse_batch_twice() {
    use crate::memory_pool::MemoryReservation;
    let pool = crate::MemoryPool::new(1 << 20);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let mut agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        2,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    agg.num_partitions = 2;
    let DriverAggState::I64(AdaptiveState::Local { table, .. }) = agg.new_driver_state() else {
        unreachable!()
    };
    let mut state = DriverAggState::I64(AdaptiveState::Partitioned {
        partitions: table.split_into_partitions(2),
        hash_buf: vec![],
        part_rows: vec![vec![], vec![]],
        part_gids: vec![vec![], vec![]],
        rows_seen: 0,
        radix_decided: false,
        preagg_prev_rows: 0,
        preagg_prev_groups: 0,
        preagg_next_check_rows: 0,
    });
    let keys: Vec<Vec<_>> = (0..2)
        .map(|part| {
            (0_i64..)
                .filter(|&k| (goose_ir::hash::hash_u64(k as u64) >> 48) & 1 == part)
                .take(23)
                .collect()
        })
        .collect();
    let batch = |keys: &[i64], counts: &[i64]| {
        let values = |v: &[i64]| {
            v.iter()
                .copied()
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>()
        };
        scalar_batch(
            agg.partial_state_schema(),
            &[&values(keys), &values(counts)],
        )
    };
    let mut retained = MemoryReservation::new(Some(pool.clone()), "driver");
    let initial: Vec<_> = keys
        .iter()
        .flat_map(|part| part[..22].iter().copied())
        .collect();
    agg.ingest_partial_batch(&mut state, &batch(&initial, &[1; 44]), Some(&mut retained))
        .unwrap();
    let (private, slabs) = state.memory_breakdown();
    retained.resize_state(private, slabs).unwrap();

    // Each partition's 23rd group requires 256 bytes while its old 128 bytes are live.
    let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
    competitor.try_grow(pool.available_bytes() - 256).unwrap();
    let input = batch(
        &[keys[0][0], keys[0][22], -1, keys[1][0], keys[1][22]],
        &[2, 3, 99, 2, 3],
    )
    .with_selection(goose_vector::SelectivityVector::from_bitmap(
        Bitmap::from_bools(&[true, true, false, true, true]),
    ));
    assert_eq!(
        agg.ingest_partial_batch(&mut state, &input, Some(&mut retained))
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
    let DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) = &state else {
        unreachable!()
    };
    assert_eq!(
        (partitions[0].slots.len(), partitions[1].slots.len()),
        (64, 32)
    );
    competitor.shrink(128);
    agg.ingest_partial_batch(&mut state, &input, Some(&mut retained))
        .unwrap();
    drop(competitor);
    let mut expected: std::collections::BTreeMap<_, _> =
        initial.into_iter().map(|k| (k, 1)).collect();
    for part in keys {
        expected.insert(part[0], 3);
        expected.insert(part[22], 3);
    }
    for b in agg.finalize_parallel(vec![state], 1, 128).unwrap() {
        for row in 0..b.num_rows {
            let key = b.column(0).get_scalar(row).as_integer().unwrap() as i64;
            assert_eq!(
                b.column(1).get_scalar(row),
                ScalarValue::Int64(expected.remove(&key).unwrap())
            );
        }
    }
    assert!(expected.is_empty());
}

#[test]
fn metered_dictionary_hits_keep_cached_group_ids_with_and_without_headroom() {
    use crate::memory_pool::MemoryReservation;

    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let pool = crate::MemoryPool::new(1 << 20);
    let agg = HashAggExec::new(
        vec![col("s")],
        &[],
        &schema,
        HashAggMode::Single,
        schema.clone(),
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    let keys = |start, end| {
        (start..end)
            .map(|i| ScalarValue::Utf8(format!("dictionary entry {i}")))
            .collect::<Vec<_>>()
    };
    let values = Arc::new(Vector::from_scalars(&DataType::Utf8, &keys(0, 10)).unwrap());
    let batch = RowVector::new(
        schema.clone(),
        vec![Arc::new(Vector::Dictionary(
            goose_vector::DictionaryVector {
                indices: (0..1024).map(|r| r % 10).collect::<Vec<_>>().into(),
                values: values.clone(),
                nulls: None,
            },
        ))],
    )
    .unwrap();
    for extra in [0, 30] {
        let mut state = agg.new_driver_state();
        let mut driver = MemoryReservation::new(Some(pool.clone()), "driver");
        if extra > 0 {
            agg.ingest_driver_batch(
                &mut state,
                &scalar_batch(schema.clone(), &[&keys(10, 10 + extra)]),
                Some(&mut driver),
            )
            .unwrap();
        }
        agg.ingest_driver_batch(&mut state, &batch, Some(&mut driver))
            .unwrap();
        let (private, slabs) = state.memory_breakdown();
        driver.resize_state(private, slabs).unwrap();
        let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
        competitor.try_grow(pool.available_bytes()).unwrap();
        let scratch = |state: &DriverAggState| {
            let DriverAggState::Utf8(AdaptiveState::Local {
                table, hash_buf, ..
            }) = state
            else {
                unreachable!()
            };
            assert!(Arc::ptr_eq(
                &table.keys.dictionary.upgrade().unwrap(),
                &values
            ));
            assert_eq!(table.num_groups, 10 + extra);
            hash_buf.clone()
        };
        let cached = scratch(&state);
        // Ten possible keys either fit outright or need exact admission under
        // pressure. Neither path may clear the native code-to-group mapping.
        assert!(
            index_budget::admit(&mut state, &batch.columns, &batch, Some(&mut driver))
                .unwrap()
                .is_none()
        );
        assert_eq!(scratch(&state), cached);
        agg.ingest_driver_batch(&mut state, &batch, Some(&mut driver))
            .unwrap();
        assert_eq!(scratch(&state), cached);
    }
}

#[test]
fn non_radix_finalize_spills_denied_string_merges_before_emitting_groups() {
    use crate::memory_pool::MemoryReservation;
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    for partitions in [1, 4] {
        let pool = crate::MemoryPool::new(16 << 20);
        let agg = Arc::new(
            HashAggExec::new(
                vec![col("s")],
                &[count_star()],
                &schema,
                HashAggMode::Single,
                output.clone(),
                partitions,
                OperatorMetrics::new_arc(),
            )
            .unwrap()
            .with_memory_pool(Some(&pool)),
        );
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let coord = spill::AggSpillCoordinator::new(agg.clone(), disk, 64, Some(&pool), 4);
        let mut expected = std::collections::BTreeMap::new();
        let mut states = Vec::new();
        for d in 0..4 {
            let keys = (d * 1024..d * 1024 + 2048)
                .map(|i| {
                    let key = format!("out-of-line key {i}");
                    *expected.entry(key.clone()).or_insert(0i64) += 1;
                    ScalarValue::Utf8(key)
                })
                .collect::<Vec<_>>();
            let mut state = agg.new_driver_state();
            let mut charge = MemoryReservation::new(Some(pool.clone()), "HashAggDriver");
            agg.ingest_batch_impl(
                &mut state,
                &scalar_batch(schema.clone(), &[&keys]),
                false,
                false,
                false,
                Some(&mut charge),
            )
            .unwrap();
            if partitions > 1 {
                state.promote_if_needed(partitions, 0);
            }
            let (private, slabs) = state.memory_breakdown();
            charge.resize_state(private, slabs).unwrap();
            states.push((state, charge));
        }
        let mut competitor = MemoryReservation::new(Some(pool.clone()), "other query");
        competitor.try_grow(pool.available_bytes()).unwrap();
        assert!(coord.handles_finalization(&states));
        let stream = coord
            .finalize(states, None, Some(pool.clone()), None, None)
            .unwrap();
        assert!(coord.has_spilled());
        stream
            .visit_batches(Some(&pool), |batch| {
                for i in 0..batch.num_rows {
                    let ScalarValue::Utf8(s) = batch.column(0).get_scalar(i) else {
                        unreachable!()
                    };
                    assert_eq!(
                        batch.column(1).get_scalar(i),
                        ScalarValue::Int64(expected.remove(&s).unwrap())
                    );
                }
                Ok(())
            })
            .unwrap();
        assert!(expected.is_empty());
        drop(stream);
        drop(competitor);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn sparse_hits_can_use_row_scratch_when_slot_credit_would_fill_the_pool() {
    use crate::memory_pool::MemoryReservation;
    let pool = crate::MemoryPool::new(1 << 20);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    let keys = (-44..0).map(ScalarValue::Int32).collect::<Vec<_>>();
    let batch = scalar_batch(schema.clone(), &[&keys]);
    let mut state = agg.new_driver_state();
    let mut driver = MemoryReservation::new(Some(pool.clone()), "driver");
    agg.ingest_driver_batch(&mut state, &batch, Some(&mut driver))
        .unwrap();
    let (bytes, slabs) = state.memory_breakdown();
    driver.resize_state(bytes, slabs).unwrap();
    // The 512-byte replacement would consume all remaining space. Only
    // existing groups are selected and their 22 row indices fit comfortably.
    let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
    competitor.try_grow(pool.available_bytes() - 512).unwrap();
    // A million physical dictionary indices point to the same 44 keys. Only the
    // first 22 indices are active. Exact admission must not expand that backing.
    let physical = 1 << 20;
    let labels = Arc::clone(batch.column(0));
    let dict = Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
        indices: (0..physical)
            .map(|i| (i % 44) as u32)
            .collect::<Vec<_>>()
            .into(),
        values: labels,
        nulls: None,
    }));
    let selected = (0..physical).map(|r| r < 22).collect::<Vec<_>>();
    let selection = goose_vector::SelectivityVector::from_bitmap(Bitmap::from_bools(&selected));
    let flat = Arc::new(Vector::Flat(goose_vector::FlatVector::Int32 {
        values: vec![-44; physical].into(),
        nulls: None,
    }));
    for column in [flat, dict] {
        let hits = RowVector::new(schema.clone(), vec![column])
            .unwrap()
            .with_selection(selection.clone());
        agg.ingest_driver_batch(&mut state, &hits, Some(&mut driver))
            .unwrap();
    }

    // Distinct misses need temporary row references. A denied reservation must
    // leave all counts untouched, including a hit at the start of the batch.
    competitor.try_grow(pool.available_bytes() - 64).unwrap();
    let values = (0..22)
        .map(|i| ScalarValue::Int32(if i == 0 { -1 } else { i }))
        .collect::<Vec<_>>();
    let misses = scalar_batch(schema, &[&values]);
    let err = agg
        .ingest_driver_batch(&mut state, &misses, Some(&mut driver))
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    assert!(
        err.message.contains("HashAggAdmissionMisses"),
        "{}",
        err.message
    );
    assert_eq!(pool.available_bytes(), 64);
    drop(competitor);
    agg.ingest_driver_batch(&mut state, &misses, Some(&mut driver))
        .unwrap();
    let batches = agg.finalize_parallel(vec![state], 1, 128).unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 65);
    for b in batches {
        for row in 0..b.num_rows {
            let key = b.column(0).get_scalar(row).as_integer().unwrap();
            assert_eq!(
                b.column(1).get_scalar(row),
                ScalarValue::Int64(match key {
                    -44 => 24,
                    -43..=-23 | -1 => 2,
                    _ => 1,
                })
            );
        }
    }
}

#[test]
fn index_budget_exact_miss_probe_matches_static_packed_hashes() {
    use crate::memory_pool::MemoryReservation;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::UInt8, false),
        Field::new("k1", DataType::UInt16, false),
        Field::new("k2", DataType::Int32, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        schema.field(1).clone(),
        schema.field(2).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let k0: Vec<_> = (0..11u8).map(ScalarValue::UInt8).collect();
    let k1: Vec<_> = (0..11u16).map(|i| ScalarValue::UInt16(i * 10)).collect();
    let k2: Vec<_> = (0..11i32).map(|i| ScalarValue::Int32(2000 + i)).collect();
    let batch = scalar_batch(schema.clone(), &[&k0, &k1, &k2]);

    for promote in [false, true] {
        let pool = crate::MemoryPool::new(16 << 20);
        let agg = HashAggExec::new(
            vec![col("k0"), col("k1"), col("k2")],
            &[count_star()],
            &schema,
            HashAggMode::Single,
            output.clone(),
            4,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        let mut driver = MemoryReservation::new(Some(pool.clone()), "driver");
        let mut state = agg.new_driver_state();
        if promote {
            state.promote_if_needed(4, 0);
        }
        agg.ingest_driver_batch(&mut state, &batch, Some(&mut driver))
            .unwrap();
        let (private, slabs) = state.memory_breakdown();
        driver.resize_state(private, slabs).unwrap();

        // Exhaust all free pool bytes so speculative slot credit fails and
        // exact miss admission must match every existing static-packed group.
        let mut competitor = MemoryReservation::new(Some(pool.clone()), "competitor");
        competitor.try_grow(pool.available_bytes()).unwrap();
        assert!(
            index_budget::admit(&mut state, &batch.columns, &batch, Some(&mut driver))
                .unwrap()
                .is_none()
        );
        agg.ingest_driver_batch(&mut state, &batch, Some(&mut driver))
            .unwrap();
        drop(competitor);

        let batches = agg.finalize_parallel(vec![state], 1, 128).unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 11);
        for b in batches {
            for row in 0..b.num_rows {
                assert_eq!(b.column(3).get_scalar(row), ScalarValue::Int64(2));
            }
        }
    }
}

#[test]
fn partitioned_observation_window_gates_radix_and_honors_env_overrides() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("k2", DataType::Int32, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("k2", DataType::Int32, false),
        Field::new("n", DataType::Int64, false),
    ]));
    let make_batch = |keys: &[i32]| {
        let k0: Vec<_> = keys.iter().map(|&k| ScalarValue::Int32(k)).collect();
        let k1: Vec<_> = keys
            .iter()
            .map(|&k| ScalarValue::Int32(k * 3 + 1))
            .collect();
        let k2: Vec<_> = keys
            .iter()
            .map(|&k| ScalarValue::Int32(k * 7 + 2))
            .collect();
        scalar_batch(schema.clone(), &[&k0, &k1, &k2])
    };

    // 1) Medium-cardinality stream (~10K repeating groups): early 4K window has ~85% uniqueness
    //    (below the 95% fast-exit gate), so it enters Partitioned and waits until 16,384 rows where
    //    u = 10K / 16.384K = 0.610 < 0.75 and locks into Partitioned without staging raw rows.
    let mut agg = HashAggExec::new(
        vec![col("k0"), col("k1"), col("k2")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output.clone(),
        8,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    agg.enable_shared_partitions(&schema, 8, None, false);
    let mut state = agg.new_driver_state();
    for b in 0..6 {
        // Introduce ~12% repeats in the first 4K batch (u ≈ 0.88 < 0.95) and cap at 10K groups.
        let keys: Vec<i32> = (0..4_096)
            .map(|i| {
                let raw = b * 4_096 + i;
                if raw % 8 == 0 {
                    (raw / 8) % 500
                } else {
                    raw % 10_000
                }
            })
            .collect();
        agg.ingest_batch(&mut state, &make_batch(&keys)).unwrap();
        assert!(
            !matches!(state, DriverAggState::Radix(_)),
            "medium-NDV stream should stay out of Radix at batch {b}"
        );
        if b == 1 {
            // After 8,192 rows: promoted to Partitioned, decision still pending.
            assert!(matches!(
                state,
                DriverAggState::Row(AdaptiveState::Partitioned {
                    radix_decided: false,
                    ..
                })
            ));
        }
    }
    assert!(matches!(
        state,
        DriverAggState::Row(AdaptiveState::Partitioned {
            radix_decided: true,
            ..
        })
    ));
    let out = agg.finalize_parallel(vec![state], 8, 1024).unwrap();
    assert!(agg.radix_finalize_note().is_none());
    let total_count: i64 = out
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |r| b.column(3).get_scalar(r)))
        .map(|s| match s {
            ScalarValue::Int64(v) => v,
            other => panic!("unexpected count scalar {other:?}"),
        })
        .sum();
    assert_eq!(total_count, 24_576);

    // 2a) Near-unique high-cardinality stream (u = 1.0 >= 0.95): fast-exits straight into Radix
    //     once Local overflows with >= 1,024 rows, without building Partitioned/SavedLocal tables.
    let mut fast_states = Vec::new();
    for d in 0..2 {
        let mut st = agg.new_driver_state();
        for b in 0..3 {
            let base = d * 100_000 + b * 4_096;
            let keys: Vec<i32> = (0..4_096).map(|i| base + i).collect();
            agg.ingest_batch(&mut st, &make_batch(&keys)).unwrap();
            if b >= 1 {
                assert!(
                    matches!(st, DriverAggState::Radix(_)),
                    "100%-unique stream should fast-exit into Radix once past Local (batch {b})"
                );
            }
        }
        fast_states.push(st);
    }
    let out = agg.finalize_parallel(fast_states, 2, 1024).unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 24_576);
    assert!(
        agg.radix_finalize_note()
            .is_some_and(|n| n.contains("rehashes=") && n.contains("alloc_bytes="))
    );

    // 2b) Moderately-high NDV stream (u ≈ 0.857: below 0.95 fast-exit, above 0.75 radix threshold):
    //     promotes Local -> Partitioned, waits until 16,384 rows, then switches Partitioned ->
    //     Radix while preserving every Partitioned group in SavedLocal.
    let mut states = Vec::new();
    let mut expected_keys = std::collections::HashSet::new();
    for d in 0..2 {
        let mut st = agg.new_driver_state();
        for b in 0..6 {
            let base = d * 100_000 + b * 4_096;
            // Every 7th row (coprime to duplicate_tail stride 16) repeats key 0 => u ≈ 6/7 = 0.857.
            let keys: Vec<i32> = (0..4_096)
                .map(|i| if i % 7 == 0 { d * 100_000 } else { base + i })
                .collect();
            expected_keys.extend(keys.iter().copied());
            agg.ingest_batch(&mut st, &make_batch(&keys)).unwrap();
            if b < 3 {
                assert!(
                    !matches!(st, DriverAggState::Radix(_)),
                    "0.857-unique stream should stay in Partitioned before 16,384 rows (batch {b})"
                );
            } else {
                assert!(
                    matches!(st, DriverAggState::Radix(_)),
                    "0.857-unique stream should enter Radix at >= 16,384 rows (batch {b})"
                );
            }
        }
        states.push(st);
    }
    let out = agg.finalize_parallel(states, 2, 1024).unwrap();
    assert_eq!(
        out.iter().map(|b| b.num_rows).sum::<usize>(),
        expected_keys.len()
    );

    // 3) Sweep overrides via GlobalContext env vars: lower window (8,192 rows) and lower uniqueness
    //    threshold (0.50) switch a 73%-unique stream at 8,192 rows (which stays Partitioned under
    //    the default 0.75 threshold).
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_HASH_AGG_RADIX_MIN_ROWS", "8192")
        .env("GOOSE_HASH_AGG_RADIX_MIN_UNIQUE", "0.50")
        .build();
    let _guard = host.enter();
    let mut tuned = HashAggExec::new(
        vec![col("k0"), col("k1"), col("k2")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        8,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    tuned.enable_shared_partitions(&schema, 8, None, false);
    let mut st = tuned.new_driver_state();
    // 8,192 rows with 6,000 distinct keys (~73.2% unique, below default 0.75, above 0.50).
    for b in 0..2 {
        let keys: Vec<i32> = (0..4_096).map(|i| (b * 4_096 + i) % 6_000).collect();
        tuned.ingest_batch(&mut st, &make_batch(&keys)).unwrap();
    }
    assert!(matches!(st, DriverAggState::Radix(_)));
    let out = tuned.finalize_parallel(vec![st], 8, 1024).unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 6_000);
}

#[test]
fn wide_key_near_unique_stream_fast_exits_directly_from_local_to_radix() {
    let wide_schema = Arc::new(Schema::new(vec![
        Field::new("s0", DataType::Utf8, false),
        Field::new("s1", DataType::Utf8, false),
        Field::new("s2", DataType::Utf8, false),
        Field::new("s3", DataType::Utf8, false),
    ]));
    let wide_output = Arc::new(Schema::new(vec![
        Field::new("s0", DataType::Utf8, false),
        Field::new("s1", DataType::Utf8, false),
        Field::new("s2", DataType::Utf8, false),
        Field::new("s3", DataType::Utf8, false),
        Field::new("n", DataType::Int64, false),
    ]));
    let mut agg = HashAggExec::new(
        vec![col("s0"), col("s1"), col("s2"), col("s3")],
        &[count_star()],
        &wide_schema,
        HashAggMode::Single,
        wide_output,
        64,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    agg.enable_shared_partitions(&wide_schema, 8, None, false);

    // Wide out-of-line UTF-8 keys overflow Local's 256 KiB L2 budget in a single 1,536-row batch
    // (< 4,096 rows). With u = 1.0 >= 0.95 and rows >= 1,024, the driver must exit directly from
    // Local -> Radix (1 saved table) instead of promoting to 64 Partitioned tables first.
    let n = 1_536usize;
    let make_col = |prefix: &str| -> Vec<ScalarValue> {
        (0..n)
            .map(|i| ScalarValue::Utf8(format!("{prefix}_{i:08}_payload_wide_key_value")))
            .collect()
    };
    let c0 = make_col("cat");
    let c1 = make_col("cls");
    let c2 = make_col("brd");
    let c3 = make_col("prd");
    let batch = scalar_batch(wide_schema, &[&c0, &c1, &c2, &c3]);

    let mut st = agg.new_driver_state();
    agg.ingest_batch(&mut st, &batch).unwrap();
    match &st {
        DriverAggState::Radix(stage) => {
            assert_eq!(
                stage.saved_local_table_count(),
                1,
                "wide-key near-unique stream must fast-exit Local -> Radix directly (1 saved table)"
            );
        }
        other => panic!(
            "expected direct Local -> Radix fast-exit on 1,536-row wide-key batch, got {:?}",
            std::mem::discriminant(other)
        ),
    }
    let out = agg.finalize_parallel(vec![st], 8, 1024).unwrap();
    assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), n);
}

#[test]
fn radix_probe_budget_triggers_early_transition_under_tight_memory_without_oom_or_spill() {
    use crate::memory_pool::MemoryPool;
    use crate::memory_pool::MemoryReservation;

    let schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("k2", DataType::Int32, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("k2", DataType::Int32, false),
        Field::new("n", DataType::Int64, false),
        Field::new("s", DataType::Int64, false),
    ]));

    // Tight 8 MiB pool across 4 drivers => radix_probe_budget = 8 MiB / 32 = 256 KiB.
    // Use u = 7/8 = 0.875 (below the 0.95 fast-exit gate, above the 0.75 radix threshold) so
    // ONLY radix_probe_budget can trigger the early transition before 16,384 rows, without OOM
    // or premature disk spill.
    let pool = MemoryPool::new(8 << 20);
    let mut agg = HashAggExec::new(
        vec![col("k0"), col("k1"), col("k2")],
        &[count_star(), goose_ir::sum(col("v"))],
        &schema,
        HashAggMode::Single,
        output.clone(),
        8,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    agg.enable_shared_partitions(&schema, 4, Some(pool.limit_bytes()), true);

    let dir = std::env::temp_dir().join(format!("goose_radix_budget_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let scratch: Arc<dyn goose_vector::SpillRuntime> =
        Arc::new(goose_io::DiskSpillRuntime::new(dir.clone()));
    let spill =
        spill::AggSpillCoordinator::new(Arc::new(agg.clone()), scratch, 1024, Some(&pool), 4);

    let mut retained = MemoryReservation::new(Some(pool.clone()), "driver");
    let mut state = agg.new_driver_state();
    let mut transitioned_at_rows = None;
    let total_rows = 16_384i32;
    let batch_rows = 2_048i32;
    for start in (0..total_rows).step_by(batch_rows as usize) {
        let key_at = |k: i32| if k % 8 == 0 { 0 } else { k };
        let k0: Vec<_> = (start..start + batch_rows)
            .map(|k| ScalarValue::Int32(key_at(k)))
            .collect();
        let k1: Vec<_> = (start..start + batch_rows)
            .map(|k| ScalarValue::Int32(key_at(k) * 5))
            .collect();
        let k2: Vec<_> = (start..start + batch_rows)
            .map(|k| ScalarValue::Int32(key_at(k) * 11))
            .collect();
        let vals: Vec<_> = (start..start + batch_rows)
            .map(|k| ScalarValue::Int64(i64::from(k)))
            .collect();
        let batch = scalar_batch(schema.clone(), &[&k0, &k1, &k2, &vals]);
        let ingest = agg
            .try_ingest_batch(&mut state, &batch, false, true, true, Some(&mut retained))
            .unwrap();
        assert!(
            matches!(ingest, exec::Ingest::Applied),
            "tight-memory high-NDV ingest must not OOM or deny admission at row {start}"
        );
        if transitioned_at_rows.is_none() && matches!(state, DriverAggState::Radix(_)) {
            transitioned_at_rows = Some((start + batch_rows) as usize);
        }
    }
    assert!(
        transitioned_at_rows.is_some_and(|rows| rows < exec::DEFAULT_MIN_RADIX_DECISION_ROWS),
        "expected early Radix transition before 16,384 rows under tight memory, got {transitioned_at_rows:?}"
    );
    state.finish_ingest(&mut retained).unwrap();
    assert!(!spill.has_spilled(), "should not spill during observation");
    let out = agg
        .finish_groups(vec![state], 4, 1024, None, Some(&pool), Some(&spill))
        .unwrap();
    drop(retained);
    assert!(
        !spill.has_spilled(),
        "should finalize cleanly without spill"
    );
    let expected_groups = (total_rows as usize - total_rows as usize / 8) + 1;
    assert_eq!(
        out.iter().map(|b| b.num_rows).sum::<usize>(),
        expected_groups
    );
    let sum_total: i64 = out
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |r| b.column(4).get_scalar(r)))
        .map(|s| match s {
            ScalarValue::Int64(v) => v,
            other => panic!("unexpected sum scalar {other:?}"),
        })
        .sum();
    let expected_sum = i64::from(total_rows) * i64::from(total_rows - 1) / 2;
    assert_eq!(sum_total, expected_sum);
    let _ = std::fs::remove_dir_all(&dir);

    // Low-cardinality query under an even tighter pool (2 MiB / 4 drivers => 64 KiB budget)
    // must remain compact in Local rather than splitting into Partitioned or Radix.
    let tight_pool = MemoryPool::new(2 << 20);
    let mut low_agg = HashAggExec::new(
        vec![col("k0"), col("k1"), col("k2")],
        &[count_star(), goose_ir::sum(col("v"))],
        &schema,
        HashAggMode::Single,
        output,
        8,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&tight_pool));
    low_agg.enable_shared_partitions(&schema, 4, Some(tight_pool.limit_bytes()), false);
    let mut low_retained = MemoryReservation::new(Some(tight_pool), "low-ndv-driver");
    let mut low_state = low_agg.new_driver_state();
    for b in 0..8 {
        let k0: Vec<_> = (0..1_024).map(|i| ScalarValue::Int32(i % 200)).collect();
        let k1: Vec<_> = (0..1_024)
            .map(|i| ScalarValue::Int32((i % 200) * 3))
            .collect();
        let k2: Vec<_> = (0..1_024)
            .map(|i| ScalarValue::Int32((i % 200) * 7))
            .collect();
        let vals: Vec<_> = (0..1_024).map(|_| ScalarValue::Int64(1)).collect();
        let batch = scalar_batch(schema.clone(), &[&k0, &k1, &k2, &vals]);
        let ingest = low_agg
            .try_ingest_batch(
                &mut low_state,
                &batch,
                false,
                true,
                true,
                Some(&mut low_retained),
            )
            .unwrap();
        assert!(matches!(ingest, exec::Ingest::Applied), "batch {b} failed");
        assert!(
            matches!(low_state, DriverAggState::Row(AdaptiveState::Local { .. })),
            "low-NDV query should remain compact in Local under tight pool (batch {b})"
        );
    }
    let low_out = low_agg.finalize_parallel(vec![low_state], 4, 512).unwrap();
    assert_eq!(low_out.iter().map(|b| b.num_rows).sum::<usize>(), 200);
}

#[test]
fn adaptive_partitioned_fanout_stays_compact_on_small_wide_input() {
    // DS20-shaped wide multi-key aggregation: 2 string columns + 2 integer codes + decimal key,
    // ~4,096 distinct groups per driver across 16 drivers. With num_partitions = 64, progressive
    // partitioning must keep each driver at 8 partitions (128 tables total instead of 1,024)
    // rather than eagerly allocating 64 tables per driver.
    let schema = Arc::new(Schema::new(vec![
        Field::new("item_id", DataType::Utf8, false),
        Field::new("item_desc", DataType::Utf8, false),
        Field::new("cat", DataType::Int32, false),
        Field::new("cls", DataType::Int32, false),
        Field::new("price", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("item_id", DataType::Utf8, false),
        Field::new("item_desc", DataType::Utf8, false),
        Field::new("cat", DataType::Int32, false),
        Field::new("cls", DataType::Int32, false),
        Field::new("price", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]));
    let group_exprs = vec![
        col("item_id"),
        col("item_desc"),
        col("cat"),
        col("cls"),
        col("price"),
    ];
    let aggr_exprs = [goose_ir::sum(col("v"))];

    let mut agg = HashAggExec::new(
        group_exprs.clone(),
        &aggr_exprs,
        &schema,
        HashAggMode::Single,
        output.clone(),
        64,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    agg.enable_shared_partitions(&schema, 16, None, false);

    // 4,000 unique wide items; each 4,000-row batch repeats keys ~2x (u = 0.50 < 0.75)
    // so the radix gate properly keeps this stream in Partitioned across 6 batches (24,000 rows).
    let num_items = 4_000usize;
    let desc_pad = "x".repeat(110);
    let make_batch = |half: usize| {
        let base = half * 2_000;
        let ids: Vec<ScalarValue> = (0..4_000)
            .map(|r| ScalarValue::Utf8(format!("ITEM_{:011}", base + (r % 2_000))))
            .collect();
        let descs: Vec<ScalarValue> = (0..4_000)
            .map(|r| ScalarValue::Utf8(format!("desc_{:06}_{desc_pad}", base + (r % 2_000))))
            .collect();
        let cats: Vec<ScalarValue> = (0..4_000)
            .map(|r| ScalarValue::Int32(((base + (r % 2_000)) % 3) as i32))
            .collect();
        let clss: Vec<ScalarValue> = (0..4_000)
            .map(|r| ScalarValue::Int32(((base + (r % 2_000)) % 48) as i32))
            .collect();
        let prices: Vec<ScalarValue> = (0..4_000)
            .map(|r| ScalarValue::Int64(100 + (base + (r % 2_000)) as i64))
            .collect();
        let vals: Vec<ScalarValue> = vec![ScalarValue::Int64(7); 4_000];
        scalar_batch(
            schema.clone(),
            &[&ids, &descs, &cats, &clss, &prices, &vals],
        )
    };
    let batch0 = make_batch(0);
    let batch1 = make_batch(1);

    let mut states = Vec::with_capacity(4);
    for _ in 0..4 {
        let mut st = agg.new_driver_state();
        for _ in 0..3 {
            agg.ingest_batch(&mut st, &batch0).unwrap();
            agg.ingest_batch(&mut st, &batch1).unwrap();
        }
        match &st {
            DriverAggState::Row(AdaptiveState::Partitioned { partitions, .. }) => {
                assert_eq!(
                    partitions.len(),
                    8,
                    "small wide Partitioned driver should stay at 8 partitions, not 64"
                );
            }
            _ => panic!("expected Row::Partitioned"),
        }
        states.push(st);
    }
    let adaptive_mem: usize = states.iter().map(DriverAggState::approx_memory_bytes).sum();

    // Compare against forcing all 64 partitions up front on the identical input.
    let mut forced_states = Vec::with_capacity(4);
    for _ in 0..4 {
        let mut st = agg.new_driver_state();
        st.force_promote(64);
        st.mark_radix_decided();
        for _ in 0..3 {
            agg.ingest_batch(&mut st, &batch0).unwrap();
            agg.ingest_batch(&mut st, &batch1).unwrap();
        }
        forced_states.push(st);
    }
    let forced_64_mem: usize = forced_states
        .iter()
        .map(DriverAggState::approx_memory_bytes)
        .sum();
    assert!(
        adaptive_mem < forced_64_mem,
        "adaptive 8-partition state ({adaptive_mem} B) must use less memory than eager 64-partition state ({forced_64_mem} B)"
    );

    let out = agg.finalize_parallel(states, 4, 1024).unwrap();
    let total_groups: usize = out.iter().map(|b| b.num_rows).sum();
    assert_eq!(total_groups, num_items);
    let total_sum: i64 = out
        .iter()
        .flat_map(|b| (0..b.num_rows).map(move |r| b.column(5).get_scalar(r)))
        .map(|s| match s {
            ScalarValue::Int64(v) => v,
            other => panic!("unexpected sum {other:?}"),
        })
        .sum();
    assert_eq!(total_sum, (4 * 6 * 4_000 * 7) as i64);
}

#[test]
fn adaptive_partitioned_fanout_merges_mixed_levels_with_nulls_across_all_key_stores() {
    // Exercise Local + Partitioned(8) + Partitioned(16) + Partitioned(64) mixed across drivers
    // with NULL keys (partition 0) on I64, Utf8, and Row key stores.
    let n = 300i64;
    let expected_sum: i64 = (0..n).map(|i| i + 1).sum::<i64>() * 4;

    // 1. I64 key store
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let output = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("s", DataType::Int64, true),
        ]));
        let agg = HashAggExec::new(
            vec![col("k")],
            &[goose_ir::sum(col("v"))],
            &schema,
            HashAggMode::Single,
            output,
            64,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let ks: Vec<_> = (0..n)
            .map(|i| {
                if i % 25 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(i)
                }
            })
            .collect();
        let vs: Vec<_> = (0..n).map(|i| ScalarValue::Int64(i + 1)).collect();
        let batch = scalar_batch(schema, &[&ks, &vs]);

        let mut s0 = agg.new_driver_state(); // stays Local
        let mut s1 = agg.new_driver_state();
        let mut s2 = agg.new_driver_state();
        let mut s3 = agg.new_driver_state();
        agg.ingest_batch(&mut s0, &batch).unwrap();
        agg.ingest_batch(&mut s1, &batch).unwrap();
        s1.force_promote(8);
        agg.ingest_batch(&mut s2, &batch).unwrap();
        s2.force_promote(8);
        s2.repartition_to(16);
        agg.ingest_batch(&mut s3, &batch).unwrap();
        s3.force_promote(8);
        s3.repartition_to(64);

        let out = agg.finalize_parallel(vec![s0, s1, s2, s3], 4, 128).unwrap();
        let groups: usize = out.iter().map(|b| b.num_rows).sum();
        let expected_groups = (0..n).filter(|i| i % 25 != 0).count() + 1;
        assert_eq!(groups, expected_groups);
        let sum: i64 = out
            .iter()
            .flat_map(|b| (0..b.num_rows).map(move |r| b.column(1).get_scalar(r)))
            .map(|s| match s {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected i64 sum {other:?}"),
            })
            .sum();
        assert_eq!(sum, expected_sum);
    }

    // 2. Utf8 key store
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let output = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("s", DataType::Int64, true),
        ]));
        let agg = HashAggExec::new(
            vec![col("k")],
            &[goose_ir::sum(col("v"))],
            &schema,
            HashAggMode::Single,
            output,
            64,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let ks: Vec<_> = (0..n)
            .map(|i| {
                if i % 25 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("long_key_prefix_for_utf8_{i:06}"))
                }
            })
            .collect();
        let vs: Vec<_> = (0..n).map(|i| ScalarValue::Int64(i + 1)).collect();
        let batch = scalar_batch(schema, &[&ks, &vs]);

        let mut s0 = agg.new_driver_state();
        let mut s1 = agg.new_driver_state();
        let mut s2 = agg.new_driver_state();
        let mut s3 = agg.new_driver_state();
        agg.ingest_batch(&mut s0, &batch).unwrap();
        agg.ingest_batch(&mut s1, &batch).unwrap();
        s1.force_promote(8);
        agg.ingest_batch(&mut s2, &batch).unwrap();
        s2.force_promote(8);
        s2.repartition_to(16);
        agg.ingest_batch(&mut s3, &batch).unwrap();
        s3.force_promote(8);
        s3.repartition_to(64);

        let out = agg.finalize_parallel(vec![s0, s1, s2, s3], 4, 128).unwrap();
        let groups: usize = out.iter().map(|b| b.num_rows).sum();
        let expected_groups = (0..n).filter(|i| i % 25 != 0).count() + 1;
        assert_eq!(groups, expected_groups);
        let sum: i64 = out
            .iter()
            .flat_map(|b| (0..b.num_rows).map(move |r| b.column(1).get_scalar(r)))
            .map(|s| match s {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected utf8 sum {other:?}"),
            })
            .sum();
        assert_eq!(sum, expected_sum);
    }

    // 3. Row (multi-column) key store
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int64, true),
            Field::new("k1", DataType::Utf8, true),
            Field::new("v", DataType::Int64, false),
        ]));
        let output = Arc::new(Schema::new(vec![
            Field::new("k0", DataType::Int64, true),
            Field::new("k1", DataType::Utf8, true),
            Field::new("s", DataType::Int64, true),
        ]));
        let agg = HashAggExec::new(
            vec![col("k0"), col("k1")],
            &[goose_ir::sum(col("v"))],
            &schema,
            HashAggMode::Single,
            output,
            64,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let k0s: Vec<_> = (0..n)
            .map(|i| {
                if i % 25 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(i)
                }
            })
            .collect();
        let k1s: Vec<_> = (0..n)
            .map(|i| {
                if i % 25 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("row_key_payload_{i:06}"))
                }
            })
            .collect();
        let vs: Vec<_> = (0..n).map(|i| ScalarValue::Int64(i + 1)).collect();
        let batch = scalar_batch(schema, &[&k0s, &k1s, &vs]);

        let mut s0 = agg.new_driver_state();
        let mut s1 = agg.new_driver_state();
        let mut s2 = agg.new_driver_state();
        let mut s3 = agg.new_driver_state();
        agg.ingest_batch(&mut s0, &batch).unwrap();
        agg.ingest_batch(&mut s1, &batch).unwrap();
        s1.force_promote(8);
        agg.ingest_batch(&mut s2, &batch).unwrap();
        s2.force_promote(8);
        s2.repartition_to(16);
        agg.ingest_batch(&mut s3, &batch).unwrap();
        s3.force_promote(8);
        s3.repartition_to(64);

        let out = agg.finalize_parallel(vec![s0, s1, s2, s3], 4, 128).unwrap();
        let groups: usize = out.iter().map(|b| b.num_rows).sum();
        let expected_groups = (0..n).filter(|i| i % 25 != 0).count() + 1;
        assert_eq!(groups, expected_groups);
        let sum: i64 = out
            .iter()
            .flat_map(|b| (0..b.num_rows).map(move |r| b.column(2).get_scalar(r)))
            .map(|s| match s {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected row sum {other:?}"),
            })
            .sum();
        assert_eq!(sum, expected_sum);
    }
}

#[test]
fn adaptive_partitioned_fanout_expands_progressively_to_full_partitions() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]));
    let agg = HashAggExec::new(
        vec![col("k")],
        &[goose_ir::sum(col("v"))],
        &schema,
        HashAggMode::Single,
        output,
        64,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut state = agg.new_driver_state();

    // Feed 70,000 unique keys in 2,000-row batches and observe 8 -> 16 -> 64 expansion.
    let mut saw_8 = false;
    let mut saw_16 = false;
    let mut saw_64 = false;
    let total_keys = 70_000i64;
    for base in (0..total_keys).step_by(2_000) {
        let ks: Vec<_> = (base..base + 2_000).map(ScalarValue::Int64).collect();
        let vs: Vec<_> = vec![ScalarValue::Int64(1); 2_000];
        let batch = scalar_batch(schema.clone(), &[&ks, &vs]);
        agg.ingest_batch(&mut state, &batch).unwrap();
        if let DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) = &state {
            match partitions.len() {
                8 => saw_8 = true,
                16 => saw_16 = true,
                64 => saw_64 = true,
                other => panic!("unexpected partition count {other}"),
            }
        }
    }
    assert!(saw_8, "must initially promote to 8 partitions");
    assert!(saw_16, "must expand to 16 partitions at >= 16,384 groups");
    assert!(saw_64, "must expand to 64 partitions at >= 65,536 groups");

    let out = agg.finalize_parallel(vec![state], 4, 4096).unwrap();
    let groups: usize = out.iter().map(|b| b.num_rows).sum();
    assert_eq!(groups, total_keys as usize);
}

#[test]
fn adaptive_partitioned_fanout_keeps_full_partitions_for_distinct_agg() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("cd", DataType::Int64, false),
    ]));
    let count_distinct = Expr::Aggregate {
        func: AggFunc::Count,
        args: vec![col("v")],
        data_type: DataType::Int64,
        distinct: true,
        filter: None,
        order_by: vec![],
    };
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_distinct],
        &schema,
        HashAggMode::Single,
        output,
        64,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert_eq!(agg.initial_partition_count(), 64);

    let mut state = agg.new_driver_state();
    // Feed enough groups to trigger Local -> Partitioned promotion and verify it jumps
    // straight to 64 partitions rather than shrinking to 8/16.
    let num_groups = 4_000i64;
    let ks: Vec<_> = (0..num_groups * 2)
        .map(|i| ScalarValue::Int64(i % num_groups))
        .collect();
    let vs: Vec<_> = (0..num_groups * 2)
        .map(|i| ScalarValue::Int64(i / num_groups))
        .collect();
    let batch = scalar_batch(schema, &[&ks, &vs]);
    agg.ingest_batch(&mut state, &batch).unwrap();

    match &state {
        DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) => {
            assert_eq!(partitions.len(), 64);
        }
        _ => panic!("expected Partitioned state with full 64 partitions"),
    }

    let out = agg.finalize_parallel(vec![state], 4, 4096).unwrap();
    let mut rows = 0usize;
    for b in out {
        rows += b.num_rows;
        for r in 0..b.num_rows {
            assert_eq!(b.column(1).get_scalar(r), ScalarValue::Int64(2));
        }
    }
    assert_eq!(rows, num_groups as usize);
}

#[test]
fn preagg_radix_triggers_on_basket_clustered_growth_and_skips_uniform_streams() {
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", "4096")
        .env("GOOSE_HASH_AGG_PREAGG_FLUSH_GROUPS", "1024")
        .build();
    let _guard = host.enter();

    let schema = Arc::new(Schema::new(vec![
        Field::new("cust", DataType::Int32, true),
        Field::new("yr", DataType::Int32, false),
        Field::new("amt", DataType::Decimal(15, 2), true),
        Field::new("qty", DataType::Int64, true),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("cust", DataType::Int32, true),
        Field::new("yr", DataType::Int32, false),
        Field::new("s_amt", DataType::Decimal(38, 2), true),
        Field::new("a_qty", DataType::Float64, true),
        Field::new("cnt", DataType::Int64, false),
    ]));

    // Build 4 drivers of basket-clustered rows (10 consecutive rows per ticket, ~10K tickets
    // per driver with overlap across drivers + NULL keys and NULL values).
    let make_driver_batches = |driver: i32| -> Vec<RowVector> {
        let mut batches = Vec::new();
        let tickets_per_driver = 10_000i32;
        let basket = 10usize;
        let batch_rows = 4_096usize;
        let total = tickets_per_driver as usize * basket;
        let mut idx = 0usize;
        while idx < total {
            let len = (total - idx).min(batch_rows);
            let mut cust = Vec::with_capacity(len);
            let mut yr = Vec::with_capacity(len);
            let mut amt = Vec::with_capacity(len);
            let mut qty = Vec::with_capacity(len);
            for off in 0..len {
                let row = idx + off;
                let ticket = (row / basket) as i32;
                let c = (driver * 6_000 + ticket) % 16_000;
                if c == 0 {
                    cust.push(ScalarValue::Null(DataType::Int32));
                } else {
                    cust.push(ScalarValue::Int32(c));
                }
                yr.push(ScalarValue::Int32(2000 + (c & 1)));
                if row.is_multiple_of(17) {
                    amt.push(ScalarValue::Null(DataType::Decimal(15, 2)));
                    qty.push(ScalarValue::Null(DataType::Int64));
                } else {
                    amt.push(ScalarValue::Decimal128(
                        i128::from(c % 997 + 1) * 100,
                        15,
                        2,
                    ));
                    qty.push(ScalarValue::Int64(i64::from(c % 13 + 1)));
                }
            }
            batches.push(scalar_batch(schema.clone(), &[&cust, &yr, &amt, &qty]));
            idx += len;
        }
        batches
    };
    let all_driver_batches: Vec<Vec<RowVector>> = (0..4).map(make_driver_batches).collect();

    let run_once = |disable_preagg: bool| -> (Vec<Vec<ScalarValue>>, Option<String>) {
        let disabled_host = goose_ir::GlobalContext::isolated()
            .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", "0")
            .build();
        let _inner = disable_preagg.then(|| disabled_host.enter());
        let mut agg = HashAggExec::new(
            vec![col("cust"), col("yr")],
            &[
                goose_ir::sum(col("amt")),
                goose_ir::avg(col("qty")),
                count_star(),
            ],
            &schema,
            HashAggMode::Single,
            output.clone(),
            16,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        agg.enable_shared_partitions(&schema, 4, None, false);
        let mut states = Vec::new();
        for batches in &all_driver_batches {
            let mut st = agg.new_driver_state();
            for b in batches {
                agg.ingest_batch(&mut st, b).unwrap();
            }
            states.push(st);
        }
        if !disable_preagg {
            assert!(
                states
                    .iter()
                    .all(|s| matches!(s, DriverAggState::Radix(stage) if stage.pre_agg.is_some())),
                "basket-clustered stream must transition every driver into PreAggRadix"
            );
        }
        let out = agg.finalize_parallel(states, 4, 1024).unwrap();
        let mut rows: Vec<Vec<ScalarValue>> = out
            .iter()
            .flat_map(|b| (0..b.num_rows).map(move |r| b.get_row(r)))
            .collect();
        rows.sort();
        (rows, agg.radix_finalize_note())
    };

    let (expected_rows, ref_note) = run_once(true);
    let (preagg_rows, preagg_note) = run_once(false);
    assert!(ref_note.is_none(), "reference must stay in Partitioned");
    let preagg_note = preagg_note.expect("expected preagg stats in radix_finalize_note");
    assert!(
        preagg_note.contains("preagg_flushes=") && preagg_note.contains("preagg_groups="),
        "expected preagg stats in radix_finalize_note, got {preagg_note:?}"
    );
    // Piece-0 bounded pre-sizing avoids repeated doubling rehashes from cap=16 across
    // pre-aggregated partitions (`parts=256`); average rehashes per partition stays <= 3.
    let parse_stat = |key: &str| -> u64 {
        preagg_note
            .split(key)
            .nth(1)
            .and_then(|s| s.split(|c: char| !c.is_ascii_digit()).next())
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| panic!("missing {key} in {preagg_note:?}"))
    };
    let parts = parse_stat("parts=");
    let rehashes = parse_stat("rehashes=");
    assert!(
        rehashes <= parts.saturating_mul(3),
        "expected bounded piece-0 pre-sizing to keep rehashes <= 3/part, got {preagg_note}"
    );
    assert_eq!(preagg_rows, expected_rows);
    assert!(!shared::radix_stage_needs_hashes(&[
        DataType::Int32,
        DataType::Date32,
    ]));
    assert!(!shared::radix_stage_needs_hashes(&[
        DataType::Int32,
        DataType::Int32,
        DataType::Date32,
    ]));
    assert!(shared::radix_stage_needs_hashes(&[
        DataType::Int32,
        DataType::Int32,
        DataType::Int32,
        DataType::Int32,
    ]));
    assert!(shared::radix_stage_needs_hashes(&[
        DataType::Int32,
        DataType::Utf8,
    ]));

    // Uniform-random medium-cardinality stream (DS47 shape: 12K uniform groups, ~100K rows):
    // short-window distinct ratio is ~0.92 >> 0.50, so PreAggRadix must NOT trigger.
    let mut uniform_agg = HashAggExec::new(
        vec![col("cust"), col("yr")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        Arc::new(Schema::new(vec![
            Field::new("cust", DataType::Int32, true),
            Field::new("yr", DataType::Int32, false),
            Field::new("cnt", DataType::Int64, false),
        ])),
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    uniform_agg.enable_shared_partitions(&schema, 4, None, false);
    let mut st = uniform_agg.new_driver_state();
    let mut rng = 0x517C_C1B7_2722_0A95u64;
    for _ in 0..24 {
        let mut cust = Vec::with_capacity(4_096);
        let mut yr = Vec::with_capacity(4_096);
        let mut amt = Vec::with_capacity(4_096);
        let mut qty = Vec::with_capacity(4_096);
        for _ in 0..4_096 {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            let k = ((rng >> 33) as i32) % 12_000;
            cust.push(ScalarValue::Int32(k));
            yr.push(ScalarValue::Int32(2000));
            amt.push(ScalarValue::Decimal128(100, 15, 2));
            qty.push(ScalarValue::Int64(1));
        }
        let batch = scalar_batch(schema.clone(), &[&cust, &yr, &amt, &qty]);
        uniform_agg.ingest_batch(&mut st, &batch).unwrap();
    }
    assert!(
        !matches!(st, DriverAggState::Radix(_)),
        "uniform-random stream without short-window locality must remain in Partitioned"
    );
    let out = uniform_agg.finalize_parallel(vec![st], 4, 1024).unwrap();
    assert!(uniform_agg.radix_finalize_note().is_none());
    assert_eq!(
        out.iter()
            .flat_map(
                |b| (0..b.num_rows).map(move |r| match b.column(2).get_scalar(r) {
                    ScalarValue::Int64(v) => v,
                    other => panic!("unexpected count {other:?}"),
                })
            )
            .sum::<i64>(),
        24 * 4_096
    );
}

#[test]
fn preagg_radix_handles_i64_utf8_and_mixed_raw_partial_drivers() {
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", "2048")
        .env("GOOSE_HASH_AGG_PREAGG_FLUSH_GROUPS", "512")
        .build();
    let _guard = host.enter();

    // 1) I64 key with NULLs + mixed drivers: driver 0 enters PreAggRadix (final_stage=true pieces),
    //    driver 1 fast-exits straight to raw-row Radix (final_stage=false pieces), driver 2 stays
    //    Local.
    let i64_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let i64_out = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Int64, true),
        Field::new("c", DataType::Int64, false),
    ]));
    let mut i64_agg = HashAggExec::new(
        vec![col("k")],
        &[goose_ir::sum(col("v")), count_star()],
        &i64_schema,
        HashAggMode::Single,
        i64_out,
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    i64_agg.enable_shared_partitions(&i64_schema, 4, None, false);

    let mut expected_i64: std::collections::BTreeMap<Option<i64>, (i64, i64)> = Default::default();
    // Driver 0: basket-clustered (10x repeats, ~13,100 groups => overflows Local -> Partitioned ->
    // PreAggRadix)
    let mut d0 = i64_agg.new_driver_state();
    for b in 0..32 {
        let mut ks = Vec::with_capacity(4_096);
        let mut vs = Vec::with_capacity(4_096);
        for i in 0..4_096usize {
            let row = b * 4_096 + i;
            let key = (row / 10) as i64;
            let val = (key % 97) + 1;
            let opt = (key != 0).then_some(key);
            ks.push(opt.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
            vs.push(ScalarValue::Int64(val));
            let e = expected_i64.entry(opt).or_default();
            e.0 += val;
            e.1 += 1;
        }
        let batch = scalar_batch(i64_schema.clone(), &[&ks, &vs]);
        i64_agg.ingest_batch(&mut d0, &batch).unwrap();
    }
    assert!(
        matches!(d0, DriverAggState::Radix(ref s) if s.pre_agg.is_some()),
        "driver 0 should enter PreAggRadix"
    );

    // Driver 1: 100%-unique 8,192 rows overlapping driver 0's keys => fast-exits to raw Radix
    let mut d1 = i64_agg.new_driver_state();
    for b in 0..2 {
        let mut ks = Vec::with_capacity(4_096);
        let mut vs = Vec::with_capacity(4_096);
        for i in 0..4_096i64 {
            let key = b * 4_096 + i;
            let val = 7;
            let opt = (key != 0).then_some(key);
            ks.push(opt.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
            vs.push(ScalarValue::Int64(val));
            let e = expected_i64.entry(opt).or_default();
            e.0 += val;
            e.1 += 1;
        }
        let batch = scalar_batch(i64_schema.clone(), &[&ks, &vs]);
        i64_agg.ingest_batch(&mut d1, &batch).unwrap();
    }
    assert!(
        matches!(d1, DriverAggState::Radix(ref s) if s.pre_agg.is_none()),
        "driver 1 should enter raw-row Radix"
    );

    // Driver 2: tiny Local table overlapping keys
    let mut d2 = i64_agg.new_driver_state();
    let ks: Vec<_> = (0..64i64)
        .map(|k| {
            let opt = (k != 0).then_some(k);
            let e = expected_i64.entry(opt).or_default();
            e.0 += 11;
            e.1 += 1;
            opt.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
        })
        .collect();
    let vs = vec![ScalarValue::Int64(11); 64];
    i64_agg
        .ingest_batch(&mut d2, &scalar_batch(i64_schema, &[&ks, &vs]))
        .unwrap();
    assert!(matches!(
        d2,
        DriverAggState::I64(AdaptiveState::Local { .. })
    ));

    let out = i64_agg.finalize_parallel(vec![d0, d1, d2], 4, 512).unwrap();
    let mut got_i64: std::collections::BTreeMap<Option<i64>, (i64, i64)> = Default::default();
    for b in &out {
        for r in 0..b.num_rows {
            let k = match b.column(0).get_scalar(r) {
                ScalarValue::Null(_) => None,
                ScalarValue::Int64(v) => Some(v),
                other => panic!("unexpected key {other:?}"),
            };
            let s = match b.column(1).get_scalar(r) {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected sum {other:?}"),
            };
            let c = match b.column(2).get_scalar(r) {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected count {other:?}"),
            };
            assert!(got_i64.insert(k, (s, c)).is_none(), "duplicate key {k:?}");
        }
    }
    assert_eq!(got_i64, expected_i64);

    // 2) Utf8 out-of-line key with NULLs entering PreAggRadix
    let utf8_schema = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let utf8_out = Arc::new(Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("sum_v", DataType::Int64, true),
    ]));
    let mut utf8_agg = HashAggExec::new(
        vec![col("s")],
        &[goose_ir::sum(col("v"))],
        &utf8_schema,
        HashAggMode::Single,
        utf8_out,
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    utf8_agg.enable_shared_partitions(&utf8_schema, 4, None, false);
    let mut expected_utf8: std::collections::BTreeMap<Option<String>, i64> = Default::default();
    let mut u_st = utf8_agg.new_driver_state();
    for b in 0..24 {
        let mut ks = Vec::with_capacity(4_096);
        let mut vs = Vec::with_capacity(4_096);
        for i in 0..4_096usize {
            let row = b * 4_096 + i;
            let tid = row / 10;
            let opt = (tid != 0).then(|| format!("out_of_line_customer_ticket_{tid:08}"));
            let val = (tid % 53 + 1) as i64;
            ks.push(
                opt.clone()
                    .map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8),
            );
            vs.push(ScalarValue::Int64(val));
            *expected_utf8.entry(opt).or_default() += val;
        }
        utf8_agg
            .ingest_batch(&mut u_st, &scalar_batch(utf8_schema.clone(), &[&ks, &vs]))
            .unwrap();
    }
    assert!(
        matches!(u_st, DriverAggState::Radix(ref s) if s.pre_agg.is_some()),
        "utf8 basket-clustered stream should enter PreAggRadix"
    );
    let out = utf8_agg.finalize_parallel(vec![u_st], 4, 512).unwrap();
    let mut got_utf8: std::collections::BTreeMap<Option<String>, i64> = Default::default();
    for b in &out {
        for r in 0..b.num_rows {
            let k = match b.column(0).get_scalar(r) {
                ScalarValue::Null(_) => None,
                ScalarValue::Utf8(s) => Some(s),
                other => panic!("unexpected key {other:?}"),
            };
            let s = match b.column(1).get_scalar(r) {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected sum {other:?}"),
            };
            assert!(got_utf8.insert(k, s).is_none());
        }
    }
    assert_eq!(got_utf8, expected_utf8);
}

#[test]
fn preagg_radix_spills_cleanly_under_tight_memory_pool() {
    use crate::memory_pool::MemoryPool;
    use crate::memory_pool::MemoryReservation;
    use crate::operators::hash_agg::spill::AggSpillCoordinator;

    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", "2048")
        .env("GOOSE_HASH_AGG_PREAGG_FLUSH_GROUPS", "512")
        .build();
    let _guard = host.enter();

    let schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("s", DataType::Int64, true),
        Field::new("c", DataType::Int64, false),
    ]));

    let limit = 768 * 1024;
    let pool = MemoryPool::new(limit);
    let mut agg = HashAggExec::new(
        vec![col("k0"), col("k1")],
        &[goose_ir::sum(col("v")), count_star()],
        &schema,
        HashAggMode::Single,
        output,
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    agg.enable_shared_partitions(&schema, 2, Some(limit), true);
    let agg = Arc::new(agg);
    let dir = std::env::temp_dir().join(format!("goose_preagg_spill_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
    let spill = Arc::new(AggSpillCoordinator::new(
        Arc::clone(&agg),
        runtime,
        1024,
        Some(&pool),
        2,
    ));

    let mut state = agg.new_driver_state();
    let mut res = MemoryReservation::new(Some(Arc::clone(&pool)), "preagg-spill-driver");
    let mut expected: std::collections::BTreeMap<(i32, i32), (i64, i64)> = Default::default();
    let mut saw_preagg = false;
    for b in 0..64usize {
        let mut k0 = Vec::with_capacity(4_096);
        let mut k1 = Vec::with_capacity(4_096);
        let mut vs = Vec::with_capacity(4_096);
        for i in 0..4_096usize {
            let row = b * 4_096 + i;
            let ticket = (row / 10) as i32;
            let yr = 2000 + (ticket & 1);
            let val = i64::from(ticket % 101 + 1);
            k0.push(ScalarValue::Int32(ticket));
            k1.push(ScalarValue::Int32(yr));
            vs.push(ScalarValue::Int64(val));
            let e = expected.entry((ticket, yr)).or_default();
            e.0 += val;
            e.1 += 1;
        }
        let batch = scalar_batch(schema.clone(), &[&k0, &k1, &vs]);
        loop {
            match agg
                .try_ingest_batch(&mut state, &batch, false, true, true, Some(&mut res))
                .unwrap()
            {
                exec::Ingest::Applied => {
                    if let Err(err) = state.charge_to(&mut res) {
                        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
                        let prev = std::mem::replace(&mut state, agg.new_driver_state());
                        spill.spill_driver_state(prev, &mut res, None).unwrap();
                        res.clear();
                    }
                    break;
                }
                exec::Ingest::Denied(err) => {
                    assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
                    let prev = std::mem::replace(&mut state, agg.new_driver_state());
                    spill.spill_driver_state(prev, &mut res, None).unwrap();
                    res.clear();
                }
            }
        }
        if matches!(state, DriverAggState::Radix(ref s) if s.pre_agg.is_some()) {
            saw_preagg = true;
        }
    }
    assert!(saw_preagg, "tight-memory test must enter PreAggRadix");
    state.finish_ingest(&mut res).unwrap();
    let stream = spill
        .finalize(
            vec![(state, res)],
            None,
            Some(Arc::clone(&pool)),
            None,
            None,
        )
        .unwrap();
    let mut got: std::collections::BTreeMap<(i32, i32), (i64, i64)> = Default::default();
    while let Some(batch) = stream.next_batch().unwrap() {
        for r in 0..batch.num_rows {
            let a = match batch.column(0).get_scalar(r) {
                ScalarValue::Int32(v) => v,
                other => panic!("unexpected k0 {other:?}"),
            };
            let b = match batch.column(1).get_scalar(r) {
                ScalarValue::Int32(v) => v,
                other => panic!("unexpected k1 {other:?}"),
            };
            let s = match batch.column(2).get_scalar(r) {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected sum {other:?}"),
            };
            let c = match batch.column(3).get_scalar(r) {
                ScalarValue::Int64(v) => v,
                other => panic!("unexpected count {other:?}"),
            };
            assert!(got.insert((a, b), (s, c)).is_none(), "dup ({a}, {b})");
        }
    }
    assert_eq!(got, expected);
    assert!(spill.has_spilled(), "tight 2 MiB pool should trigger spill");
    assert!(pool.peak_bytes() <= limit);
    assert_eq!(pool.reserved_bytes(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "release-mode 16-driver DS04-like basket vs DS47-like uniform microbenchmark"]
fn preagg_radix_ds04_vs_ds47_release_bench() {
    use fastant::Instant;

    let schema = Arc::new(Schema::new(vec![
        Field::new("cust", DataType::Int32, false),
        Field::new("yr", DataType::Int32, false),
        Field::new("amt", DataType::Decimal(15, 2), false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("cust", DataType::Int32, false),
        Field::new("yr", DataType::Int32, false),
        Field::new("s_amt", DataType::Decimal(38, 2), true),
    ]));

    // 16 drivers x 2M rows = 32M rows, ~10 consecutive items/ticket, 2M unique (cust, yr) groups
    let drivers = 16usize;
    let batches_per_driver = 488usize; // ~2.0M rows/driver
    let batch_rows = 4_096usize;
    let basket = 10usize;
    let total_groups = 2_000_000i32;

    let ds04_data: Vec<Vec<RowVector>> = (0..drivers)
        .map(|d| {
            let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ ((d as u64 + 1) * 0xBF58_476D_1CE4_E5B9);
            (0..batches_per_driver)
                .map(|_| {
                    let mut c = Vec::with_capacity(batch_rows);
                    let mut y = Vec::with_capacity(batch_rows);
                    let mut a = Vec::with_capacity(batch_rows);
                    let mut cur_cust = 0i32;
                    let mut cur_yr = 2001i32;
                    for i in 0..batch_rows {
                        if i.is_multiple_of(basket) {
                            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                            cur_cust = ((rng >> 33) as i32) % (total_groups / 2);
                            cur_yr = 2001 + (((rng >> 32) & 1) as i32);
                        }
                        c.push(ScalarValue::Int32(cur_cust));
                        y.push(ScalarValue::Int32(cur_yr));
                        a.push(ScalarValue::Decimal128(12345, 15, 2));
                    }
                    scalar_batch(schema.clone(), &[&c, &y, &a])
                })
                .collect()
        })
        .collect();

    for (label, trig) in [
        ("Partitioned(trig=0)", "0"),
        ("PreAggRadix(default)", "32768"),
    ] {
        let bench_host = goose_ir::GlobalContext::isolated()
            .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", trig)
            .build();
        let _g = bench_host.enter();
        let mut agg = HashAggExec::new(
            vec![col("cust"), col("yr")],
            &[goose_ir::sum(col("amt"))],
            &schema,
            HashAggMode::Partial,
            output.clone(),
            64,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        agg.enable_shared_partitions(&schema, drivers, None, false);
        let t0 = Instant::now();
        let states: Vec<DriverAggState> = std::thread::scope(|s| {
            let handles: Vec<_> = ds04_data
                .iter()
                .map(|batches| {
                    let agg = &agg;
                    s.spawn(move || {
                        let mut st = agg.new_driver_state();
                        for b in batches {
                            agg.ingest_batch(&mut st, b).unwrap();
                        }
                        st
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let p1 = t0.elapsed();
        let out = agg.finalize_parallel(states, drivers, 4096).unwrap();
        let total = t0.elapsed();
        let out_rows: usize = out.iter().map(|b| b.num_rows).sum();
        eprintln!(
            "DS04-32M {label}: total={:.1} ms (p1={:.1} ms, p2={:.1} ms), out_groups={out_rows}, note={:?}",
            total.as_secs_f64() * 1e3,
            p1.as_secs_f64() * 1e3,
            (total - p1).as_secs_f64() * 1e3,
            agg.radix_finalize_note()
        );
    }
}

#[test]
fn preagg_radix_bails_back_to_partitioned_on_repeated_stages_and_bounds_memory() {
    use crate::memory_pool::MemoryPool;
    use crate::memory_pool::MemoryReservation;

    // 1. DS59-like medium-cardinality Row keys + 7 wide SUM(Decimal) with NULLs: repeated flushes
    //    trigger bail-back (`preagg_bails > 0`), match Partitioned exactly, stay near Partitioned
    //    peak pool bytes, and avoid Phase-2 over-alloc.
    // 1. Multi-key Row store (2xInt32 + 2xSUM(Decimal)) with sparse NULLs — eligible under the L2
    //    cache-window gate — verify cost-based bail-back exact parity and bounded memory.
    let schema = Arc::new(Schema::new(vec![
        Field::new("wk", DataType::Int32, false),
        Field::new("st", DataType::Int32, false),
        Field::new("d0", DataType::Decimal(7, 2), true),
        Field::new("d1", DataType::Decimal(7, 2), true),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("wk", DataType::Int32, false),
        Field::new("st", DataType::Int32, false),
        Field::new("s0", DataType::Decimal(38, 2), true),
        Field::new("s1", DataType::Decimal(38, 2), true),
    ]));
    let aggs: Vec<Expr> = (0..2)
        .map(|i| goose_ir::sum(col(format!("d{i}"))))
        .collect();

    let num_groups = 6_000i32;
    let batches: Vec<Vec<RowVector>> = (0..2usize)
        .map(|d| {
            let mut rng =
                0x517C_C1B7_2722_0A95u64 ^ ((d as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15));
            (0..64usize)
                .map(|_| {
                    let mut wk = Vec::with_capacity(4_096);
                    let mut st = Vec::with_capacity(4_096);
                    let mut ds: Vec<Vec<ScalarValue>> =
                        (0..2).map(|_| Vec::with_capacity(4_096)).collect();
                    let mut cur_wk = 0i32;
                    let mut cur_st = 0i32;
                    let mut cur_day = 0usize;
                    for i in 0..4_096usize {
                        if i.is_multiple_of(10) {
                            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                            let g = ((rng >> 33) as i32) % num_groups;
                            cur_wk = g / 60;
                            cur_st = g % 60;
                            cur_day = ((rng >> 29) as usize) % 2;
                        }
                        wk.push(ScalarValue::Int32(cur_wk));
                        st.push(ScalarValue::Int32(cur_st));
                        for (day, col_vals) in ds.iter_mut().enumerate() {
                            if day == cur_day {
                                col_vals.push(ScalarValue::Decimal128(
                                    100 + (i % 50) as i128,
                                    7,
                                    2,
                                ));
                            } else {
                                col_vals.push(ScalarValue::Null(DataType::Decimal(7, 2)));
                            }
                        }
                    }
                    let cols: Vec<&[ScalarValue]> = std::iter::once(wk.as_slice())
                        .chain(std::iter::once(st.as_slice()))
                        .chain(ds.iter().map(Vec::as_slice))
                        .collect();
                    scalar_batch(schema.clone(), &cols)
                })
                .collect()
        })
        .collect();

    let run_mode = |trig: &str, compact_bytes: &str| {
        let host = goose_ir::GlobalContext::isolated()
            .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", trig)
            .env("GOOSE_HASH_AGG_PREAGG_FLUSH_GROUPS", "256")
            .env("GOOSE_HASH_AGG_PREAGG_COMPACT_BYTES", compact_bytes)
            .build();
        let _g = host.enter();
        let pool = MemoryPool::unbounded();
        let mut agg = HashAggExec::new(
            vec![col("wk"), col("st")],
            &aggs,
            &schema,
            HashAggMode::Partial,
            output.clone(),
            16,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        agg.enable_shared_partitions(&schema, 2, None, false);
        let mut states = Vec::new();
        let mut reservations = Vec::new();
        for drv in &batches {
            let mut st = agg.new_driver_state();
            let mut res = MemoryReservation::new(Some(Arc::clone(&pool)), "row-unit");
            for b in drv {
                agg.ingest_driver_batch(&mut st, b, Some(&mut res)).unwrap();
                st.charge_to(&mut res).unwrap();
            }
            st.finish_ingest(&mut res).unwrap();
            states.push(st);
            reservations.push(res);
        }
        let out = agg.finalize_parallel(states, 2, 4_096).unwrap();
        drop(reservations);
        assert_eq!(pool.reserved_bytes(), 0);
        let mut map: std::collections::BTreeMap<(i32, i32), [Option<i128>; 2]> = Default::default();
        for b in out {
            for r in 0..b.num_rows {
                let ScalarValue::Int32(a) = b.column(0).get_scalar(r) else {
                    unreachable!()
                };
                let ScalarValue::Int32(c) = b.column(1).get_scalar(r) else {
                    unreachable!()
                };
                let mut sums = [None; 2];
                for (i, slot) in sums.iter_mut().enumerate() {
                    *slot = match b.column(2 + i).get_scalar(r) {
                        ScalarValue::Null(_) => None,
                        ScalarValue::Decimal128(v, _, _) => Some(v),
                        other => panic!("unexpected sum {other:?}"),
                    };
                }
                assert!(map.insert((a, c), sums).is_none());
            }
        }
        (map, pool.peak_bytes(), agg.radix_finalize_note())
    };

    let (expected, peak_partitioned, _) = run_mode("0", "0");
    let (uncompacted, peak_no_compact, note_no_compact) = run_mode("1500", "0");
    let (compacted, peak_compact, note_compact) = run_mode("1500", "262144");
    assert_eq!(uncompacted, expected);
    assert_eq!(compacted, expected);
    assert!(
        note_no_compact
            .as_deref()
            .is_some_and(|n| n.contains("preagg_flushes=") && !n.contains("preagg_bails=")),
        "expected uncompacted preagg without bails, got {note_no_compact:?}"
    );
    assert!(
        note_compact
            .as_deref()
            .is_some_and(|n| n.contains("preagg_bails=")),
        "expected preagg_bails in note, got {note_compact:?}"
    );
    assert!(
        peak_compact * 3 < peak_no_compact * 2 && peak_compact <= peak_partitioned * 12 / 10,
        "bail-back must stay near Partitioned and well below uncompacted: bail={peak_compact}, partitioned={peak_partitioned}, no_compact={peak_no_compact}"
    );

    // 2. Utf8 keys with NULLs and long out-of-line strings: verify exact bail-back parity and clean
    //    slab handoff.
    let utf8_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let utf8_out = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, true),
        Field::new("s", DataType::Int64, true),
    ]));
    let utf8_batches: Vec<RowVector> = (0..48usize)
        .map(|b| {
            let mut ks = Vec::with_capacity(4_096);
            let mut vs = Vec::with_capacity(4_096);
            for i in 0..4_096usize {
                let grp = ((b * 4_096 + i) / 8) % 6_000;
                if grp == 0 {
                    ks.push(ScalarValue::Null(DataType::Utf8));
                } else {
                    ks.push(ScalarValue::Utf8(format!(
                        "out-of-line-customer-key-{grp:06}"
                    )));
                }
                vs.push(ScalarValue::Int64((grp % 97 + 1) as i64));
            }
            scalar_batch(utf8_schema.clone(), &[&ks, &vs])
        })
        .collect();
    let mut expected_utf8: std::collections::BTreeMap<Option<String>, i64> = Default::default();
    for b in 0..48usize {
        for i in 0..4_096usize {
            let grp = ((b * 4_096 + i) / 8) % 6_000;
            let k = (grp != 0).then(|| format!("out-of-line-customer-key-{grp:06}"));
            *expected_utf8.entry(k).or_default() += (grp % 97 + 1) as i64;
        }
    }
    let host_u = goose_ir::GlobalContext::isolated()
        .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", "2000")
        .env("GOOSE_HASH_AGG_PREAGG_FLUSH_GROUPS", "256")
        .env("GOOSE_HASH_AGG_PREAGG_COMPACT_BYTES", "65536")
        .build();
    let _gu = host_u.enter();
    let pool_u = MemoryPool::unbounded();
    let mut agg_u = HashAggExec::new(
        vec![col("k")],
        &[goose_ir::sum(col("v"))],
        &utf8_schema,
        HashAggMode::Single,
        utf8_out,
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool_u));
    agg_u.enable_shared_partitions(&utf8_schema, 2, None, false);
    let mut st_u = agg_u.new_driver_state();
    let mut res_u = MemoryReservation::new(Some(Arc::clone(&pool_u)), "utf8-bail");
    for b in &utf8_batches {
        agg_u
            .ingest_driver_batch(&mut st_u, b, Some(&mut res_u))
            .unwrap();
        st_u.charge_to(&mut res_u).unwrap();
    }
    st_u.finish_ingest(&mut res_u).unwrap();
    let out_u = agg_u.finalize_parallel(vec![st_u], 2, 4_096).unwrap();
    drop(res_u);
    assert_eq!(pool_u.reserved_bytes(), 0);
    let mut got_utf8: std::collections::BTreeMap<Option<String>, i64> = Default::default();
    for b in out_u {
        for r in 0..b.num_rows {
            let k = match b.column(0).get_scalar(r) {
                ScalarValue::Null(_) => None,
                ScalarValue::Utf8(s) => Some(s),
                other => panic!("unexpected utf8 {other:?}"),
            };
            let ScalarValue::Int64(v) = b.column(1).get_scalar(r) else {
                unreachable!()
            };
            assert!(got_utf8.insert(k, v).is_none());
        }
    }
    assert_eq!(got_utf8, expected_utf8);
    assert!(
        agg_u
            .radix_finalize_note()
            .as_deref()
            .is_some_and(|n| n.contains("preagg_bails=")),
        "utf8 repeated stream should bail back to Partitioned: {:?}",
        agg_u.radix_finalize_note()
    );

    // 3. I64 keys with NULLs: verify exact bail-back parity including NULL routing to part 0.
    let i64_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let i64_out = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Int64, true),
    ]));
    let i64_batches: Vec<RowVector> = (0..48usize)
        .map(|b| {
            let mut ks = Vec::with_capacity(4_096);
            let mut vs = Vec::with_capacity(4_096);
            for i in 0..4_096usize {
                let grp = ((b * 4_096 + i) / 8) % 6_000;
                if grp == 0 {
                    ks.push(ScalarValue::Null(DataType::Int64));
                } else {
                    ks.push(ScalarValue::Int64(grp as i64));
                }
                vs.push(ScalarValue::Int64((grp % 53 + 1) as i64));
            }
            scalar_batch(i64_schema.clone(), &[&ks, &vs])
        })
        .collect();
    let mut expected_i64: std::collections::BTreeMap<Option<i64>, i64> = Default::default();
    for b in 0..48usize {
        for i in 0..4_096usize {
            let grp = ((b * 4_096 + i) / 8) % 6_000;
            let k = (grp != 0).then_some(grp as i64);
            *expected_i64.entry(k).or_default() += (grp % 53 + 1) as i64;
        }
    }
    let pool_i = MemoryPool::unbounded();
    let mut agg_i = HashAggExec::new(
        vec![col("k")],
        &[goose_ir::sum(col("v"))],
        &i64_schema,
        HashAggMode::Single,
        i64_out,
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool_i));
    agg_i.enable_shared_partitions(&i64_schema, 2, None, false);
    let mut st_i = agg_i.new_driver_state();
    let mut res_i = MemoryReservation::new(Some(Arc::clone(&pool_i)), "i64-bail");
    for b in &i64_batches {
        agg_i
            .ingest_driver_batch(&mut st_i, b, Some(&mut res_i))
            .unwrap();
        st_i.charge_to(&mut res_i).unwrap();
    }
    st_i.finish_ingest(&mut res_i).unwrap();
    let out_i = agg_i.finalize_parallel(vec![st_i], 2, 4_096).unwrap();
    drop(res_i);
    assert_eq!(pool_i.reserved_bytes(), 0);
    let mut got_i64: std::collections::BTreeMap<Option<i64>, i64> = Default::default();
    for b in out_i {
        for r in 0..b.num_rows {
            let k = match b.column(0).get_scalar(r) {
                ScalarValue::Null(_) => None,
                ScalarValue::Int64(v) => Some(v),
                other => panic!("unexpected i64 {other:?}"),
            };
            let ScalarValue::Int64(v) = b.column(1).get_scalar(r) else {
                unreachable!()
            };
            assert!(got_i64.insert(k, v).is_none());
        }
    }
    assert_eq!(got_i64, expected_i64);
    assert!(
        agg_i
            .radix_finalize_note()
            .as_deref()
            .is_some_and(|n| n.contains("preagg_bails=")),
        "i64 repeated stream should bail back to Partitioned: {:?}",
        agg_i.radix_finalize_note()
    );

    // 4. Bounded memory pool: `preagg_compact_bytes` clamps to `max(1 MiB, limit / (4 * D))` and an
    //    eligible Partitioned table already consuming >= half of that budget stays in Partitioned
    //    instead of entering PreAggRadix and spilling un-merged chunks.
    let host_tight = goose_ir::GlobalContext::isolated()
        .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", "1500")
        .env("GOOSE_HASH_AGG_PREAGG_FLUSH_GROUPS", "256")
        .build();
    let _gt = host_tight.enter();
    let tight_limit = 8 * 1024 * 1024; // 2 drivers -> per_driver_soft = 1 MiB
    let pool_tight = MemoryPool::new(tight_limit);
    let mut agg_tight = HashAggExec::new(
        vec![col("wk"), col("st")],
        &aggs,
        &schema,
        HashAggMode::Partial,
        output,
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool_tight));
    agg_tight.enable_shared_partitions(&schema, 2, Some(tight_limit), true);
    let mut st_tight = agg_tight.new_driver_state();
    let mut res_tight = MemoryReservation::new(Some(Arc::clone(&pool_tight)), "tight-2dec");
    for b in &batches[0] {
        agg_tight
            .ingest_driver_batch(&mut st_tight, b, Some(&mut res_tight))
            .unwrap();
        st_tight.charge_to(&mut res_tight).unwrap();
    }
    assert!(
        !matches!(st_tight, DriverAggState::Radix(_)),
        "eligible table exceeding half of per-driver soft limit must stay in Partitioned"
    );
    st_tight.finish_ingest(&mut res_tight).unwrap();
    drop((st_tight, res_tight));
    assert_eq!(pool_tight.reserved_bytes(), 0);

    // 5. L2 cache-model entry gate: a wide 7-agg DS59-like table whose L2 buffer cannot hold a full
    //    2,048-group locality window stays in Partitioned without entering PreAggRadix at all.
    let wide_schema = Arc::new(Schema::new(vec![
        Field::new("wk", DataType::Int32, false),
        Field::new("st", DataType::Int32, false),
        Field::new("d0", DataType::Decimal(7, 2), true),
        Field::new("d1", DataType::Decimal(7, 2), true),
        Field::new("d2", DataType::Decimal(7, 2), true),
        Field::new("d3", DataType::Decimal(7, 2), true),
        Field::new("d4", DataType::Decimal(7, 2), true),
        Field::new("d5", DataType::Decimal(7, 2), true),
        Field::new("d6", DataType::Decimal(7, 2), true),
    ]));
    let wide_out = Arc::new(Schema::new(vec![
        Field::new("wk", DataType::Int32, false),
        Field::new("st", DataType::Int32, false),
        Field::new("s0", DataType::Decimal(38, 2), true),
        Field::new("s1", DataType::Decimal(38, 2), true),
        Field::new("s2", DataType::Decimal(38, 2), true),
        Field::new("s3", DataType::Decimal(38, 2), true),
        Field::new("s4", DataType::Decimal(38, 2), true),
        Field::new("s5", DataType::Decimal(38, 2), true),
        Field::new("s6", DataType::Decimal(38, 2), true),
    ]));
    let wide_aggs: Vec<Expr> = (0..7)
        .map(|i| goose_ir::sum(col(format!("d{i}"))))
        .collect();
    let mut agg_wide = HashAggExec::new(
        vec![col("wk"), col("st")],
        &wide_aggs,
        &wide_schema,
        HashAggMode::Partial,
        wide_out,
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    agg_wide.enable_shared_partitions(&wide_schema, 16, None, false);
    assert!(
        !agg_wide.preagg_supported,
        "7-col Decimal SUM exceeds L2 cache-window budget and must stay in Partitioned"
    );

    // 6. Entry-time novelty cost check: when marginal new-group rate has already dropped far below
    //    short-window uniqueness (so staging would immediately exceed 1.25x of Partitioned memory),
    //    the driver stays in Partitioned without entering PreAggRadix or allocating StageParts.
    let low_nov_batches: Vec<RowVector> = (0..32usize)
        .map(|_| {
            let mut wk = Vec::with_capacity(4_096);
            let mut st = Vec::with_capacity(4_096);
            let mut d0 = Vec::with_capacity(4_096);
            let mut d1 = Vec::with_capacity(4_096);
            for i in 0..4_096usize {
                // 3,000 groups with basket run_len=10 -> by 1,800 groups, marginal_u / window_u
                // is <= 0.40, below the 2k-2dec novelty floor (~0.58).
                let g = ((i * 7 + (i / 10) * 13) / 10) % 3_000;
                wk.push(ScalarValue::Int32((g / 60) as i32));
                st.push(ScalarValue::Int32((g % 60) as i32));
                d0.push(ScalarValue::Decimal128(100, 7, 2));
                d1.push(ScalarValue::Decimal128(200, 7, 2));
            }
            scalar_batch(schema.clone(), &[&wk, &st, &d0, &d1])
        })
        .collect();
    let host_nov = goose_ir::GlobalContext::isolated()
        .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", "1800")
        .env("GOOSE_HASH_AGG_PREAGG_FLUSH_GROUPS", "256")
        .build();
    let _gn = host_nov.enter();
    let mut agg_nov = HashAggExec::new(
        vec![col("wk"), col("st")],
        &aggs,
        &schema,
        HashAggMode::Partial,
        Arc::new(Schema::new(vec![
            Field::new("wk", DataType::Int32, false),
            Field::new("st", DataType::Int32, false),
            Field::new("s0", DataType::Decimal(38, 2), true),
            Field::new("s1", DataType::Decimal(38, 2), true),
        ])),
        16,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    agg_nov.enable_shared_partitions(&schema, 2, None, false);
    assert!(agg_nov.preagg_supported);
    let mut st_nov = agg_nov.new_driver_state();
    for b in &low_nov_batches {
        agg_nov.ingest_batch(&mut st_nov, b).unwrap();
    }
    assert!(
        !matches!(st_nov, DriverAggState::Radix(_)),
        "low-novelty repeating stream must stay in Partitioned at entry"
    );
    assert!(agg_nov.radix_finalize_note().is_none());
}

#[test]
#[ignore = "release-mode 16-driver DS59-like wide medium-cardinality microbenchmark"]
fn preagg_radix_ds59_wide_medium_card_release_bench() {
    use fastant::Instant;

    use crate::memory_pool::MemoryPool;
    use crate::memory_pool::MemoryReservation;

    let schema = Arc::new(Schema::new(vec![
        Field::new("wk", DataType::Int32, false),
        Field::new("st", DataType::Int32, false),
        Field::new("d0", DataType::Decimal(7, 2), true),
        Field::new("d1", DataType::Decimal(7, 2), true),
        Field::new("d2", DataType::Decimal(7, 2), true),
        Field::new("d3", DataType::Decimal(7, 2), true),
        Field::new("d4", DataType::Decimal(7, 2), true),
        Field::new("d5", DataType::Decimal(7, 2), true),
        Field::new("d6", DataType::Decimal(7, 2), true),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("wk", DataType::Int32, false),
        Field::new("st", DataType::Int32, false),
        Field::new("s0", DataType::Decimal(38, 2), true),
        Field::new("s1", DataType::Decimal(38, 2), true),
        Field::new("s2", DataType::Decimal(38, 2), true),
        Field::new("s3", DataType::Decimal(38, 2), true),
        Field::new("s4", DataType::Decimal(38, 2), true),
        Field::new("s5", DataType::Decimal(38, 2), true),
        Field::new("s6", DataType::Decimal(38, 2), true),
    ]));
    let aggs: Vec<Expr> = (0..7)
        .map(|i| goose_ir::sum(col(format!("d{i}"))))
        .collect();

    let drivers = 16usize;
    let unique_batches_per_driver = 488usize;
    let replay_loops = 4usize; // 128M total rows
    let batch_rows = 4_096usize;
    let total_groups = 104_000i32;

    let ds59_data: Vec<Vec<RowVector>> = (0..drivers)
        .map(|d| {
            let mut rng =
                0x9E37_79B9_7F4A_7C15u64 ^ ((d as u64 + 1).wrapping_mul(0xBF58_476D_1CE4_E5B9));
            (0..unique_batches_per_driver)
                .map(|_| {
                    let mut wk = Vec::with_capacity(batch_rows);
                    let mut st = Vec::with_capacity(batch_rows);
                    let mut ds: Vec<Vec<ScalarValue>> =
                        (0..7).map(|_| Vec::with_capacity(batch_rows)).collect();
                    let mut cur_wk = 0i32;
                    let mut cur_st = 0i32;
                    let mut cur_day = 0usize;
                    for i in 0..batch_rows {
                        if i.is_multiple_of(10) {
                            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                            let g = ((rng >> 33) as i32) % total_groups;
                            cur_wk = g / 400;
                            cur_st = g % 400;
                            cur_day = ((rng >> 29) as usize) % 7;
                        }
                        wk.push(ScalarValue::Int32(cur_wk));
                        st.push(ScalarValue::Int32(cur_st));
                        for (day, col_vals) in ds.iter_mut().enumerate() {
                            if day == cur_day {
                                col_vals.push(ScalarValue::Decimal128(1234, 7, 2));
                            } else {
                                col_vals.push(ScalarValue::Null(DataType::Decimal(7, 2)));
                            }
                        }
                    }
                    let cols: Vec<&[ScalarValue]> = std::iter::once(wk.as_slice())
                        .chain(std::iter::once(st.as_slice()))
                        .chain(ds.iter().map(Vec::as_slice))
                        .collect();
                    scalar_batch(schema.clone(), &cols)
                })
                .collect()
        })
        .collect();

    for (label, trig, compact) in [
        ("Partitioned(trig=0)", "0", "0"),
        ("PreAggRadix(compact=0)", "32768", "0"),
        ("PreAggRadix(compact=16M)", "32768", "16777216"),
    ] {
        let bench_host = goose_ir::GlobalContext::isolated()
            .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", trig)
            .env("GOOSE_HASH_AGG_PREAGG_COMPACT_BYTES", compact)
            .build();
        let _g = bench_host.enter();
        let pool = MemoryPool::unbounded();
        let mut agg = HashAggExec::new(
            vec![col("wk"), col("st")],
            &aggs,
            &schema,
            HashAggMode::Partial,
            output.clone(),
            64,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        agg.enable_shared_partitions(&schema, drivers, None, false);
        let t0 = Instant::now();
        let (states, reservations): (Vec<DriverAggState>, Vec<MemoryReservation>) =
            std::thread::scope(|s| {
                let handles: Vec<_> = ds59_data
                    .iter()
                    .map(|batches| {
                        let agg = &agg;
                        let pool = &pool;
                        s.spawn(move || {
                            let mut st = agg.new_driver_state();
                            let mut res =
                                MemoryReservation::new(Some(Arc::clone(pool)), "ds59-drv");
                            for _ in 0..replay_loops {
                                for b in batches {
                                    agg.ingest_driver_batch(&mut st, b, Some(&mut res)).unwrap();
                                    st.charge_to(&mut res).unwrap();
                                }
                            }
                            st.finish_ingest(&mut res).unwrap();
                            (st, res)
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).unzip()
            });
        let p1 = t0.elapsed();
        let out = agg.finalize_parallel(states, drivers, 4096).unwrap();
        drop(reservations);
        let total = t0.elapsed();
        let out_rows: usize = out.iter().map(|b| b.num_rows).sum();
        eprintln!(
            "DS59-128M {label}: total={:.1} ms (p1={:.1} ms, p2={:.1} ms), peak_pool={:.1} MiB, out_groups={out_rows}, note={:?}",
            total.as_secs_f64() * 1e3,
            p1.as_secs_f64() * 1e3,
            (total - p1).as_secs_f64() * 1e3,
            pool.peak_bytes() as f64 / (1024.0 * 1024.0),
            agg.radix_finalize_note()
        );
    }
}

#[test]
#[ignore = "release-mode 16-driver v4 no-cliff verification (narrow 30-95%, wide 30-95%, intermediate 1..7 cols)"]
fn preagg_radix_width_crossover_release_bench() {
    use fastant::Instant;
    use goose_vector::FlatVector;
    use goose_vector::MutableBuffer;

    use crate::memory_pool::MemoryPool;
    use crate::memory_pool::MemoryReservation;

    // Solve (1 - exp(-x)) / x = target_u for x = B / G, returning G = (B / x).round().
    let groups_for_u = |baskets: usize, target_u: f64| -> usize {
        let mut lo = 1e-6f64;
        let mut hi = 20.0f64;
        for _ in 0..64 {
            let mid = 0.5 * (lo + hi);
            let u = (1.0 - (-mid).exp()) / mid;
            if u > target_u {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        let x = 0.5 * (lo + hi);
        ((baskets as f64) / x).round().max(1.0) as usize
    };

    let drivers = 16usize;
    let batch_rows = 4_096usize;
    let run_len = 10usize;

    let parse_u64 = |note: &str, key: &str| -> u64 {
        note.split(key)
            .nth(1)
            .and_then(|s| s.split([',', ']']).next())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0)
    };

    let build_and_run = |label: &str,
                         num_keys: usize,
                         num_aggs: usize,
                         sparse_nulls: bool,
                         batches_per_driver: usize,
                         probe_baskets: usize,
                         us: &[f64]| {
        let mut fields = Vec::with_capacity(num_keys + num_aggs);
        let mut out_fields = Vec::with_capacity(num_keys + num_aggs);
        let mut group_exprs = Vec::with_capacity(num_keys);
        for k in 0..num_keys {
            let name = format!("k{k}");
            fields.push(Field::new(name.clone(), DataType::Int32, false));
            out_fields.push(Field::new(name.clone(), DataType::Int32, false));
            group_exprs.push(col(name));
        }
        let mut aggs = Vec::with_capacity(num_aggs);
        for a in 0..num_aggs {
            let name = format!("d{a}");
            fields.push(Field::new(
                name.clone(),
                DataType::Decimal(7, 2),
                sparse_nulls,
            ));
            out_fields.push(Field::new(format!("s{a}"), DataType::Decimal(38, 2), true));
            aggs.push(goose_ir::sum(col(name)));
        }
        let schema = Arc::new(Schema::new(fields));
        let output = Arc::new(Schema::new(out_fields));

        for &target_u in us {
            let total_groups = groups_for_u(probe_baskets, target_u);
            let data: Vec<Vec<RowVector>> = std::thread::scope(|s| {
                let handles: Vec<_> = (0..drivers)
                    .map(|d| {
                        let schema = Arc::clone(&schema);
                        s.spawn(move || {
                            let mut rng = 0x9E37_79B9_7F4A_7C15u64
                                ^ ((d as u64 + 1).wrapping_mul(0xBF58_476D_1CE4_E5B9));
                            (0..batches_per_driver)
                                .map(|_| {
                                    let mut k0 = MutableBuffer::<i32>::with_capacity(batch_rows);
                                    let mut k1 = if num_keys == 2 {
                                        Some(MutableBuffer::<i32>::with_capacity(batch_rows))
                                    } else {
                                        None
                                    };
                                    let mut val_bufs: Vec<MutableBuffer<i128>> = (0..num_aggs)
                                        .map(|_| MutableBuffer::<i128>::with_capacity(batch_rows))
                                        .collect();
                                    let mut null_bools: Vec<Vec<bool>> = if sparse_nulls {
                                        (0..num_aggs)
                                            .map(|_| Vec::with_capacity(batch_rows))
                                            .collect()
                                    } else {
                                        Vec::new()
                                    };
                                    let mut cur_g = 0usize;
                                    let mut cur_day = 0usize;
                                    for i in 0..batch_rows {
                                        if i.is_multiple_of(run_len) {
                                            rng = rng
                                                .wrapping_mul(6364136223846793005)
                                                .wrapping_add(1);
                                            cur_g = ((rng >> 33) as usize) % total_groups;
                                            cur_day = ((rng >> 29) as usize) % num_aggs;
                                        }
                                        if let Some(ref mut k1b) = k1 {
                                            k0.push((cur_g / 1024) as i32);
                                            k1b.push((cur_g % 1024) as i32);
                                        } else {
                                            k0.push(cur_g as i32);
                                        }
                                        for a in 0..num_aggs {
                                            if sparse_nulls {
                                                let active = a == cur_day;
                                                null_bools[a].push(active);
                                                val_bufs[a].push(if active { 1234 } else { 0 });
                                            } else {
                                                val_bufs[a].push(1234 + a as i128);
                                            }
                                        }
                                    }
                                    let mut cols: Vec<Arc<Vector>> =
                                        Vec::with_capacity(num_keys + num_aggs);
                                    cols.push(Arc::new(Vector::Flat(FlatVector::Int32 {
                                        values: k0.freeze(),
                                        nulls: None,
                                    })));
                                    if let Some(k1b) = k1 {
                                        cols.push(Arc::new(Vector::Flat(FlatVector::Int32 {
                                            values: k1b.freeze(),
                                            nulls: None,
                                        })));
                                    }
                                    for (a, vb) in val_bufs.into_iter().enumerate() {
                                        let nulls = if sparse_nulls {
                                            Some(Bitmap::from_bools(&null_bools[a]))
                                        } else {
                                            None
                                        };
                                        cols.push(Arc::new(Vector::Flat(FlatVector::Decimal128 {
                                            values: vb.freeze(),
                                            precision: 7,
                                            scale: 2,
                                            nulls,
                                        })));
                                    }
                                    RowVector::new_with_rows(Arc::clone(&schema), cols, batch_rows)
                                        .unwrap()
                                })
                                .collect()
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });

            let run_one = |trig: &str, compact: &str| {
                let bench_host = goose_ir::GlobalContext::isolated()
                    .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", trig)
                    .env("GOOSE_HASH_AGG_PREAGG_COMPACT_BYTES", compact)
                    .build();
                let _g = bench_host.enter();
                let pool = MemoryPool::unbounded();
                let mut agg = HashAggExec::new(
                    group_exprs.clone(),
                    &aggs,
                    &schema,
                    HashAggMode::Partial,
                    Arc::clone(&output),
                    64,
                    OperatorMetrics::new_arc(),
                )
                .unwrap()
                .with_memory_pool(Some(&pool));
                agg.enable_shared_partitions(&schema, drivers, None, false);
                let supported = agg.preagg_supported;
                let t0 = Instant::now();
                let (states, reservations): (Vec<DriverAggState>, Vec<MemoryReservation>) =
                    std::thread::scope(|s| {
                        let handles: Vec<_> = data
                            .iter()
                            .map(|batches| {
                                let agg = &agg;
                                let pool = &pool;
                                s.spawn(move || {
                                    let mut st = agg.new_driver_state();
                                    let mut res =
                                        MemoryReservation::new(Some(Arc::clone(pool)), "v4-drv");
                                    for b in batches {
                                        agg.ingest_driver_batch(&mut st, b, Some(&mut res))
                                            .unwrap();
                                        st.charge_to(&mut res).unwrap();
                                    }
                                    st.finish_ingest(&mut res).unwrap();
                                    (st, res)
                                })
                            })
                            .collect();
                        handles.into_iter().map(|h| h.join().unwrap()).unzip()
                    });
                let out = agg.finalize_parallel(states, drivers, 4096).unwrap();
                drop(reservations);
                let elapsed_ms = t0.elapsed().as_secs_f64() * 1e3;
                let peak_mib = pool.peak_bytes() as f64 / (1024.0 * 1024.0);
                let out_rows: usize = out.iter().map(|b| b.num_rows).sum();
                let note = agg.radix_finalize_note().unwrap_or_default();
                (elapsed_ms, peak_mib, out_rows, supported, note)
            };

            let (part_ms, part_mib, out_rows, _, _) = run_one("0", "0");
            let (pa_ms, pa_mib, out_rows2, supported, _) = run_one("32768", "0");
            let (v4_ms, v4_mib, out_rows3, _, v4_note) = run_one("32768", "8388608");
            assert_eq!(out_rows, out_rows2);
            assert_eq!(out_rows, out_rows3);

            let bails = parse_u64(&v4_note, "preagg_bails=");
            let flushes = parse_u64(&v4_note, "preagg_flushes=");
            let faster_ms = part_ms.min(pa_ms);
            let chosen_mib = if !supported || bails == drivers as u64 {
                part_mib
            } else {
                pa_mib
            };

            eprintln!(
                "{:<16} {:>3.0}% G={:>7} | P={:>6.1}ms/{:>6.1}M | PA={:>6.1}ms/{:>6.1}M | V4={:>6.1}ms/{:>6.1}M fl={:>4} b={:>2} | w/fast={:.2}x m/ch={:.2}x",
                label,
                target_u * 100.0,
                total_groups,
                part_ms,
                part_mib,
                pa_ms,
                pa_mib,
                v4_ms,
                v4_mib,
                flushes,
                bails,
                v4_ms / faster_ms,
                v4_mib / chosen_mib,
            );
        }
    };

    let sweep_us: Vec<f64> = (30..=95).step_by(5).map(|p| p as f64 / 100.0).collect();

    eprintln!("=== TABLE 0: DS59 [18] PUSHED-DOWN (2k-1dec, 16x18M=288M rows) ===");
    for &g in &[150_000usize, 220_000, 368_448] {
        // Compute target_u corresponding to G at 18M/10 = 1.8M baskets so build_and_run hits G.
        let x = 1_800_000.0f64 / (g as f64);
        let u = (1.0 - (-x).exp()) / x;
        build_and_run("ds59-18-2k1dec", 2, 1, false, 4395, 1_800_000, &[u]);
    }

    eprintln!("=== TABLE 1: NARROW (1k-1dec, 16x8M=128M rows) 30%-95% ===");
    build_and_run("narrow-1k-1dec", 1, 1, false, 1953, 450_000, &sweep_us);

    eprintln!("=== TABLE 2: WIDE (2k-7dec 6/7-NULL, 16x3M=48M rows) 30%-95% ===");
    build_and_run("wide-2k-7dec", 2, 7, true, 732, 80_000, &sweep_us);

    eprintln!("=== TABLE 3: INTERMEDIATE WIDTHS (1..7 dec dense) 50/70/90% ===");
    let mid_us = [0.50, 0.70, 0.90];
    build_and_run(
        "2k-1dec-dense",
        2,
        1,
        false,
        1465,
        1465 * 4096 / 10,
        &mid_us,
    );
    build_and_run(
        "2k-2dec-dense",
        2,
        2,
        false,
        1024,
        1024 * 4096 / 10,
        &mid_us,
    );
    build_and_run(
        "2k-3dec-dense",
        2,
        3,
        false,
        1024,
        1024 * 4096 / 10,
        &mid_us,
    );
    build_and_run("2k-4dec-dense", 2, 4, false, 768, 768 * 4096 / 10, &mid_us);
    build_and_run("2k-5dec-dense", 2, 5, false, 768, 768 * 4096 / 10, &mid_us);
    build_and_run("2k-7dec-dense", 2, 7, false, 732, 732 * 4096 / 10, &mid_us);
}

#[test]
fn preagg_bailout_charges_the_folded_table_to_a_bounded_pool() {
    use crate::memory_pool::MemoryPool;
    use crate::memory_pool::MemoryReservation;

    let schema = Arc::new(Schema::new(vec![
        Field::new("wk", DataType::Int32, false),
        Field::new("st", DataType::Int32, false),
        Field::new("d0", DataType::Decimal(7, 2), true),
        Field::new("d1", DataType::Decimal(7, 2), true),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("wk", DataType::Int32, false),
        Field::new("st", DataType::Int32, false),
        Field::new("s0", DataType::Decimal(38, 2), true),
        Field::new("s1", DataType::Decimal(38, 2), true),
    ]));
    let aggs = [goose_ir::sum(col("d0")), goose_ir::sum(col("d1"))];
    // Medium-cardinality keys with one of two SUM columns NULL per run of ten rows.
    let drivers: Vec<Vec<RowVector>> = (0..2u64)
        .map(|d| {
            let mut rng = 0x517C_C1B7_2722_0A95u64 ^ (d + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            (0..64)
                .map(|_| {
                    let mut cols: [Vec<ScalarValue>; 4] = Default::default();
                    let (mut group, mut day) = (0i32, 0usize);
                    for i in 0..4_096usize {
                        if i.is_multiple_of(10) {
                            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
                            group = ((rng >> 33) as i32) % 6_000;
                            day = ((rng >> 29) as usize) % 2;
                        }
                        cols[0].push(ScalarValue::Int32(group / 60));
                        cols[1].push(ScalarValue::Int32(group % 60));
                        for slot in 0..2 {
                            cols[2 + slot].push(if slot == day {
                                ScalarValue::Decimal128(100 + (i % 50) as i128, 7, 2)
                            } else {
                                ScalarValue::Null(DataType::Decimal(7, 2))
                            });
                        }
                    }
                    let cols = cols.iter().map(Vec::as_slice).collect::<Vec<_>>();
                    scalar_batch(schema.clone(), &cols)
                })
                .collect()
        })
        .collect();
    let run = |trigger: &str, compact_bytes: &str| {
        let host = goose_ir::GlobalContext::isolated()
            .env("GOOSE_HASH_AGG_PREAGG_TRIGGER_GROUPS", trigger)
            .env("GOOSE_HASH_AGG_PREAGG_FLUSH_GROUPS", "256")
            .env("GOOSE_HASH_AGG_PREAGG_COMPACT_BYTES", compact_bytes)
            .build();
        let _g = host.enter();
        let pool = MemoryPool::new(256 << 20);
        let mut agg = HashAggExec::new(
            vec![col("wk"), col("st")],
            &aggs,
            &schema,
            HashAggMode::Partial,
            output.clone(),
            16,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        agg.enable_shared_partitions(&schema, 2, None, false);
        let bails = |agg: &HashAggExec| {
            agg.radix_finalize_note()
                .and_then(|note| {
                    let tail = note.split("preagg_bails=").nth(1)?;
                    let digits = tail.split(|c: char| !c.is_ascii_digit()).next()?;
                    digits.parse::<u64>().ok()
                })
                .unwrap_or(0)
        };
        let mut folded = false;
        let mut states = Vec::new();
        let mut charges = Vec::new();
        for driver in &drivers {
            let mut state = agg.new_driver_state();
            let mut charge = MemoryReservation::new(Some(Arc::clone(&pool)), "driver");
            for batch in driver {
                let before = bails(&agg);
                agg.ingest_driver_batch(&mut state, batch, Some(&mut charge))
                    .unwrap();
                if bails(&agg) > before {
                    // The fold reconciles the driver charge with the partitioned table it
                    // built, before the caller's next state charge.
                    let (private, _) = state.memory_breakdown();
                    assert!(
                        charge.bytes() >= private,
                        "driver charge {} must cover folded table {private}",
                        charge.bytes()
                    );
                    assert!(pool.reserved_bytes() >= charge.bytes());
                    folded = true;
                }
                state.charge_to(&mut charge).unwrap();
            }
            state.finish_ingest(&mut charge).unwrap();
            states.push(state);
            charges.push(charge);
        }
        let out = agg.finalize_parallel(states, 2, 4_096).unwrap();
        drop(charges);
        let mut sums = std::collections::BTreeMap::new();
        for b in &out {
            for r in 0..b.num_rows {
                let key = (b.column(0).get_scalar(r), b.column(1).get_scalar(r));
                let value = (b.column(2).get_scalar(r), b.column(3).get_scalar(r));
                assert!(
                    sums.insert(format!("{key:?}"), format!("{value:?}"))
                        .is_none()
                );
            }
        }
        drop(out);
        assert_eq!(pool.reserved_bytes(), 0);
        (sums, folded)
    };
    let (expected, _) = run("0", "0");
    let (bailed, folded) = run("1500", "262144");
    assert!(folded, "expected a pre-aggregation bailout");
    assert_eq!(bailed, expected);
}

#[test]
fn released_probe_scratch_invalidates_the_dictionary_group_cache() {
    use crate::memory_pool::MemoryReservation;
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)]));
    let output = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let agg = HashAggExec::new(
        vec![col("k")],
        &[count_star()],
        &schema,
        HashAggMode::Single,
        output,
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let words = ["a", "b", "c", "d"].map(|w| ScalarValue::Utf8(w.into()));
    let values = Arc::clone(scalar_batch(schema.clone(), &[&words]).column(0));
    let batch = |indices: [u32; 8]| {
        let keys = Vector::Dictionary(goose_vector::DictionaryVector {
            indices: indices.to_vec().into(),
            values: Arc::clone(&values),
            nulls: None,
        });
        RowVector::new(schema.clone(), vec![Arc::new(keys)]).unwrap()
    };
    let mut state = agg.new_driver_state();
    let mut driver = MemoryReservation::new(None, "driver");
    agg.ingest_driver_batch(&mut state, &batch([0, 1, 2, 3, 0, 1, 2, 3]), None)
        .unwrap();
    state.finish_ingest(&mut driver).unwrap();
    // The same dictionary arrives again after the cached code-to-group map was freed.
    agg.ingest_driver_batch(&mut state, &batch([3, 2, 1, 0, 3, 2, 1, 0]), None)
        .unwrap();
    let batches = agg.finalize_parallel(vec![state], 1, 128).unwrap();
    let mut counts = HashMap::new();
    for b in &batches {
        for row in 0..b.num_rows {
            counts.insert(b.column(0).get_scalar(row), b.column(1).get_scalar(row));
        }
    }
    assert_eq!(counts.len(), 4, "{counts:?}");
    assert!(
        counts.values().all(|n| *n == ScalarValue::Int64(4)),
        "{counts:?}"
    );
}

#[test]
fn default_groups_ignore_rows_outside_the_selection() {
    use crate::spill_buffer::BatchStream;
    use crate::spill_buffer::SpillableBatchBuffer;
    let input = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("set_id", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        input.field(0).clone(),
        input.field(1).clone(),
        Field::new("n", DataType::Int64, false),
    ]));
    let agg = HashAggExec::new(
        vec![col("k"), col("set_id")],
        &[count_star()],
        &input,
        HashAggMode::Single,
        output.clone(),
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    // The first row equals the grand-total key but a filter deselected it.
    let batch = scalar_batch(
        output,
        &[
            &[ScalarValue::Null(DataType::Int64), ScalarValue::Int64(3)],
            &[ScalarValue::Int64(1), ScalarValue::Int64(0)],
            &[ScalarValue::Int64(5), ScalarValue::Int64(2)],
        ],
    )
    .with_selection(goose_vector::SelectivityVector::from_bitmap(
        Bitmap::from_bools(&[false, true]),
    ));
    let defaults = [vec![
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Int64(1),
    ]];
    let mut out = SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "defaults");
    agg.append_missing_groups(
        BatchStream::from_references(vec![batch]),
        &mut out,
        &defaults,
        &[],
        None,
        None,
    )
    .unwrap();
    let stream = out.finish().unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        let batch = batch.compact();
        rows.extend((0..batch.num_rows).map(|r| batch.get_row(r)));
    }
    assert_eq!(
        rows,
        vec![
            vec![
                ScalarValue::Int64(3),
                ScalarValue::Int64(0),
                ScalarValue::Int64(2)
            ],
            vec![
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(1),
                ScalarValue::Int64(0)
            ],
        ]
    );
}

#[test]
fn raw_radix_narrow_decimal_flat_dict_constant_and_prepared_args_parity() {
    use goose_vector::AlignedBuffer;
    use goose_vector::DictionaryVector;

    // Schema matches `.goose` NarrowDecimal scan: `qty` is logically `Decimal(15, 2)` while
    // physical input vectors carry unscaled `Int64` mantissas across Flat, Dictionary, Constant,
    // and Constant-Null batches; `v` exercises `PreparedArguments` (`Program::Integer`).
    let schema = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("sk", DataType::Int64, false),
        Field::new("qty", DataType::Decimal(15, 2), true),
        Field::new("v", DataType::Int64, false),
    ]));
    let x = goose_ir::binary(
        goose_ir::col_typed(None, "v", DataType::Int64),
        goose_ir::BinaryOp::Mul,
        goose_ir::lit(3_i64),
    );
    let y = goose_ir::binary(
        goose_ir::col_typed(None, "v", DataType::Int64),
        goose_ir::BinaryOp::Mul,
        goose_ir::lit(7_i64),
    );
    let shared_int_expr = x.clone().add(y).sub(x).add(goose_ir::lit(1_i64));
    let aggr_exprs = [
        goose_ir::sum(col("qty")),
        goose_ir::avg(col("qty")),
        goose_ir::min(col("qty")),
        goose_ir::max(col("qty")),
        goose_ir::count(col("qty")),
        goose_ir::sum(shared_int_expr),
    ];
    let output = Arc::new(Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("sk", DataType::Int64, false),
        Field::new("s_qty", DataType::Decimal(38, 2), true),
        Field::new("a_qty", DataType::Decimal(38, 6), true),
        Field::new("min_qty", DataType::Decimal(15, 2), true),
        Field::new("max_qty", DataType::Decimal(15, 2), true),
        Field::new("c_qty", DataType::Int64, false),
        Field::new("s_int", DataType::Decimal(38, 0), true),
    ]));

    let mut narrow_batches = Vec::new();
    let mut wide_batches = Vec::new();
    let batch_rows = 2_048usize;
    // 16 batches * 2,048 = 32,768 nearly-unique (pk, sk) groups so the driver deterministically
    // transitions from `Local` into bare `DriverAggState::Radix` (`stage.pre_agg.is_none()`).
    for b in 0..16usize {
        let pk: Vec<i64> = (0..batch_rows)
            .map(|i| ((b * batch_rows + i) % 28_000) as i64)
            .collect();
        let sk: Vec<i64> = (0..batch_rows)
            .map(|i| (((b * batch_rows + i) * 7) % 9_973) as i64)
            .collect();
        let v_col: Vec<i64> = (0..batch_rows).map(|i| ((i + b) % 19) as i64 - 5).collect();

        let pk_vec = Arc::new(Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&pk),
            nulls: None,
        }));
        let sk_vec = Arc::new(Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&sk),
            nulls: None,
        }));
        let v_vec = Arc::new(Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&v_col),
            nulls: None,
        }));

        let (narrow_qty, wide_qty): (Arc<Vector>, Arc<Vector>) = match b % 4 {
            // 0: Flat Int64 with nulls and negative unscaled mantissas
            0 => {
                let vals: Vec<i64> = (0..batch_rows)
                    .map(|i| ((i as i64 % 41) - 10) * 25)
                    .collect();
                let valid =
                    Bitmap::from_bools(&(0..batch_rows).map(|i| i % 11 != 0).collect::<Vec<_>>());
                let narrow = Arc::new(Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&vals),
                    nulls: Some(valid.clone()),
                }));
                let wide = Arc::new(Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_fn(batch_rows, |i| i128::from(vals[i])),
                    precision: 15,
                    scale: 2,
                    nulls: Some(valid),
                }));
                (narrow, wide)
            }
            // 1: Dictionary over Flat Int64
            1 => {
                let dict_vals = [-350_i64, 0, 125, 4_200, 99_999];
                let indices: Vec<u32> = (0..batch_rows)
                    .map(|i| ((i + b) % dict_vals.len()) as u32)
                    .collect();
                let valid =
                    Bitmap::from_bools(&(0..batch_rows).map(|i| i % 13 != 0).collect::<Vec<_>>());
                let narrow = Arc::new(Vector::Dictionary(DictionaryVector {
                    indices: AlignedBuffer::from_slice(&indices),
                    values: Arc::new(Vector::Flat(FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(&dict_vals),
                        nulls: None,
                    })),
                    nulls: Some(valid.clone()),
                }));
                let wide = Arc::new(Vector::Dictionary(DictionaryVector {
                    indices: AlignedBuffer::from_slice(&indices),
                    values: Arc::new(Vector::Flat(FlatVector::Decimal128 {
                        values: AlignedBuffer::from_fn(dict_vals.len(), |i| {
                            i128::from(dict_vals[i])
                        }),
                        precision: 15,
                        scale: 2,
                        nulls: None,
                    })),
                    nulls: Some(valid),
                }));
                (narrow, wide)
            }
            // 2: Constant non-null Int64 mantissa (150 == 1.50; catches silent 10^2 cast scaling!)
            2 => (
                Arc::new(Vector::new_constant(ScalarValue::Int64(150), batch_rows)),
                Arc::new(Vector::new_constant(
                    ScalarValue::Decimal128(150, 15, 2),
                    batch_rows,
                )),
            ),
            // 3: Constant Null(Int64)
            _ => (
                Arc::new(Vector::new_constant(
                    ScalarValue::Null(DataType::Int64),
                    batch_rows,
                )),
                Arc::new(Vector::new_constant(
                    ScalarValue::Null(DataType::Decimal(15, 2)),
                    batch_rows,
                )),
            ),
        };

        narrow_batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Arc::clone(&pk_vec),
                    Arc::clone(&sk_vec),
                    narrow_qty,
                    Arc::clone(&v_vec),
                ],
            )
            .unwrap(),
        );
        wide_batches.push(
            RowVector::new(Arc::clone(&schema), vec![pk_vec, sk_vec, wide_qty, v_vec]).unwrap(),
        );
    }

    let run = |batches: &[RowVector], expect_raw_radix: bool| {
        let mut agg = HashAggExec::new(
            vec![col("pk"), col("sk")],
            &aggr_exprs,
            &schema,
            HashAggMode::Single,
            Arc::clone(&output),
            16,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        if expect_raw_radix {
            agg.enable_shared_partitions(&schema, 2, None, false);
        }
        let mut state = agg.new_driver_state();
        let mut saw_raw_radix = false;
        for batch in batches {
            agg.ingest_batch(&mut state, batch).unwrap();
            if matches!(state, DriverAggState::Radix(ref s) if s.pre_agg.is_none()) {
                saw_raw_radix = true;
            }
        }
        if expect_raw_radix {
            assert!(
                saw_raw_radix,
                "high-cardinality composite key must promote into bare DriverAggState::Radix"
            );
        }
        let out = agg.finalize_parallel(vec![state], 2, 1024).unwrap();
        let mut map = std::collections::BTreeMap::new();
        for batch in out {
            for r in 0..batch.num_rows {
                let row = batch.get_row(r);
                let key = (row[0].clone(), row[1].clone());
                assert!(map.insert(key, row).is_none());
            }
        }
        map
    };

    let got_narrow_radix = run(&narrow_batches, true);
    let expected_wide = run(&wide_batches, false);
    assert_eq!(got_narrow_radix, expected_wide);
}
