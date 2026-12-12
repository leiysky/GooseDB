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

//! 64-byte-aligned columnar vectors (`Flat`, `Dictionary`, `Constant`), `StringView`,
//! `VariantSlice` arena storage, lazy `SelectivityVector` bitmaps, zero-copy `GooseFrame` wire and
//! spill framing, runtime filters, and I/O-agnostic storage/sink/spill traits (`source`).

mod container_memory;
mod deadline;
pub mod io_scheduler;
mod scan_budget;
pub use container_memory::ContainerMemory;
pub use container_memory::RetainedBuffer;
pub use deadline::QueryDeadline;
pub use scan_budget::FragmentAttempt;
pub use scan_budget::NO_FLOW_OP;
pub use scan_budget::QueryCpuScope;
pub use scan_budget::ReadLimits;
pub use scan_budget::RemoteScanCharge;
pub use scan_budget::ScanBudgetScope;
pub use scan_budget::ScanByteBudget;
pub use scan_budget::ScanInventory;
pub use scan_budget::ScanOccurrences;
pub use scan_budget::ScanPass;
pub use scan_budget::ShardSnapshot;
pub use scan_budget::ThreadCpuSnapshot;
pub use scan_budget::ThreadFlowOpGuard;
pub use scan_budget::WorkerScanSnapshot;
pub use scan_budget::current_thread_flow_op;
pub use scan_budget::enter_thread_flow_op;
pub mod batch;
pub mod bitmap;
pub mod buffer;
mod builder;
pub use builder::ColumnBuilder;
pub use builder::FixedColumnBuilder;
pub use builder::FixedColumnRef;
pub mod concrete;
pub mod error;
pub mod frame;
pub mod kernels;
pub mod runtime_filter;
pub mod serialize;
pub mod source;
pub mod vector;

pub use batch::RowVector;
pub use bitmap::Bitmap;
pub use bitmap::MutableBitmap;
pub use bitmap::SelectivityVector;
pub use buffer::AlignedBuffer;
pub use buffer::AlignedSlab;
pub use buffer::CACHE_LINE_ALIGN;
pub use buffer::MutableAlignedSlab;
pub use buffer::MutableBuffer;
pub use concrete::BooleanFlatVector;
pub use concrete::BooleanType;
pub use concrete::ConcreteDatum;
pub use concrete::ConcreteDatumRef;
pub use concrete::ConcreteFlatVector;
pub use concrete::ConcreteFlatVectorBuilder;
pub use concrete::ConcreteRange;
pub use concrete::ConcreteType;
pub use concrete::ConcreteVector;
pub use concrete::DataRange;
pub use concrete::Date32;
pub use concrete::Date32Range;
pub use concrete::Date32Type;
pub use concrete::Decimal128;
pub use concrete::Decimal128FlatVector;
pub use concrete::Decimal128Range;
pub use concrete::Decimal128Type;
pub use concrete::DecimalMeta;
pub use concrete::Float32;
pub use concrete::Float32Type;
pub use concrete::Float64;
pub use concrete::Float64Type;
pub use concrete::Int32;
pub use concrete::Int32Type;
pub use concrete::Int64;
pub use concrete::Int64Type;
pub use concrete::NullRange;
pub use concrete::OrderedF32;
pub use concrete::OrderedF64;
pub use concrete::PrimBuilder;
pub use concrete::PrimFlatVector;
pub use concrete::TimestampMicros;
pub use concrete::TimestampMicrosType;
pub use concrete::TimestampRange;
pub use concrete::Utf8FlatVector;
pub use concrete::Utf8Type;
pub use concrete::VariantBuilderAdapter;
pub use concrete::VariantFlatVector;
pub use concrete::VariantType;
pub use error::VectorError;
pub use error::report_from_exn_frame;
pub use frame::GOOSE_FRAME_HEADER_LEN;
pub use frame::GOOSE_FRAME_MAGIC;
pub use frame::GOOSE_FRAME_VERSION;
pub use frame::GooseFrame;
pub use kernels::MAX_STRING_BYTES;
pub use kernels::cast_vector;
pub use kernels::cast_vector_with_active;
pub use kernels::convert_string_case;
pub use kernels::eval_abs;
pub use kernels::eval_between_selection;
pub use kernels::eval_binary;
pub use kernels::eval_cmp_selection;
pub use kernels::eval_cmp_selection_with_active;
pub use kernels::eval_comparison;
pub use kernels::eval_extract_year;
pub use kernels::eval_is_null;
pub use kernels::eval_string_length;
pub use kernels::eval_string_upper_lower;
pub use kernels::eval_unary_neg;
pub use kernels::eval_unary_not;
pub use kernels::hash_key_column;
pub use kernels::hash_key_row;
pub use kernels::hash_vector;
pub use kernels::select_boolean;
pub use kernels::try_cast_vector;
pub use macroweave;
pub use runtime_filter::BloomFilter;
pub use runtime_filter::EXACT_BITSET_MAX_SPAN;
pub use runtime_filter::RuntimeFilter;
pub use runtime_filter::RuntimeFilterKind;
pub use runtime_filter::exact_bitset_allowed_with_budget;
pub use serialize::COMPRESSED_CHUNK_FLAG;
pub use serialize::RowVectorChunkEncoder;
pub use serialize::decode_row_vector_chunk;
pub use serialize::encode_row_vector_chunk;
pub use serialize::encode_row_vector_chunk_compressed;
pub use serialize::row_vector_chunk_decode_reservation;
pub use serialize::try_encode_row_vector_chunk_compressed;
pub use source::CustomMorsel;
pub use source::IoError;
pub use source::IoMorsel;
pub use source::IoSignalWaker;
pub use source::IoWakeSignal;
pub use source::LocalScanPrefetcher;
pub use source::MemoryMorsel;
pub use source::MemoryTableSource;
pub use source::MorselBatchCursor;
pub use source::MorselCursor;
pub use source::MorselIoState;
pub use source::MorselPoll;
pub use source::STAGE_SOURCE_KIND_IO;
pub use source::STAGE_SOURCE_KIND_MEMORY;
pub use source::ScanAggAdjOp;
pub use source::ScanAggOp;
pub use source::ScanAggSpec;
pub use source::ScanAggStateKind;
pub use source::ScanMorsels;
pub use source::ScanPlanStats;
pub use source::ShuffleRangePrefetcher;
pub use source::ShuffleRangeRequest;
pub use source::ShuffleRangeResult;
pub use source::ShuffleSegmentId;
pub use source::ShuffleSegmentWriter;
pub use source::ShuffleStore;
pub use source::SinkCommitInfo;
pub use source::SinkDriverWriter;
pub use source::SinkEncodeTask;
pub use source::SinkMemoryReservation;
pub use source::SinkMemoryReservations;
pub use source::SinkRuntime;
pub use source::SpillFileReader;
pub use source::SpillFileWriter;
pub use source::SpillRuntime;
pub use source::TableSource;
pub use source::VariantLeaf;
pub use source::WireChunkCompression;
pub use source::WireChunkSpan;
pub use source::WireGrantEntry;
pub use source::WorkerStorageProvider;
pub use source::install_wire_chunk_compression;
pub use source::wire_chunk_compression;
pub use vector::BinaryView;
pub use vector::BinaryViewBuilder;
pub use vector::ConstantVector;
pub use vector::DictionaryVector;
pub use vector::FlatVector;
pub use vector::StringBuffer;
pub use vector::StringView;
pub use vector::StringViewBuilder;
pub use vector::VariantSlice;
pub use vector::VariantVectorBuilder;
pub use vector::Vector;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;

    use super::*;

    #[test]
    fn test_aligned_buffer_alignment_and_zero_copy_slice() {
        let mut mb = MutableBuffer::<i64>::new();
        for i in 0..100 {
            mb.push(i);
        }
        let buf = mb.freeze();
        assert_eq!(buf.as_ptr() as usize % 64, 0);
        let sliced = buf.slice(10, 20);
        assert_eq!(sliced.len(), 20);
        assert_eq!(sliced[0], 10);
        assert_eq!(sliced[19], 29);

        let empty = AlignedBuffer::<i32>::empty();
        assert!(empty.is_empty());
        assert_eq!(empty.slice(0, 0).len(), 0);
    }

    #[test]
    fn dictionary_key_hashes_match_flat_keys_with_both_null_masks() {
        let values = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("an out-of-line string".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("inline".into()),
            ],
        )
        .unwrap();
        let dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[2, 0, 1, u32::MAX, 0, 2]),
            values: Arc::new(values),
            nulls: Some(Bitmap::from_bools(&[true, true, true, false, true, true])),
        });
        for combine in [false, true] {
            let mut reference = [17; 6];
            let mut actual = reference;
            kernels::hash_vector(&Vector::Flat(dict.to_flat()), &mut reference, combine);
            kernels::hash_vector(&dict, &mut actual, combine);
            assert_eq!(actual, reference);
            let mut flat_pair = [17; 6];
            let mut dictionary_pair = flat_pair;
            let index = usize::from(combine);
            kernels::hash_key_column(&Vector::Flat(dict.to_flat()), &mut flat_pair, index, 2);
            kernels::hash_key_column(&dict, &mut dictionary_pair, index, 2);
            assert_eq!(dictionary_pair, flat_pair);
        }
    }

    #[test]
    fn selected_key_hashes_match_batch_hashes_through_nested_dictionaries() {
        let values = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("out of line grouping label".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("other".into()),
            ],
        )
        .unwrap();
        let dictionary = |values: Vector, indices: &[u32], valid: &[bool]| {
            Vector::Dictionary(DictionaryVector {
                values: Arc::new(values),
                indices: AlignedBuffer::from_slice(indices),
                nulls: Some(Bitmap::from_bools(valid)),
            })
        };
        let labels = Arc::new(dictionary(
            dictionary(values, &[0, 2, 1, 0], &[true, true, true, false]),
            &[0, 1, 2, 3, 1],
            &[true, true, true, true, false],
        ));
        let constant = Arc::new(Vector::Constant(ConstantVector {
            value: ScalarValue::Int64(-42),
            len: 5,
        }));
        for columns in [
            vec![labels.clone()],
            vec![constant.clone(), labels.clone()],
            vec![labels.clone(), constant, labels],
        ] {
            let mut hashes = [0; 5];
            for (i, col) in columns.iter().enumerate() {
                hash_key_column(col, &mut hashes, i, columns.len());
            }
            for (row, expected) in hashes.into_iter().enumerate() {
                assert_eq!(hash_key_row(&columns, row), expected);
            }
        }
    }

    #[test]
    fn equal_decimal_scales_and_integer_widths_route_to_the_same_bucket() {
        let hash = |ty, value, index, width| {
            let vector = Vector::from_scalars(&ty, &[value]).unwrap();
            let mut hashes = [17];
            hash_key_column(&vector, &mut hashes, index, width);
            hashes[0]
        };
        for (index, width) in [(0, 1), (0, 2), (1, 2)] {
            assert_eq!(
                hash(
                    DataType::Decimal(10, 2),
                    ScalarValue::Decimal128(1230, 10, 2),
                    index,
                    width
                ),
                hash(
                    DataType::Decimal(15, 3),
                    ScalarValue::Decimal128(12300, 15, 3),
                    index,
                    width
                )
            );
            assert_eq!(
                hash(DataType::Int32, ScalarValue::Int32(-19), index, width),
                hash(DataType::Int64, ScalarValue::Int64(-19), index, width)
            );
        }
    }

    #[test]
    fn paired_integer_keys_hash_the_concatenated_words_across_encodings() {
        let first = Vector::Constant(ConstantVector {
            value: ScalarValue::Int32(-3),
            len: 3,
        });
        let ints = Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(7), ScalarValue::Int64(-8)],
        )
        .unwrap();
        let second = Vector::Dictionary(DictionaryVector {
            values: Arc::new(ints),
            indices: AlignedBuffer::from_slice(&[1, 0, 1]),
            nulls: None,
        });
        let expected = [-8_i64, 7, -8].map(|n| {
            let mut bytes = [0_u8; 16];
            bytes[..8].copy_from_slice(&(-3_i64).to_le_bytes());
            bytes[8..].copy_from_slice(&n.to_le_bytes());
            goose_ir::hash::hash_bytes(&bytes)
        });
        for (left, right) in [
            (first.clone(), second.clone()),
            (
                Vector::Flat(first.to_flat()),
                Vector::Flat(second.to_flat()),
            ),
        ] {
            let mut hashes = [0; 3];
            hash_key_column(&left, &mut hashes, 0, 2);
            hash_key_column(&right, &mut hashes, 1, 2);
            assert_eq!(hashes, expected);
        }
    }

    #[test]
    fn masking_composes_validity_without_decoding_dictionary_payloads() {
        let ty = DataType::Decimal(14, 3);
        let value = ScalarValue::Decimal128(174, 14, 3);
        let null = ScalarValue::Null(ty.clone());
        let flat = Vector::from_scalars(&ty, &[value.clone(), null.clone()]).unwrap();
        let dict = |values, indices: &[u32], valid: &[bool]| {
            Vector::Dictionary(DictionaryVector {
                values: Arc::new(values),
                indices: AlignedBuffer::from_slice(indices),
                nulls: Some(Bitmap::from_bools(valid)),
            })
        };
        let inner = dict(flat, &[0, 0, 1], &[true, false, true]);
        let input = dict(inner, &[0, 1, 2, 0, 0], &[true, true, true, false, true]);
        let mask = Bitmap::from_bools(&[true, true, true, true, false]);
        let result = cast_vector_with_active(&input, Some(&mask), &ty, false).unwrap();
        let (Vector::Dictionary(before), Vector::Dictionary(after)) = (&input, &result) else {
            panic!("an identity cast should retain the dictionary encoding");
        };
        assert!(Arc::ptr_eq(&before.values, &after.values));
        assert_eq!(before.indices.as_ptr(), after.indices.as_ptr());
        for v in [result.clone(), Vector::Flat(result.to_flat())] {
            assert_eq!(v.data_type(), ty);
            assert_eq!(v.get_scalar(0), value);
            assert!((1..5).all(|row| v.get_scalar(row) == null));
        }

        let broadcast = Vector::new_constant(value.clone(), 5);
        for v in [broadcast.clone(), Vector::Flat(broadcast.to_flat())] {
            let masked = v.clone().with_active_rows(Some(&mask)).unwrap();
            assert_eq!(masked.get_scalar(0), value);
            assert_eq!(masked.get_scalar(4), null);
            assert_eq!(
                v.clone()
                    .with_active_rows(Some(&Bitmap::new_all_unset(5)))
                    .unwrap()
                    .get_scalar(0),
                null
            );
            assert_eq!(
                v.clone()
                    .with_active_rows(Some(&Bitmap::new_all_set(5)))
                    .unwrap()
                    .get_scalar(4),
                value
            );
            assert!(v.with_active_rows(Some(&Bitmap::new_all_set(4))).is_err());
        }
    }

    #[test]
    fn payload_limit_observes_only_referenced_active_non_null_values() {
        let source = Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("x".repeat(8192)),
                ScalarValue::Utf8("small".into()),
            ],
        )
        .unwrap();
        let col = Vector::Dictionary(DictionaryVector {
            values: Arc::new(source),
            indices: AlignedBuffer::from_slice(&[0, 1, 0]),
            nulls: Some(Bitmap::from_bools(&[false, true, true])),
        });
        let rows = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, false]));
        assert_eq!(col.oversized_payload(1024, Some(&rows)).unwrap(), None);
        assert_eq!(col.oversized_payload(1024, None).unwrap(), Some(8192));
        assert_eq!(col.oversized_payload(8192, None).unwrap(), None);
    }

    #[test]
    fn decoded_byte_counts_follow_selected_values_across_encodings() {
        let selected =
            SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, false, true, true]));
        for (ty, short, long) in [
            (
                DataType::Utf8,
                ScalarValue::Utf8("s".into()),
                ScalarValue::Utf8("x".repeat(20)),
            ),
            (
                DataType::Binary,
                ScalarValue::Binary(vec![1]),
                ScalarValue::Binary(vec![2; 20]),
            ),
        ] {
            let null = ScalarValue::Null(ty.clone());
            for (value, payload) in [(short, 0), (long, 20)] {
                let flat = Vector::from_scalars(
                    &ty,
                    &[value.clone(), value.clone(), null.clone(), value.clone()],
                )
                .unwrap();
                let dict = Vector::Dictionary(DictionaryVector {
                    values: Arc::new(flat.clone()),
                    indices: AlignedBuffer::from_slice(&[3, 1, 2, 0]),
                    nulls: Some(Bitmap::from_bools(&[true, true, true, true])),
                });
                for col in [flat, dict] {
                    assert_eq!(col.decoded_bytes(), 65 + 3 * payload);
                    assert_eq!(
                        col.decoded_bytes_for(1..4, Some(&selected), 2),
                        33 + payload
                    );
                }
                let constant = Vector::new_constant(value, 4);
                assert_eq!(
                    constant.decoded_bytes_for(1..4, Some(&selected), 2),
                    32 + 2 * payload
                );
            }
        }
    }

    #[test]
    fn predicate_selection_keeps_truth_separate_from_validity() {
        let source = Vector::from_scalars(
            &DataType::Boolean,
            &[
                ScalarValue::Boolean(true),
                ScalarValue::Null(DataType::Boolean),
                ScalarValue::Boolean(false),
            ],
        )
        .unwrap();
        let inner = Vector::Dictionary(DictionaryVector {
            values: Arc::new(source),
            indices: AlignedBuffer::from_slice(&[0, 1, 2, 0]),
            nulls: Some(Bitmap::from_bools(&[true, true, true, false])),
        });
        let dict = Vector::Dictionary(DictionaryVector {
            values: Arc::new(inner),
            indices: AlignedBuffer::from_slice(&[0, 2, 1, 3, 0, 2]),
            nulls: Some(Bitmap::from_bools(&[true, true, true, true, false, true])),
        });
        let rows = SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            true, true, true, true, true, false,
        ]));
        for col in [dict.clone(), Vector::Flat(dict.to_flat())] {
            assert_eq!(
                select_boolean(&col, true, Some(&rows))
                    .unwrap()
                    .to_indices(),
                vec![0]
            );
            assert_eq!(
                select_boolean(&col, false, Some(&rows))
                    .unwrap()
                    .to_indices(),
                vec![1]
            );
            assert_eq!(
                select_boolean(&col, false, None).unwrap().to_indices(),
                vec![1, 5]
            );
        }
        let constant = Vector::new_constant(ScalarValue::Boolean(false), 6);
        assert_eq!(select_boolean(&constant, false, Some(&rows)).unwrap(), rows);
        assert!(
            select_boolean(&constant, true, Some(&rows))
                .unwrap()
                .is_empty_selection()
        );
        assert!(select_boolean(&constant, false, Some(&SelectivityVector::all(5))).is_err());
    }

    #[test]
    fn selection_difference_respects_sliced_words_and_the_tail() {
        let make = |modulus| {
            let values: Vec<_> = (0..146).map(|row| row % modulus == 0).collect();
            SelectivityVector::from_bitmap(Bitmap::from_bools(&values).slice(7, 133))
        };
        let a = make(2);
        let b = make(3);
        for left in [
            &a,
            &SelectivityVector::all(133),
            &SelectivityVector::empty(133),
        ] {
            for right in [
                &b,
                &SelectivityVector::all(133),
                &SelectivityVector::empty(133),
            ] {
                let expected: Vec<_> = left
                    .iter_selected()
                    .filter(|&r| !right.is_selected(r))
                    .collect();
                assert_eq!(
                    left.difference(right).iter_selected().collect::<Vec<_>>(),
                    expected
                );
            }
        }
    }

    #[test]
    fn test_bitmap_and_selectivity_vector() {
        let bm = Bitmap::from_bools(&[true, false, true, true, false, false, true]);
        assert_eq!(bm.count_ones(), 4);
        assert!(!bm.all_set());
        let set_indices: Vec<usize> = bm.iter_set_bits().collect();
        assert_eq!(set_indices, vec![0, 2, 3, 6]);

        let sliced = bm.slice(2, 4);
        assert_eq!(sliced.iter_set_bits().collect::<Vec<_>>(), vec![0, 1]);

        let s1 = SelectivityVector::all(7);
        assert!(s1.is_all_selected());
        let s2 = SelectivityVector::from_bitmap(bm);
        let s3 = s1.intersect(&s2);
        assert_eq!(s3.to_indices(), vec![0, 2, 3, 6]);
    }

    #[test]
    fn test_string_view_inline_and_out_of_line() {
        let mut b = StringViewBuilder::with_capacity(4);
        b.append_str("hi");
        b.append_str("exactly12chr");
        b.append_str("this_is_much_longer_than_twelve_bytes");
        b.append_null();
        let flat = b.finish();
        let FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } = &flat
        else {
            panic!("Expected Utf8")
        };
        assert_eq!(views[0].len, 2);
        assert!(views[0].is_inline());
        assert!(views[1].is_inline());
        assert!(!views[2].is_inline());
        assert_eq!(views[0].as_str(buffers), "hi");
        assert_eq!(views[1].as_str(buffers), "exactly12chr");
        assert_eq!(
            views[2].as_str(buffers),
            "this_is_much_longer_than_twelve_bytes"
        );
        assert!(nulls.as_ref().is_some());
        assert!(flat.is_null(3));
    }

    #[test]
    fn test_vector_dictionary_and_kernels() {
        let dict_vals = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("AIR".into()),
                    ScalarValue::Utf8("RAIL".into()),
                ],
            )
            .unwrap(),
        );
        let indices = AlignedBuffer::from_slice(&[0u32, 1, 0, 1]);
        let dict = Vector::Dictionary(DictionaryVector {
            indices,
            values: dict_vals,
            nulls: None,
        });
        assert_eq!(dict.get_scalar(1), ScalarValue::Utf8("RAIL".into()));

        let a = Vector::from_scalars(
            &DataType::Int64,
            &[
                ScalarValue::Int64(10),
                ScalarValue::Int64(20),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(40),
            ],
        )
        .unwrap();
        let b = Vector::new_constant(ScalarValue::Int64(5), 4);
        let sum = eval_binary(&a, BinaryOp::Add, &b).unwrap();
        assert_eq!(sum.get_scalar(0), ScalarValue::Int64(15));
        assert_eq!(sum.get_scalar(1), ScalarValue::Int64(25));
        assert!(sum.is_null(2));
        assert_eq!(sum.get_scalar(3), ScalarValue::Int64(45));

        let sel = eval_cmp_selection(
            &sum,
            BinaryOp::Gt,
            &Vector::new_constant(ScalarValue::Int64(20), 4),
        )
        .unwrap();
        assert_eq!(sel.to_indices(), vec![1, 3]);
    }

    #[test]
    fn test_row_vector_compact_and_wire_roundtrip() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
            Field::new("flag", DataType::Boolean, true),
        ]));
        let c0 = Arc::new(
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                ],
            )
            .unwrap(),
        );
        let c1 = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("short".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("very_long_string_for_out_of_line_buffer".into()),
                ],
            )
            .unwrap(),
        );
        let c2 = Arc::new(
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(1.5),
                    ScalarValue::Float64(2.5),
                    ScalarValue::Float64(3.5),
                ],
            )
            .unwrap(),
        );
        let c3 = Arc::new(
            Vector::from_scalars(
                &DataType::Boolean,
                &[
                    ScalarValue::Boolean(true),
                    ScalarValue::Boolean(false),
                    ScalarValue::Null(DataType::Boolean),
                ],
            )
            .unwrap(),
        );

        let batch = RowVector::new(Arc::clone(&schema), vec![c0, c1, c2, c3])
            .unwrap()
            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                true, false, true,
            ])));
        assert_eq!(batch.active_rows(), 2);

        let bytes = encode_row_vector_chunk(std::slice::from_ref(&batch));
        let decoded = decode_row_vector_chunk(&bytes).unwrap().pop().unwrap();
        assert_eq!(decoded, batch);
        assert_eq!(decoded.num_rows, 2);
        assert_eq!(decoded.get_row(0)[0], ScalarValue::Int64(1));
        assert_eq!(
            decoded.get_row(1)[1],
            ScalarValue::Utf8("very_long_string_for_out_of_line_buffer".into())
        );
        assert_eq!(decoded.get_row(1)[3], ScalarValue::Null(DataType::Boolean));
        assert_eq!(SelectivityVector::all(0), SelectivityVector::empty(0));
    }

    #[test]
    fn test_word_level_cmp_and_between_kernels() {
        for len in [0usize, 1, 63, 64, 65, 130, 4096] {
            let mut scalars = Vec::with_capacity(len);
            let mut active_bools = Vec::with_capacity(len);
            for i in 0..len {
                if i % 7 == 0 {
                    scalars.push(ScalarValue::Null(DataType::Int32));
                } else {
                    scalars.push(ScalarValue::Int32((i % 50) as i32));
                }
                active_bools.push(!(64..128).contains(&i));
            }
            let vec = Vector::from_scalars(&DataType::Int32, &scalars).unwrap();
            let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&active_bools));

            let cmp = eval_cmp_selection_with_active(
                &vec,
                BinaryOp::GtEq,
                &Vector::new_constant(ScalarValue::Int64(20), len),
                Some(&active),
            )
            .unwrap();

            let btw = eval_between_selection(
                &vec,
                &ScalarValue::Int64(10),
                &ScalarValue::Int64(30),
                Some(&active),
            )
            .unwrap();

            let expected_cmp: Vec<u32> = (0..len)
                .filter(|&i| {
                    active_bools[i] && matches!(scalars[i], ScalarValue::Int32(v) if v >= 20)
                })
                .map(|i| i as u32)
                .collect();
            let expected_btw: Vec<u32> = (0..len)
                .filter(|&i| {
                    active_bools[i]
                        && matches!(scalars[i], ScalarValue::Int32(v) if (10..=30).contains(&v))
                })
                .map(|i| i as u32)
                .collect();

            assert_eq!(cmp.to_indices(), expected_cmp, "cmp mismatch for len={len}");
            assert_eq!(
                btw.to_indices(),
                expected_btw,
                "between mismatch for len={len}"
            );
        }
    }

    #[test]
    fn test_concrete_vector_decimal_meta_and_macroweave_macros() {
        // Decimal128 carries (precision, scale) cleanly across Builder, ConcreteVector, and
        // DataRange.
        let mut dec_builder = <Decimal128Type as ConcreteType>::Builder::with_capacity_and_meta(
            3,
            DecimalMeta::new(12, 2),
        );
        dec_builder.append(Decimal128(1050));
        dec_builder.append_null();
        dec_builder.append(Decimal128(2500));
        let dec_flat = dec_builder.finish();
        assert_eq!(dec_flat.meta(), DecimalMeta::new(12, 2));
        let dec_vec = Vector::Flat(dec_flat.upcast());
        assert_eq!(dec_vec.data_type(), DataType::Decimal(12, 2));
        let concrete_dec = dec_vec.downcast::<Decimal128Type>().unwrap();
        assert_eq!(concrete_dec.meta(), DecimalMeta::new(12, 2));
        assert_eq!(concrete_dec.get(0), Some(Decimal128(1050)));
        assert_eq!(concrete_dec.get(1), None);
        assert_eq!(concrete_dec.get(2), Some(Decimal128(2500)));

        // Dictionary & Constant encodings downcast without eager `.to_flat()`.
        let dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[2u32, 0, 1]),
            values: Arc::new(dec_vec.clone()),
            nulls: Some(Bitmap::from_bools(&[true, false, true])),
        });
        let concrete_dict = dict.downcast::<Decimal128Type>().unwrap();
        assert!(matches!(concrete_dict, ConcreteVector::Dictionary { .. }));
        assert_eq!(concrete_dict.meta(), DecimalMeta::new(12, 2));
        assert_eq!(concrete_dict.get(0), Some(Decimal128(2500)));
        assert_eq!(concrete_dict.get(1), None);
        assert_eq!(concrete_dict.get(2), None);
        assert_eq!(concrete_dict.upcast().data_type(), DataType::Decimal(12, 2));

        let const_dec = Vector::new_constant(ScalarValue::Decimal128(999, 10, 3), 4);
        let concrete_const = const_dec.downcast::<Decimal128Type>().unwrap();
        assert!(matches!(concrete_const, ConcreteVector::Const { .. }));
        assert_eq!(concrete_const.meta(), DecimalMeta::new(10, 3));
        assert_eq!(concrete_const.get(3), Some(Decimal128(999)));

        // Verify stable macroweave dispatch macros expand cleanly.
        let mut count = 0usize;
        with_number_types!(|T| {
            let _ = <T as ConcreteType>::default_data_type();
            count += 1;
        });
        assert_eq!(count, 10);

        let mut all_count = 0usize;
        with_all_types!(|T| {
            let _ = <T as ConcreteType>::default_data_type();
            all_count += 1;
        });
        assert_eq!(all_count, 17);

        let v_scalar = ScalarValue::Variant(
            goose_ir::variant::parse_json(r#"{"a":1,"b":[true,"hi"]}"#).unwrap(),
        );
        let v_vec = Vector::from_scalars(
            &DataType::Variant,
            &[v_scalar.clone(), ScalarValue::Null(DataType::Variant)],
        )
        .unwrap();
        let concrete_v = v_vec.downcast::<VariantType>().unwrap();
        assert_eq!(
            concrete_v.get(0).unwrap().to_json_string(),
            r#"{"a":1,"b":[true,"hi"]}"#
        );
        assert!(concrete_v.get(1).is_none());

        // Wire round-trip + corruption check for FlatVector::Variant.
        let v_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Variant, true)]));
        let v_batch = RowVector::new(v_schema, vec![Arc::new(v_vec.clone())]).unwrap();
        let wire = encode_row_vector_chunk(std::slice::from_ref(&v_batch));
        let decoded = decode_row_vector_chunk(&wire).unwrap();
        assert_eq!(decoded[0], v_batch);

        // Canonical hashing: {"b":1,"a":2.0} hashes identically to {"a":2,"b":1}
        let va = goose_ir::variant::parse_json(r#"{"b":1,"a":2.0}"#).unwrap();
        let vb = goose_ir::variant::parse_json(r#"{"a":2,"b":1}"#).unwrap();
        let h_vec = Vector::from_scalars(
            &DataType::Variant,
            &[ScalarValue::Variant(va), ScalarValue::Variant(vb)],
        )
        .unwrap();
        let mut hashes = [0u64; 2];
        hash_vector(&h_vec, &mut hashes, false);
        assert_eq!(hashes[0], hashes[1]);

        // Sparse arena repacking (< 50% above 64 KiB).
        let big_json = format!(r#"{{"pad":"{}"}}"#, "x".repeat(2000));
        let big_v = goose_ir::variant::parse_json(&big_json).unwrap();
        let mut big_b = VariantVectorBuilder::with_capacity(64);
        for _ in 0..64 {
            big_b.append_value(&big_v);
        }
        let big_flat = Vector::Flat(big_b.finish());
        let taken = big_flat.take(&[0, 1]);
        let Vector::Flat(FlatVector::Variant { arena, .. }) = &taken else {
            unreachable!()
        };
        assert!(
            arena.len() < 8 * 1024,
            "sparse arena should repack, got {}",
            arena.len()
        );

        let primitive_bytes = |v: &FlatVector| -> usize {
            match_primitive_types!(|Variant, Prim| {
                match v {
                    #(FlatVector::Variant { .. } => std::mem::size_of::<Prim>(),)*
                    _ => 0,
                }
            })
        };
        assert_eq!(
            primitive_bytes(
                &Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)])
                    .unwrap()
                    .to_flat()
            ),
            4
        );
        assert_eq!(
            primitive_bytes(
                &Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)])
                    .unwrap()
                    .to_flat()
            ),
            8
        );
        assert_eq!(
            primitive_bytes(
                &Vector::from_scalars(&DataType::Float64, &[ScalarValue::Float64(1.0)])
                    .unwrap()
                    .to_flat()
            ),
            8
        );
        assert_eq!(primitive_bytes(&dec_vec.to_flat()), 0);

        let is_concrete_supported = |v: &FlatVector| -> bool {
            match_all_types!(|Variant, Ty| {
                match v {
                    #(FlatVector::Variant { .. } => {
                        let _ = <Ty as ConcreteType>::default_data_type();
                        true
                    })*
                }
            })
        };
        assert!(is_concrete_supported(&dec_vec.to_flat()));
    }

    #[test]
    fn test_vector_take_preserves_dictionary_encoding() {
        let dict_vals = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("alpha_long_string_value".into()),
                    ScalarValue::Utf8("beta_long_string_value".into()),
                    ScalarValue::Utf8("gamma_long_string_value".into()),
                ],
            )
            .unwrap(),
        );
        let dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32, 2, 1, 2, 0]),
            values: Arc::clone(&dict_vals),
            nulls: Some(Bitmap::from_bools(&[true, true, false, true, true])),
        });
        let taken = dict.take(&[3, 2, 0]);
        assert!(
            matches!(taken, Vector::Dictionary(_)),
            "Vector::take must preserve Dictionary encoding instead of flattening"
        );
        assert_eq!(taken.len(), 3);
        assert_eq!(
            taken.get_scalar(0),
            ScalarValue::Utf8("gamma_long_string_value".into())
        );
        assert!(taken.is_null(1));
        assert_eq!(
            taken.get_scalar(2),
            ScalarValue::Utf8("alpha_long_string_value".into())
        );
    }

    #[test]
    fn test_utf8_repacks_sparse_out_of_line_slabs_on_take_and_compact() {
        // Build > 256 KiB of out-of-line string slabs across 2,000 rows, then select just 4 rows.
        let mut b = StringViewBuilder::with_capacity(2_000);
        for i in 0..2_000 {
            b.append_str(&format!("payload_row_{i:06}_{}", "x".repeat(120)));
        }
        let flat = b.finish();
        let orig_slab_bytes: usize = match &flat {
            FlatVector::Utf8 { buffers, .. } => buffers.iter().map(|s| s.len()).sum(),
            _ => unreachable!(),
        };
        assert!(orig_slab_bytes > 200 * 1024);

        // 1. FlatVector::take must repack sparse slabs (< 25% utilization above 64 KiB).
        let taken = flat.take(&[5, 500, 1_000, 1_999]);
        let repacked_bytes: usize = match &taken {
            FlatVector::Utf8 { buffers, .. } => buffers.iter().map(|s| s.len()).sum(),
            _ => unreachable!(),
        };
        assert!(
            repacked_bytes < 4 * 1024,
            "Expected sparse UTF-8 slab to be repacked below 4 KiB, got {repacked_bytes} bytes (was {orig_slab_bytes})"
        );
        assert_eq!(taken.get_scalar(0), flat.get_scalar(5));
        assert_eq!(taken.get_scalar(3), flat.get_scalar(1_999));

        // 2. RowVector::compact on a sliced batch (selection = None) must also repack sparse slabs.
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let batch = RowVector::new(schema, vec![Arc::new(Vector::Flat(flat.clone()))]).unwrap();
        let sliced = batch.slice(10, 4);
        let compacted = sliced.compact();
        let compacted_bytes: usize = match compacted.column(0).as_ref() {
            Vector::Flat(FlatVector::Utf8 { buffers, .. }) => buffers.iter().map(|s| s.len()).sum(),
            _ => unreachable!(),
        };
        assert!(
            compacted_bytes < 4 * 1024,
            "RowVector::compact must repack sparse sliced UTF-8 slabs, got {compacted_bytes}"
        );
        assert_eq!(compacted.get_row(0)[0], flat.get_scalar(10));
        assert_eq!(compacted.get_row(3)[0], flat.get_scalar(13));

        // 3. FlatVector::take_shared shares the original slab Arc without repacking, and a
        //    subsequent RowVector::compact still repacks when materialized.
        let shared = flat.take_shared(&[5, 500, 1_000, 1_999]);
        let shared_bytes: usize = match &shared {
            FlatVector::Utf8 { buffers, .. } => buffers.iter().map(|s| s.len()).sum(),
            _ => unreachable!(),
        };
        assert_eq!(shared_bytes, orig_slab_bytes);
        assert_eq!(shared.get_scalar(0), flat.get_scalar(5));
        assert_eq!(shared.get_scalar(3), flat.get_scalar(1_999));
    }

    #[test]
    fn test_utf8_null_repack_dict_and_decimal_meta() {
        // 1. FlatVector::with_validity masking all rows to NULL on a >64 KiB out-of-line slab, then
        //    repacking via RowVector::compact must zero NULL StringViews so eval_comparison and
        //    Vector::concat never OOB-panic against empty buffers.
        let mut b = StringViewBuilder::with_capacity(1_000);
        for i in 0..1_000 {
            b.append_str(&format!("out_of_line_payload_{i:05}_{}", "z".repeat(90)));
        }
        let all_null_flat = b.finish().with_validity(Some(Bitmap::new_all_unset(1_000)));
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let batch = RowVector::new(schema, vec![Arc::new(Vector::Flat(all_null_flat))]).unwrap();
        let compacted = batch.compact();
        let col = compacted.column(0).as_ref();
        assert_eq!(col.len(), 1_000);
        for i in 0..1_000 {
            assert!(col.is_null(i));
        }
        let cmp = eval_comparison(
            col,
            BinaryOp::Eq,
            &Vector::new_constant(ScalarValue::Utf8("needle".into()), 1_000),
        )
        .unwrap();
        assert_eq!(cmp.len(), 1_000);
        assert!(cmp.is_null(0));
        let joined = Vector::concat(&DataType::Utf8, &[col, col]).unwrap();
        assert_eq!(joined.len(), 2_000);
        assert!(joined.is_null(1_999));

        // 2. Vector::Constant::take must panic on out-of-bounds index even in release builds.
        let c = Vector::new_constant(ScalarValue::Int32(7), 2);
        assert!(std::panic::catch_unwind(|| c.take(&[2])).is_err());

        // 3. All-null Dictionary with empty values must convert via to_flat() without OOB panic.
        let empty_vals = Arc::new(Vector::new_null(DataType::Utf8, 0));
        let all_null_dict = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32, 0, 0]),
            values: empty_vals,
            nulls: Some(Bitmap::new_all_unset(3)),
        });
        let flat_from_empty_dict = all_null_dict.to_flat();
        assert_eq!(flat_from_empty_dict.len(), 3);
        for i in 0..3 {
            assert!(flat_from_empty_dict.is_null(i));
        }

        // 4. RowVector::compact must also repack sparse out-of-line slabs inside Dictionary values.
        let mut dict_builder = StringViewBuilder::with_capacity(2_000);
        for i in 0..2_000 {
            dict_builder.append_str(&format!("dict_val_{i:06}_{}", "q".repeat(120)));
        }
        let sparse_dict_vals = dict_builder.finish().take(&[10, 1_500]);
        let dict_vec = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&[0u32, 1, 0]),
            values: Arc::new(Vector::Flat(sparse_dict_vals)),
            nulls: None,
        });
        let dict_schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Utf8, false)]));
        let dict_batch = RowVector::new(dict_schema, vec![Arc::new(dict_vec)]).unwrap();
        let dict_compacted = dict_batch.compact();
        assert_eq!(dict_compacted.num_rows, 3);
        assert_eq!(
            dict_compacted.get_row(1)[0],
            ScalarValue::Utf8(format!("dict_val_{:06}_{}", 1_500, "q".repeat(120)))
        );

        // 5. Decimal128Type default metadata is (38, 0) and survives wire encode/decode.
        assert_eq!(
            <Decimal128Type as ConcreteType>::default_data_type(),
            DataType::Decimal(38, 0)
        );
        let null_dec = Vector::new_null(DataType::Null, 2)
            .downcast::<Decimal128Type>()
            .unwrap()
            .upcast();
        assert_eq!(null_dec.data_type(), DataType::Decimal(38, 0));
        let dec_schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            DataType::Decimal(38, 0),
            true,
        )]));
        let dec_batch = RowVector::new(dec_schema, vec![Arc::new(null_dec)]).unwrap();
        let encoded = encode_row_vector_chunk(std::slice::from_ref(&dec_batch));
        let decoded = decode_row_vector_chunk(&encoded).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(
            decoded[0].schema.field(0).data_type,
            DataType::Decimal(38, 0)
        );
    }
}
