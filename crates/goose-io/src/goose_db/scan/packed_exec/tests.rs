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

use std::io::Cursor;
use std::sync::Arc;

use goose_vector::AlignedBuffer;
use goose_vector::RuntimeFilter;

use super::*;
use crate::adaptive_encoder::EncoderProfile;
use crate::goose_db::codec::CodecChoice;
use crate::goose_db::codec::ColumnCodec;
use crate::goose_db::encoding::EncodingChoice;
use crate::goose_db::paged::V2PageDecompressor;
use crate::goose_db::paged::V2StripeDecomp;
use crate::goose_db::paged::decode_dict_vector;
use crate::goose_db::paged::decode_v2_page;
use crate::goose_db::paged::eval_v2_page_predicates;
use crate::goose_db::paged::write_paged_column;
use crate::parquet_decoder::eval_early_predicates;

#[test]
fn stripe_always_true_certificates_are_sound_across_bounds_nulls_like_and_runtime_filters() {
    let stats = ColumnStats {
        min: Some(ScalarValue::Date32(10_000)),
        max: Some(ScalarValue::Date32(10_400)),
        null_count: Some(0),
    };
    assert!(stripe_always_true_by_predicates(
        &stats,
        4096,
        &DataType::Date32,
        &[EarlyPredicate::Cmp {
            op: BinaryOp::LtEq,
            lit: ScalarValue::Date32(10_400),
        }]
    ));
    assert!(!stripe_always_true_by_predicates(
        &stats,
        4096,
        &DataType::Date32,
        &[EarlyPredicate::Cmp {
            op: BinaryOp::Lt,
            lit: ScalarValue::Date32(10_400),
        }]
    ));

    // Nulls > 0 must reject value comparisons!
    let nullable_stats = ColumnStats {
        null_count: Some(1),
        ..stats.clone()
    };
    assert!(!stripe_always_true_by_predicates(
        &nullable_stats,
        4096,
        &DataType::Date32,
        &[EarlyPredicate::Cmp {
            op: BinaryOp::LtEq,
            lit: ScalarValue::Date32(20_000),
        }]
    ));

    // Hash-membership RuntimeFilter must NEVER be certified always-true even when bounds cover!
    let rf_hash = RuntimeFilter::from_i64_keys("k", &[10, 50]);
    let int_stats = ColumnStats {
        min: Some(ScalarValue::Int64(20)),
        max: Some(ScalarValue::Int64(30)),
        null_count: Some(0),
    };
    assert!(!stripe_always_true_by_predicates(
        &int_stats,
        100,
        &DataType::Int64,
        &[EarlyPredicate::Runtime(rf_hash)]
    ));

    // Pure LIKE prefix certificate.
    let str_stats = ColumnStats {
        min: Some(ScalarValue::Utf8("PROMO-AAA".to_owned())),
        max: Some(ScalarValue::Utf8("PROMO-ZZZ".to_owned())),
        null_count: Some(0),
    };
    assert!(stripe_always_true_by_predicates(
        &str_stats,
        100,
        &DataType::Utf8,
        &[EarlyPredicate::Like("PROMO%".to_owned())]
    ));
    assert!(!stripe_always_true_by_predicates(
        &str_stats,
        100,
        &DataType::Utf8,
        &[EarlyPredicate::Like("PROMO%X".to_owned())]
    ));
}

#[test]
fn packed_predicates_and_aggregates_match_reference_across_encodings_and_nulls() {
    let n = 2_500usize;
    let field = Field::new("p", DataType::Decimal(15, 2), true);
    let vals_i128: Vec<i128> = (0..n).map(|i| ((i % 17) as i128 - 5) * 100).collect();
    let valid: Vec<bool> = (0..n).map(|i| i % 11 != 3).collect();
    let nulls = Some(Bitmap::from_bools(&valid));
    let vec = Arc::new(Vector::Flat(FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(&vals_i128),
        precision: 15,
        scale: 2,
        nulls: nulls.clone(),
    }));

    let pfor_vals_i128: Vec<i128> = (0..n)
        .map(|i| (i as i128 * 17 - 500) * 100 + if i % 683 == 5 { 9_000_000 } else { 0 })
        .collect();
    let pfor_vec = Arc::new(Vector::Flat(FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(&pfor_vals_i128),
        precision: 15,
        scale: 2,
        nulls: nulls.clone(),
    }));

    for (enc_choice, src_vec, src_vals) in [
        (EncodingChoice::Plain, &vec, &vals_i128),
        (EncodingChoice::ForBitPack, &vec, &vals_i128),
        (EncodingChoice::Rle, &vec, &vals_i128),
        (EncodingChoice::Dictionary, &vec, &vals_i128),
        (EncodingChoice::Auto, &pfor_vec, &pfor_vals_i128),
    ] {
        let mut buf = Cursor::new(Vec::new());
        let written = write_paged_column(
            &mut buf,
            &field,
            src_vec,
            enc_choice,
            CodecChoice::Explicit(ColumnCodec::Uncompressed),
            EncoderProfile::default(),
            4096,
        )
        .unwrap();
        let file_bytes = buf.into_inner();
        let p = &written.meta;
        let idx_start = p.page_index.offset as usize;
        let idx_end = idx_start + p.page_index.compressed_len as usize;
        let index =
            PageIndex::decode(&file_bytes[idx_start..idx_end], p.page_count, p.data_len).unwrap();
        let dict = p.dict.map(|d| {
            let s = d.offset as usize;
            decode_dict_vector(
                &file_bytes[s..s + d.compressed_len as usize],
                &DataType::Int64,
                true,
            )
            .unwrap()
        });

        let entry = &index.pages[0];
        if enc_choice == EncodingChoice::Auto {
            assert_eq!(entry.encoding, PageEncoding::PforFastLanes1024);
        }
        let p_start = (p.data_offset + u64::from(entry.rel_offset)) as usize;
        let p_end = p_start + entry.compressed_len as usize;
        let mut decomp = V2PageDecompressor::new(None).unwrap();
        let mut sdecomp = V2StripeDecomp::new();
        let raw = decomp
            .decompress(
                &file_bytes[p_start..p_end],
                entry.uncompressed_len as usize,
                entry.codec,
                &mut sdecomp,
            )
            .unwrap()
            .to_vec();

        let preds = vec![EarlyPredicate::Between {
            low: ScalarValue::Decimal128(-200, 15, 2),
            high: ScalarValue::Decimal128(600, 15, 2),
        }];
        let active_mask: Vec<bool> = (0..n).map(|i| i % 5 != 1).collect();
        let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&active_mask));
        let mut scratch = PageDecodeScratch::new();

        if enc_choice != EncodingChoice::Dictionary {
            let got = try_eval_page_predicates_packed(
                &raw,
                &index,
                0,
                &field,
                true,
                &preds,
                Some(&active),
                false,
                &mut scratch,
            )
            .unwrap()
            .expect("packed predicate path should handle encoding");
            let (expected_sel, _) = eval_v2_page_predicates(
                &raw,
                entry,
                &field,
                true,
                None,
                None,
                None,
                &preds,
                Some(&active),
                false,
                &mut scratch,
            )
            .unwrap();
            let got_rows: Vec<usize> = got.0.iter_selected().collect();
            let exp_rows: Vec<usize> = expected_sel.iter_selected().collect();
            assert_eq!(got_rows, exp_rows, "encoding {enc_choice:?}");
        }

        // Verify packed SUM / MIN / MAX / COUNT(col) match reference values on active & valid
        // rows.
        let col_page = PackedColPage {
            raw: &raw,
            index: &index,
            page_idx: 0,
            data_type: &field.data_type,
            narrow_decimal_i64: true,
            dict: dict.as_deref(),
        };
        let pages = [Some(col_page)];
        let mut exp_cnt = 0u64;
        let mut exp_sum = 0i128;
        let mut exp_prod = 0i128;
        let mut exp_min = i128::MAX;
        let mut exp_max = i128::MIN;
        for i in 0..n {
            if active_mask[i] && valid[i] {
                exp_cnt += 1;
                exp_sum += src_vals[i];
                exp_prod += src_vals[i] * (100 - src_vals[i]);
                exp_min = exp_min.min(src_vals[i]);
                exp_max = exp_max.max(src_vals[i]);
            }
        }

        let mut aux = Vec::new();
        for (op, state_kind, expected_acc) in [
            (
                ScanAggOp::SumCol { output_slot: 0 },
                ScanAggStateKind::WideDecimalSum3 { scale: 2 },
                Some(exp_sum),
            ),
            (
                ScanAggOp::MinCol { output_slot: 0 },
                ScanAggStateKind::MinMaxScalar {
                    output_type: field.data_type.clone(),
                },
                Some(exp_min),
            ),
            (
                ScanAggOp::MaxCol { output_slot: 0 },
                ScanAggStateKind::MinMaxScalar {
                    output_type: field.data_type.clone(),
                },
                Some(exp_max),
            ),
            (
                ScanAggOp::SumAdjustedProduct {
                    left_slot: 0,
                    right_slot: 0,
                    right_adj: Some((goose_vector::ScanAggAdjOp::ConstSub, 100)),
                },
                ScanAggStateKind::WideDecimalSum3 { scale: 4 },
                Some(exp_prod),
            ),
        ] {
            let spec = ScanAggSpec { op, state_kind };
            let mut cnt = 0u64;
            let mut acc = None;
            let handled = try_update_packed_agg_on_page(
                &spec,
                Some(&active),
                &pages,
                &mut scratch,
                &mut aux,
                &mut cnt,
                &mut acc,
            )
            .unwrap();
            assert!(handled, "packed agg should handle {enc_choice:?}");
            assert_eq!(cnt, exp_cnt);
            assert_eq!(acc, expected_acc);
        }
    }
}

#[test]
fn integer_runtime_filters_evaluate_on_packed_pages_like_decoded_vectors() {
    let n = 3_000usize;
    let values: Vec<i64> = (0..n as i64)
        .map(|i| (i * 17) % 2_400 - 500 + if i % 683 == 5 { 9_000_000 } else { 0 })
        .collect();
    let valid: Vec<bool> = (0..n).map(|i| i % 11 != 3).collect();
    let nulls = Some(Bitmap::from_bools(&valid));
    let active_mask: Vec<bool> = (0..n).map(|i| i % 5 != 1).collect();
    let active = SelectivityVector::from_bitmap(Bitmap::from_bools(&active_mask));
    // Dense keys skip the PFOR exception values; sparse keys add one plus far-apart keys.
    let dense_keys: Vec<i64> = values
        .iter()
        .copied()
        .step_by(7)
        .filter(|&v| v < 1_000_000)
        .collect();
    let sparse_keys: Vec<i64> = dense_keys
        .iter()
        .copied()
        .chain([9_000_005, -40_000_000, 90_000_000])
        .collect();

    for data_type in [DataType::Int32, DataType::Int64] {
        let field = Field::new("k", data_type.clone(), true);
        let vec = Arc::new(Vector::Flat(if data_type == DataType::Int32 {
            let narrow: Vec<i32> = values.iter().map(|&v| v as i32).collect();
            FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&narrow),
                nulls: nulls.clone(),
            }
        } else {
            FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&values),
                nulls: nulls.clone(),
            }
        }));
        let narrow_keys = |keys: &[i64]| keys.iter().map(|&k| k as i32).collect::<Vec<_>>();
        let filters = [
            RuntimeFilter::from_i64_range("k", -100, 1_200, 0.5),
            RuntimeFilter::from_i32_range("k", 0, 9_000_005, 0.5),
            RuntimeFilter::from_i64_keys("k", &dense_keys),
            RuntimeFilter::from_i64_keys("k", &sparse_keys),
            RuntimeFilter::from_i32_keys("k", &narrow_keys(&dense_keys)),
            RuntimeFilter::from_i32_keys("k", &narrow_keys(&sparse_keys)),
            RuntimeFilter::from_i32_keys("k", &[1_000_000]),
            RuntimeFilter::empty("k"),
        ];
        assert!(matches!(
            &filters[2].kind,
            RuntimeFilterKind::Int64 {
                exact_bitset: Some(_),
                ..
            }
        ));
        assert!(matches!(
            &filters[3].kind,
            RuntimeFilterKind::Int64 { bloom: Some(_), .. }
        ));

        for (enc_choice, encoding) in [
            (EncodingChoice::ForBitPack, PageEncoding::ForBitPack),
            (EncodingChoice::Auto, PageEncoding::PforFastLanes1024),
        ] {
            let mut buf = Cursor::new(Vec::new());
            let written = write_paged_column(
                &mut buf,
                &field,
                &vec,
                enc_choice,
                CodecChoice::Explicit(ColumnCodec::Uncompressed),
                EncoderProfile::default(),
                4096,
            )
            .unwrap();
            let file_bytes = buf.into_inner();
            let p = &written.meta;
            let idx_start = p.page_index.offset as usize;
            let idx_end = idx_start + p.page_index.compressed_len as usize;
            let index =
                PageIndex::decode(&file_bytes[idx_start..idx_end], p.page_count, p.data_len)
                    .unwrap();
            let entry = &index.pages[0];
            assert_eq!(entry.encoding, encoding, "{data_type:?}");
            let p_start = (p.data_offset + u64::from(entry.rel_offset)) as usize;
            let raw = &file_bytes[p_start..p_start + entry.compressed_len as usize];
            let mut scratch = PageDecodeScratch::new();
            let decoded =
                decode_v2_page(raw, entry, &field, false, None, None, &mut scratch).unwrap();

            for rf in &filters {
                for extra in [None, Some(ScalarValue::Int64(5_000))] {
                    let mut preds = vec![EarlyPredicate::Runtime(rf.clone())];
                    if let Some(lit) = extra {
                        let lit = if data_type == DataType::Int32 {
                            ScalarValue::Int32(5_000)
                        } else {
                            lit
                        };
                        preds.push(EarlyPredicate::Cmp {
                            op: BinaryOp::Lt,
                            lit,
                        });
                    }
                    for initial in [None, Some(&active)] {
                        let expected = eval_early_predicates(&preds, &decoded, initial)
                            .unwrap()
                            .iter_selected()
                            .collect::<Vec<_>>();
                        for need_output_vector in [false, true] {
                            let (sel, _) = try_eval_page_predicates_packed(
                                raw,
                                &index,
                                0,
                                &field,
                                false,
                                &preds,
                                initial,
                                need_output_vector,
                                &mut scratch,
                            )
                            .unwrap()
                            .expect("runtime filter evaluates on the packed page");
                            assert_eq!(
                                sel.iter_selected().collect::<Vec<_>>(),
                                expected,
                                "{data_type:?} {encoding:?} {:?}",
                                rf.kind
                            );
                        }
                    }
                }
            }
        }
    }

    // String filters and mismatched logical types stay on the decoded path.
    let kind = PackedLaneKind::Int64;
    let utf8 = RuntimeFilter::from_str_keys("k", ["a"].into_iter());
    assert!(compile_runtime_i64(&utf8, kind).is_none());
    let decimal = PackedLaneKind::NarrowDecimal {
        precision: 15,
        scale: 2,
    };
    let other_scale =
        RuntimeFilter::from_i64_keys("k", &[1]).with_logical_type(DataType::Decimal(15, 3));
    assert!(compile_runtime_i64(&other_scale, decimal).is_none());
    let same_scale =
        RuntimeFilter::from_i64_keys("k", &[1]).with_logical_type(DataType::Decimal(15, 2));
    assert!(compile_runtime_i64(&same_scale, decimal).is_some());
}
