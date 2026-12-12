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

use goose_vector::ScanAggOp;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;
use goose_vector::TableSource;

use super::aggregate::WIDE_DECIMAL_RADIX;
use super::*;
use crate::goose_db::GooseDb;
use crate::goose_db::Schema;
use crate::goose_db::scan::with_goose_delete_positions;

#[test]
fn roaring64_deletion_vectors_skip_deleted_pages_and_mask_pushed_aggregates_and_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("dv_test.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Decimal(15, 2), false),
    ]);
    let n = 10_000usize;
    let ids: Vec<i64> = (0..n as i64).collect();
    let vals: Vec<i128> = (0..n as i128).map(|i| (i + 1) * 100).collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Arc::new(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&ids),
                nulls: None,
            })),
            Arc::new(Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&vals),
                precision: 15,
                scale: 2,
                nulls: None,
            })),
        ],
    )
    .unwrap();
    GooseDb::append_batches(&path, "t", &schema, &[batch]).unwrap();

    let db = GooseDb::open_or_create_local(&path).unwrap();
    let src = db.open_table("t", None).unwrap();
    let (morsels, _) = src.plan_morsels(None, &[], 4096).unwrap();

    // Delete the entire first 4096-row page plus every 7th row in the remaining pages.
    let mut dv = roaring::RoaringTreemap::new();
    for r in 0..4096u64 {
        dv.insert(r);
    }
    for r in 4096..n as u64 {
        if r % 7 == 0 {
            dv.insert(r);
        }
    }
    let dv = Arc::new(dv);
    let mut expected_count = 0u64;
    let mut expected_sum = 0i128;
    for (r, &v) in vals.iter().enumerate() {
        if !dv.contains(r as u64) {
            expected_count += 1;
            expected_sum += v;
        }
    }

    // 1. Row-scan cursor with DV
    let mut live_rows = 0usize;
    let mut row_sum = 0i128;
    for m in &morsels {
        let dm = with_goose_delete_positions(m, Arc::clone(&dv)).unwrap();
        let mut cur = src
            .open_morsel_cursor(&dm, 1024, usize::MAX)
            .unwrap()
            .expect("goose cursor");
        loop {
            match cur.poll_next_batch().unwrap() {
                MorselPoll::Done => break,
                MorselPoll::PendingIo { .. } => panic!("local cursor must not pend"),
                MorselPoll::Batch(b) => {
                    let c = b.compact();
                    live_rows += c.num_rows;
                    for r in 0..c.num_rows {
                        let ScalarValue::Decimal128(v, _, _) = c.columns[1].get_scalar(r) else {
                            unreachable!()
                        };
                        row_sum += v;
                    }
                }
            }
        }
    }
    assert_eq!(live_rows as u64, expected_count);
    assert_eq!(row_sum, expected_sum);

    // 2. Pushed-aggregate cursor (`COUNT(*)`, `SUM(v)`) with DV
    let partial_schema = Arc::new(Schema::new(vec![
        Field::new("cnt", DataType::Int64, false),
        Field::new("sum_cnt", DataType::Int64, false),
        Field::new("sum_lo", DataType::Decimal(38, 2), false),
        Field::new("sum_hi", DataType::Decimal(38, 0), false),
    ]));
    let aggs = [
        ScanAggSpec {
            op: ScanAggOp::CountStar,
            state_kind: ScanAggStateKind::CountI64,
        },
        ScanAggSpec {
            op: ScanAggOp::SumCol { output_slot: 1 },
            state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 2 },
        },
    ];
    let mut agg_cnt = 0i64;
    let mut agg_sum = 0i128;
    for m in &morsels {
        let dm = with_goose_delete_positions(m, Arc::clone(&dv))
            .unwrap()
            .with_pushed_aggregates(&aggs, Arc::clone(&partial_schema))
            .expect("pushed agg morsel");
        let mut cur = src
            .open_morsel_cursor(&dm, 1024, usize::MAX)
            .unwrap()
            .expect("goose cursor");
        loop {
            match cur.poll_next_batch().unwrap() {
                MorselPoll::Done => break,
                MorselPoll::PendingIo { .. } => panic!("local cursor must not pend"),
                MorselPoll::Batch(b) => {
                    let c = b.compact();
                    for r in 0..c.num_rows {
                        let ScalarValue::Int64(k) = c.columns[0].get_scalar(r) else {
                            unreachable!()
                        };
                        let ScalarValue::Decimal128(lo, _, _) = c.columns[2].get_scalar(r) else {
                            unreachable!()
                        };
                        let ScalarValue::Decimal128(hi, _, _) = c.columns[3].get_scalar(r) else {
                            unreachable!()
                        };
                        agg_cnt += k;
                        agg_sum += hi * WIDE_DECIMAL_RADIX + lo;
                    }
                }
            }
        }
    }
    assert_eq!(agg_cnt as u64, expected_count);
    assert_eq!(agg_sum, expected_sum);
}

fn drain(cur: &mut Box<dyn MorselBatchCursor>) -> Vec<RowVector> {
    let mut out = Vec::new();
    loop {
        match cur.poll_next_batch().unwrap() {
            MorselPoll::Done => return out,
            MorselPoll::PendingIo { .. } => panic!("local cursor must not pend"),
            MorselPoll::Batch(b) => out.push(b.compact()),
        }
    }
}

fn decimal_at(v: &Vector, r: usize) -> i128 {
    let ScalarValue::Decimal128(x, _, _) = v.get_scalar(r) else {
        unreachable!()
    };
    x
}

#[test]
fn filter_column_feeding_projection_or_pushed_aggregate_is_read_once() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("q06.goose");
    let schema = Schema::new(vec![
        Field::new("price", DataType::Decimal(15, 2), false),
        Field::new("discount", DataType::Decimal(15, 2), true),
    ]);
    let n = 3 * 4096 + 700;
    let prices: Vec<i128> = (0..n as i128).map(|i| 90_000 + (i * 37) % 10_000).collect();
    let discounts: Vec<i128> = (0..n as i128).map(|i| i % 11).collect();
    let valid: Vec<bool> = (0..n).map(|i| i % 13 != 4).collect();
    let decimal = |values: &[i128], nulls| {
        Arc::new(Vector::Flat(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(values),
            precision: 15,
            scale: 2,
            nulls,
        }))
    };
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            decimal(&prices, None),
            decimal(&discounts, Some(goose_vector::Bitmap::from_bools(&valid))),
        ],
    )
    .unwrap();
    GooseDb::append_batches(&path, "t", &schema, &[batch]).unwrap();
    let db = GooseDb::open_or_create_local(&path).unwrap();

    // `discount BETWEEN 0.05 AND 0.07` keeps part of every page, so no page is certified.
    let filter = goose_ir::Expr::Between {
        expr: Box::new(goose_ir::col("discount")),
        negated: false,
        low: Box::new(goose_ir::Expr::Literal(ScalarValue::Decimal128(5, 15, 2))),
        high: Box::new(goose_ir::Expr::Literal(ScalarValue::Decimal128(7, 15, 2))),
    };
    let kept: Vec<usize> = (0..n)
        .filter(|&i| valid[i] && (5..=7).contains(&discounts[i]))
        .collect();
    let wide = |scale| {
        [
            Field::new("cnt", DataType::Int64, false),
            Field::new("lo", DataType::Decimal(38, scale), false),
            Field::new("hi", DataType::Decimal(38, 0), false),
        ]
    };
    let run_agg = |projection: &[usize], aggs: &[ScanAggSpec], scales: &[i8]| {
        let src = db.open_table("t", None).unwrap();
        let (morsels, _) = src
            .plan_morsels(Some(projection), std::slice::from_ref(&filter), 4096)
            .unwrap();
        let partial = Arc::new(Schema::new(
            scales.iter().flat_map(|&s| wide(s)).collect::<Vec<_>>(),
        ));
        let mut sums = vec![0i128; aggs.len()];
        for m in &morsels {
            let pm = m
                .with_pushed_aggregates(aggs, Arc::clone(&partial))
                .expect("pushed aggregate morsel");
            let mut cur = src
                .open_morsel_cursor(&pm, 1024, usize::MAX)
                .unwrap()
                .unwrap();
            for b in drain(&mut cur) {
                for (agg_i, sum) in sums.iter_mut().enumerate() {
                    let lo = decimal_at(&b.columns[agg_i * 3 + 1], 0);
                    let hi = decimal_at(&b.columns[agg_i * 3 + 2], 0);
                    *sum += hi * WIDE_DECIMAL_RADIX + lo;
                }
            }
        }
        (sums, src.scan_metrics().bytes_read)
    };

    // `SUM(price * discount)` and `SUM(discount)` reuse the pages the filter stage read.
    let (sums, agg_bytes) = run_agg(
        &[0, 1],
        &[
            ScanAggSpec {
                op: ScanAggOp::SumAdjustedProduct {
                    left_slot: 0,
                    right_slot: 1,
                    right_adj: None,
                },
                state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 4 },
            },
            ScanAggSpec {
                op: ScanAggOp::SumCol { output_slot: 1 },
                state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 2 },
            },
        ],
        &[4, 2],
    );
    let product: i128 = kept.iter().map(|&i| prices[i] * discounts[i]).sum();
    let discount_sum: i128 = kept.iter().map(|&i| discounts[i]).sum();
    assert_eq!(sums, [product, discount_sum]);

    // The same scan with `discount` as a pure filter column reads its pages exactly once.
    let (price_sum, filter_only_bytes) = run_agg(
        &[0],
        &[ScanAggSpec {
            op: ScanAggOp::SumCol { output_slot: 0 },
            state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 2 },
        }],
        &[2],
    );
    assert_eq!(price_sum, [kept.iter().map(|&i| prices[i]).sum::<i128>()]);
    assert_eq!(agg_bytes, filter_only_bytes);

    // A projected filter column keeps the filter-stage selection and decodes each page once.
    let src = db.open_table("t", None).unwrap();
    let (morsels, _) = src
        .plan_morsels(Some(&[0, 1]), std::slice::from_ref(&filter), 4096)
        .unwrap();
    let mut rows = Vec::new();
    for m in &morsels {
        let mut cur = src
            .open_morsel_cursor(m, 1024, usize::MAX)
            .unwrap()
            .unwrap();
        for b in drain(&mut cur) {
            for r in 0..b.num_rows {
                rows.push((decimal_at(&b.columns[0], r), decimal_at(&b.columns[1], r)));
            }
        }
    }
    let expected: Vec<(i128, i128)> = kept.iter().map(|&i| (prices[i], discounts[i])).collect();
    assert_eq!(rows, expected);
    assert_eq!(src.scan_metrics().bytes_read, filter_only_bytes);
}
