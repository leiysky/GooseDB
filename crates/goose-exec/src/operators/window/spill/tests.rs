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

use goose_ir::WindowFrame;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::IoError;

use super::*;

#[test]
fn spill_gathers_mixed_and_uniform_strings_without_retaining_unselected_values() {
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
    let long = ScalarValue::Utf8("a moderately long partition key".into());
    let short = ScalarValue::Utf8("a".into());
    let same_prefix = ScalarValue::Utf8("a moderately long DIFFerent key".into());
    let null = ScalarValue::Null(DataType::Utf8);
    let values = [
        long.clone(),
        short.clone(),
        same_prefix.clone(),
        null.clone(),
        long.clone(),
        ScalarValue::Utf8("unused".repeat(65536)),
    ];
    let source = RowVector::new(
        schema,
        vec![Arc::new(
            Vector::from_scalars(&DataType::Utf8, &values).unwrap(),
        )],
    )
    .unwrap();
    for (ids, expected, constant) in [
        (
            vec![4, 0, 4],
            vec![long.clone(), long.clone(), long.clone()],
            true,
        ),
        (vec![3, 3], vec![null.clone(), null.clone()], true),
        (
            vec![3, 1, 2, 0],
            vec![null, short, same_prefix, long],
            false,
        ),
    ] {
        let output = materialize_rows(&source, &ids).unwrap();
        assert_eq!(
            matches!(output.column(0).as_ref(), Vector::Constant(_)),
            constant
        );
        assert_eq!(
            (0..output.num_rows)
                .map(|i| output.column(0).get_scalar(i))
                .collect::<Vec<_>>(),
            expected
        );
        assert!(output.approx_memory_bytes() < source.approx_memory_bytes() / 8);
    }
}

fn batches() -> (Arc<Schema>, Vec<RowVector>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("grp", DataType::Int64, false),
        Field::new("ord", DataType::Float64, true),
        Field::new("delta", DataType::Int64, false),
        Field::new("wide", DataType::Decimal(38, 0), false),
        Field::new("keep", DataType::Boolean, false),
    ]));
    let batches = (0..32)
        .map(|chunk| {
            let columns = (0..schema.len())
                .map(|i| {
                    let values: Vec<_> = (0..96)
                        .map(|n| {
                            let id = i64::from(chunk * 96 + n);
                            match i {
                                0 => ScalarValue::Int64(id),
                                1 => ScalarValue::Int64(if id < 2700 { 0 } else { id % 4 + 1 }),
                                2 => match (id / 17 % 33, id % 2) {
                                    (0, _) => ScalarValue::Null(DataType::Float64),
                                    (1, _) => ScalarValue::Float64(f64::NAN),
                                    (2, 0) => ScalarValue::Float64(-0.0),
                                    (2, _) => ScalarValue::Float64(0.0),
                                    (n, _) => ScalarValue::Float64(n as f64),
                                },
                                3 => ScalarValue::Int64(id % 7),
                                4 => {
                                    let magnitude = 10i128.pow(37);
                                    ScalarValue::Decimal128(
                                        if id % 2 == 0 { magnitude } else { -magnitude },
                                        38,
                                        0,
                                    )
                                }
                                _ => ScalarValue::Boolean(id % 4 != 0),
                            }
                        })
                        .collect();
                    Arc::new(Vector::from_scalars(&schema.fields[i].data_type, &values).unwrap())
                })
                .collect();
            RowVector::new(schema.clone(), columns).unwrap()
        })
        .collect();
    (schema, batches)
}

fn window(
    func: WindowFunc,
    args: Vec<Expr>,
    frame: Option<WindowFrame>,
    filter: Option<Expr>,
    kind: DataType,
) -> WindowExpr {
    WindowExpr {
        func,
        args,
        partition_by: vec![col("grp")],
        order_by: vec![SortExpr::new(col("ord"), true, true)],
        frame,
        filter: filter.map(Box::new),
        output_name: format!("{func:?}"),
        data_type: kind,
    }
}

fn rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| (0..batch.num_rows).map(|row| batch.get_row(row)))
        .collect();
    rows.sort_unstable_by(|a, b| a[0].cmp(&b[0]));
    rows
}

#[test]
fn compact_rank_restores_each_input_row_across_batches_and_null_peers() {
    let (input, batches) = batches();
    let mut exprs = [
        WindowFunc::RowNumber,
        WindowFunc::Rank,
        WindowFunc::DenseRank,
    ]
    .map(|func| window(func, vec![], None, None, DataType::Int64));
    for expr in &mut exprs {
        expr.order_by = vec![SortExpr::new(col("ord"), false, false)];
    }
    let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
    let config = ExecutionConfig::default();
    let pool = MemoryPool::new(512 * 1024);
    let stage = WindowStage {
        input_schema: input.clone(),
        exprs: &exprs,
        limit: None,
        schema: schema.clone(),
        config: &config,
        pool: Some(pool.clone()),
        runtime: None,
        metrics: OperatorMetrics::new_arc(),
        post_filter: None,
        cancelled: None,
        parent_cancelled: None,
        check_cancelled: &|| Ok(()),
    };
    let expected = execute_batches(&batches, &input, &exprs, None, &schema, &config).unwrap();
    assert!(stage.compact_ranking());
    let mut charge = stage.charge();
    let actual = stage.rank_in_place(&batches, &mut charge, 4).unwrap();
    assert_eq!(rows(&actual), rows(&expected));
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    drop(actual);
    drop(charge);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn parallel_spill_partitions_preserve_peer_input_order() {
    let (input, chunks) = batches();
    let batch = RowVector::concat(input.clone(), &chunks).unwrap();
    let exprs = [window(
        WindowFunc::RowNumber,
        vec![],
        None,
        None,
        DataType::Int64,
    )];
    let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
    let config = ExecutionConfig {
        batch_size: batch.num_rows,
        num_drivers: 4,
        ..Default::default()
    };
    let expected = execute_batches(&chunks, &input, &exprs, None, &schema, &config).unwrap();
    let pool = MemoryPool::new(16 << 20);
    let _workers = MorselThreadPool::enter_worker(Some(Arc::new(MorselThreadPool::new(4))));
    let entries = Mutex::new(0);
    let ready = parking_lot::Condvar::new();
    // Hold the first partition writer until another driver enters a different writer.
    let check = || {
        if crate::pool::current_pipeline_driver().is_some() {
            let mut entries = entries.lock();
            *entries += 1;
            if *entries == 1 {
                ready.wait_for(&mut entries, std::time::Duration::from_secs(5));
                assert!(*entries > 1, "partition writers must overlap");
            } else if *entries == 2 {
                ready.notify_one();
            }
        }
        Ok(())
    };
    let stage = WindowStage {
        input_schema: input,
        exprs: &exprs,
        limit: None,
        schema,
        config: &config,
        pool: Some(pool.clone()),
        runtime: Some(Arc::new(goose_io::DiskSpillRuntime::new(
            std::env::temp_dir(),
        ))),
        metrics: OperatorMetrics::new_arc(),
        post_filter: None,
        cancelled: None,
        parent_cancelled: None,
        check_cancelled: &check,
    };
    let mut writers = WindowPartitionWriters::new(&stage);
    writers.ingest(batch, &exprs[0].partition_by, 0).unwrap();
    assert!(*entries.lock() >= 2);
    let (parts, mixed) = writers.finish().unwrap();
    assert!(mixed && parts.len() > 1);
    let actual = stage
        .evaluate_partitions(parts, 1)
        .unwrap()
        .into_batches()
        .unwrap();
    assert_eq!(rows(&actual), rows(&expected));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn window_partition_splits_decoded_batch_under_shared_pool_pressure() {
    let schema = Arc::new(Schema::new(vec![Field::new("grp", DataType::Int64, false)]));
    let count = 1024i64;
    let values: Vec<_> = (0..count).map(ScalarValue::Int64).collect();
    let batch = RowVector::new(
        schema.clone(),
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int64, &values).unwrap(),
        )],
    )
    .unwrap();
    let pool = MemoryPool::new(64 * 1024);
    let mut competing = MemoryReservation::new(Some(pool.clone()), "CompetingOperator");
    competing.try_grow(52 * 1024).unwrap();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
    let stage = WindowStage {
        input_schema: schema.clone(),
        exprs: &[],
        limit: None,
        schema,
        config: &ExecutionConfig::default(),
        pool: Some(pool.clone()),
        runtime: Some(runtime.clone()),
        metrics: OperatorMetrics::new_arc(),
        post_filter: None,
        cancelled: None,
        parent_cancelled: None,
        check_cancelled: &|| Ok(()),
    };
    assert!(batch.approx_memory_bytes() < stage.available());
    assert!(batch.approx_memory_bytes() * 2 + count as usize * 16 > stage.available());
    let mut writers = WindowPartitionWriters::new(&stage);
    writers.ingest(batch, &[col("grp")], 0).unwrap();
    let (runs, mixed_hashes) = writers.finish().unwrap();
    assert!(mixed_hashes);
    assert!(runs.iter().any(|run| run.reader.num_batches() > 1));
    let mut observed = Vec::new();
    for run in runs {
        for index in 0..run.reader.num_batches() {
            let batch = run.reader.read_batch(index).unwrap();
            observed.extend((0..batch.num_rows).map(|row| batch.column(0).get_scalar(row)));
        }
    }
    observed.sort_unstable();
    assert_eq!(observed, values);
    assert_eq!(pool.reserved_bytes(), competing.bytes());
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    drop(competing);
    assert_eq!(pool.reserved_bytes(), 0);
    drop(stage);
    drop(runtime);
    std::fs::remove_dir(dir).unwrap();
}

#[test]
fn spilled_window_rechunks_an_oversized_upstream_batch() {
    let input = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("ord", DataType::Int64, false),
    ]));
    let count = 32_768;
    let orders: Vec<_> = (0..count as i64).rev().map(ScalarValue::Int64).collect();
    let source = RowVector::new(
        input.clone(),
        vec![
            Arc::new(Vector::new_constant(ScalarValue::Int64(0), count)),
            Arc::new(Vector::from_scalars(&DataType::Int64, &orders).unwrap()),
        ],
    )
    .unwrap();
    let pool = MemoryPool::new(192 * 1024);
    assert!(source.approx_memory_bytes() > pool.limit_bytes());
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
    let metrics = OperatorMetrics::new_arc();
    let exprs = [window(
        WindowFunc::RowNumber,
        vec![],
        None,
        None,
        DataType::Int64,
    )];
    let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
    let config = ExecutionConfig {
        batch_size: 8192,
        ..Default::default()
    };
    let output = execute_stream(
        BatchStream::from_references(vec![source]),
        input,
        &exprs,
        None,
        schema,
        &config,
        Some(pool.clone()),
        Some(runtime.clone()),
        metrics.clone(),
        None,
        None,
        &|| Ok(()),
    )
    .unwrap();
    let mut seen = 0;
    while let Some(batch) = output.next_batch().unwrap() {
        for row in 0..batch.num_rows {
            assert_eq!(batch.column(1).get_scalar(row), ScalarValue::Int64(seen));
            seen += 1;
            assert_eq!(batch.column(2).get_scalar(row), ScalarValue::Int64(seen));
        }
    }
    assert_eq!(seen, count as i64);
    assert!(metrics.snapshot().spill_files > 0);
    drop(output);
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    drop(runtime);
    std::fs::remove_dir(dir).unwrap();
}

#[test]
fn spilled_window_reports_an_unrepresentable_row_as_memory_limit_exceeded() {
    let input = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Utf8,
        false,
    )]));
    let pool = MemoryPool::new(192 * 1024);
    let value = ScalarValue::Utf8("x".repeat(pool.limit_bytes() + 1));
    let source = RowVector::new(
        input.clone(),
        vec![Arc::new(Vector::new_constant(value, 1))],
    )
    .unwrap();
    let mut rank = window(WindowFunc::RowNumber, vec![], None, None, DataType::Int64);
    rank.partition_by.clear();
    rank.order_by.clear();
    let exprs = [rank];
    let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
    let result = execute_stream(
        BatchStream::from_references(vec![source]),
        input,
        &exprs,
        None,
        schema,
        &ExecutionConfig::default(),
        Some(pool.clone()),
        Some(runtime.clone()),
        OperatorMetrics::new_arc(),
        None,
        None,
        &|| Ok(()),
    );
    assert_eq!(result.err().unwrap().code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(pool.reserved_bytes(), 0);
    drop(runtime);
    std::fs::remove_dir(dir).unwrap();
}

#[test]
fn spilled_window_flushes_expanding_offset_output_and_retries_current_row() {
    let input = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let count = 289;
    let values: Vec<_> = (0..count as i64).map(ScalarValue::Int64).collect();
    let source = RowVector::new(
        input.clone(),
        vec![Arc::new(
            Vector::from_scalars(&DataType::Int64, &values).unwrap(),
        )],
    )
    .unwrap();
    let fallback = ScalarValue::Utf8("z".repeat(8192));
    let mut lead = window(
        WindowFunc::Lead,
        vec![lit("v"), lit(1_000i64), Expr::Literal(fallback.clone())],
        None,
        None,
        DataType::Utf8,
    );
    lead.partition_by.clear();
    lead.order_by.clear();
    let mut rank = window(WindowFunc::RowNumber, vec![], None, None, DataType::Int64);
    rank.partition_by.clear();
    rank.order_by.clear();
    let exprs = [lead, rank];
    let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
    let pool = MemoryPool::new(192 * 1024);
    let mut competing = MemoryReservation::new(Some(pool.clone()), "CompetingOperator");
    competing.try_grow(72 * 1024).unwrap();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
    let metrics = OperatorMetrics::new_arc();
    let config = ExecutionConfig {
        batch_size: 256,
        ..Default::default()
    };
    let output = execute_stream(
        BatchStream::from_references(vec![source]),
        input,
        &exprs,
        None,
        schema,
        &config,
        Some(pool.clone()),
        Some(runtime.clone()),
        metrics.clone(),
        None,
        None,
        &|| Ok(()),
    )
    .unwrap();
    let mut seen = 0;
    while let Some(batch) = output.next_batch().unwrap() {
        assert!(batch.num_rows <= 2);
        for row in 0..batch.num_rows {
            assert_eq!(batch.column(0).get_scalar(row), ScalarValue::Int64(seen));
            assert_eq!(batch.column(1).get_scalar(row), fallback);
            seen += 1;
            assert_eq!(batch.column(2).get_scalar(row), ScalarValue::Int64(seen));
        }
    }
    assert_eq!(seen, count as i64);
    assert!(metrics.snapshot().spill_files > 0);
    drop(output);
    assert_eq!(pool.reserved_bytes(), competing.bytes());
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    drop(competing);
    assert_eq!(pool.reserved_bytes(), 0);
    drop(runtime);
    std::fs::remove_dir(dir).unwrap();
}

#[test]
fn spilled_skewed_window_matches_in_memory_frames_and_dynamic_offset() {
    let (input, source) = batches();
    let exprs = [
        window(WindowFunc::Rank, vec![], None, None, DataType::Int64),
        window(WindowFunc::DenseRank, vec![], None, None, DataType::Int64),
        window(
            WindowFunc::Count,
            vec![],
            None,
            Some(col("keep")),
            DataType::Int64,
        ),
        window(
            WindowFunc::Sum,
            vec![col("id")],
            Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start: Bound::Preceding(11),
                end: Bound::Following(9),
            }),
            Some(col("keep")),
            DataType::Int64,
        ),
        window(
            WindowFunc::Avg,
            vec![col("wide")],
            Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start: Bound::UnboundedPreceding,
                end: Bound::UnboundedFollowing,
            }),
            None,
            DataType::Float64,
        ),
        window(
            WindowFunc::Lead,
            vec![col("id"), col("delta"), lit(-1i64)],
            None,
            None,
            DataType::Int64,
        ),
        window(
            WindowFunc::Min,
            vec![col("ord")],
            Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start: Bound::CurrentRow,
                end: Bound::UnboundedFollowing,
            }),
            Some(col("keep")),
            DataType::Float64,
        ),
    ];
    let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
    let config = ExecutionConfig {
        batch_size: 96,
        num_drivers: 1,
        ..Default::default()
    };
    let expected = execute_batches(&source, &input, &exprs, None, &schema, &config).unwrap();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
    let pool = MemoryPool::new(192 * 1024);
    let metrics = OperatorMetrics::new_arc();
    let output = execute_stream(
        BatchStream::from_references(source.clone()),
        input.clone(),
        &exprs,
        None,
        schema.clone(),
        &config,
        Some(pool.clone()),
        Some(runtime.clone()),
        metrics.clone(),
        None,
        None,
        &|| Ok(()),
    )
    .unwrap();
    let mut actual = Vec::new();
    while let Some(batch) = output.next_batch().unwrap() {
        actual.push(batch);
    }
    assert_eq!(rows(&actual), rows(&expected));
    assert!(metrics.snapshot().spill_files > 0);
    drop(output);
    assert_eq!(pool.reserved_bytes(), 0);
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    let check_no_spill = execute_stream(
        BatchStream::from_references(source),
        input,
        &exprs,
        None,
        schema,
        &config,
        Some(pool.clone()),
        None,
        OperatorMetrics::new_arc(),
        None,
        None,
        &|| Ok(()),
    );
    assert_eq!(
        check_no_spill.err().unwrap().code,
        ErrorCode::MemoryLimitExceeded
    );
    assert_eq!(pool.reserved_bytes(), 0);
    drop(runtime);
    assert!(std::fs::read_dir(&dir).is_ok_and(|mut dir| dir.next().is_none()));
    std::fs::remove_dir(dir).unwrap();
}

#[test]
fn spilled_window_preserves_rank_peer_prefix_and_fallible_frame_inputs() {
    let (input, source) = batches();
    let mut ranking = [
        window(WindowFunc::Rank, vec![], None, None, DataType::Int64),
        window(WindowFunc::Count, vec![], None, None, DataType::Int64),
    ];
    for expr in &mut ranking {
        expr.partition_by.clear();
    }
    let config = ExecutionConfig {
        batch_size: 96,
        num_drivers: 1,
        ..Default::default()
    };
    let pool = MemoryPool::new(96 * 1024);
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
    let execute = |exprs: &[WindowExpr], limit| {
        let schema = Arc::new(WindowExpr::stage_schema(exprs, limit, &input).unwrap());
        execute_stream(
            BatchStream::from_references(source.clone()),
            input.clone(),
            exprs,
            limit,
            schema,
            &config,
            Some(pool.clone()),
            Some(runtime.clone()),
            OperatorMetrics::new_arc(),
            None,
            None,
            &|| Ok(()),
        )
    };
    let limit = Some(2);
    let schema = WindowExpr::stage_schema(&ranking, limit, &input).unwrap();
    let expected = execute_batches(&source, &input, &ranking, limit, &schema, &config).unwrap();
    let actual = execute(&ranking, limit).unwrap().into_batches().unwrap();
    assert_eq!(rows(&actual), rows(&expected));
    assert_eq!(pool.reserved_bytes(), 0);

    for (first, limit) in [
        (WindowFunc::RowNumber, None),
        (WindowFunc::Rank, None),
        (WindowFunc::DenseRank, Some(3)),
    ] {
        let mut expressions = vec![window(first, vec![], None, None, DataType::Int64)];
        if first == WindowFunc::Rank {
            expressions.push(window(
                WindowFunc::DenseRank,
                vec![],
                None,
                None,
                DataType::Int64,
            ));
        }
        for expr in &mut expressions {
            expr.partition_by.clear();
        }
        let schema = WindowExpr::stage_schema(&expressions, limit, &input).unwrap();
        let expected =
            execute_batches(&source, &input, &expressions, limit, &schema, &config).unwrap();
        let actual = execute(&expressions, limit)
            .unwrap()
            .into_batches()
            .unwrap();
        assert_eq!(rows(&actual), rows(&expected));
        assert_eq!(pool.reserved_bytes(), 0);
    }
    let mut aggregate = window(
        WindowFunc::Sum,
        vec![Expr::BinaryExpr {
            left: Box::new(lit(1i64)),
            op: goose_ir::BinaryOp::IntDiv,
            right: Box::new(goose_ir::col_typed(None, "id", DataType::Int64)),
            data_type: DataType::Int64,
        }],
        Some(WindowFrame {
            units: WindowFrameUnits::Rows,
            start: Bound::Following(1),
            end: Bound::Following(1),
        }),
        None,
        DataType::Int64,
    );
    aggregate.partition_by.clear();
    aggregate.order_by = vec![SortExpr::new(col("id"), true, false)];
    let error = execute(&[aggregate.clone()], None).err().unwrap();
    assert_eq!(error.code, ErrorCode::DivisionByZero);
    assert_eq!(pool.reserved_bytes(), 0);
    aggregate.filter = Some(Box::new(col("keep")));
    let result = execute(&[aggregate], None).unwrap().into_batches().unwrap();
    assert_eq!(
        result.iter().map(RowVector::active_rows).sum::<usize>(),
        3072
    );
    assert_eq!(pool.reserved_bytes(), 0);
    drop(runtime);
    assert!(std::fs::read_dir(&dir).is_ok_and(|mut dir| dir.next().is_none()));
    std::fs::remove_dir(dir).unwrap();
}

// Ensure the operator does not require filesystem capabilities beyond the
// abstract spill runtime when there is no input.
struct EmptyRuntime;

impl SpillRuntime for EmptyRuntime {
    fn create_spill_file(&self, _: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
        panic!("empty input cannot spill")
    }

    fn bytes_spilled(&self) -> u64 {
        0
    }

    fn files_created(&self) -> u64 {
        0
    }
}

#[test]
fn empty_window_does_not_open_a_spill_file() {
    let output = execute_stream(
        BatchStream::default(),
        Arc::new(Schema::empty()),
        &[],
        None,
        Arc::new(Schema::empty()),
        &ExecutionConfig::default(),
        Some(MemoryPool::new(0)),
        Some(Arc::new(EmptyRuntime)),
        OperatorMetrics::new_arc(),
        None,
        None,
        &|| Ok(()),
    )
    .unwrap();
    assert!(output.next_batch().unwrap().is_none());
}

#[test]
fn shared_dictionary_input_batches_deduplicate_label_slab_charge() {
    let label_count = 4_096usize;
    let labels = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &(0..label_count)
                .map(|i| {
                    ScalarValue::Utf8(format!(
                        "shared_dictionary_product_label_payload_{i:06}_padding_0123456789"
                    ))
                })
                .collect::<Vec<_>>(),
        )
        .unwrap(),
    );
    let input_schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
        Field::new("metric", DataType::Int64, false),
    ]));
    let num_batches = 32usize;
    let rows_per_batch = 64usize;
    let pool = MemoryPool::new(2 << 20);
    let mut upstream = SpillableBatchBuffer::new(
        Some(pool.clone()),
        None,
        OperatorMetrics::new_arc(),
        "RollupOutput",
    );
    let mut source = Vec::with_capacity(num_batches);
    let mut naive_sum = 0usize;
    for b in 0..num_batches {
        let grps: Vec<_> = (0..rows_per_batch)
            .map(|r| ScalarValue::Int64(((b * rows_per_batch + r) % 4) as i64))
            .collect();
        let indices: Vec<u32> = (0..rows_per_batch)
            .map(|r| ((b * rows_per_batch + r) % label_count) as u32)
            .collect();
        let metrics: Vec<_> = (0..rows_per_batch)
            .map(|r| ScalarValue::Int64((b * rows_per_batch + r) as i64))
            .collect();
        let batch = RowVector::new(
            Arc::clone(&input_schema),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &grps).unwrap()),
                Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                    indices: goose_vector::AlignedBuffer::from_slice(&indices),
                    values: Arc::clone(&labels),
                    nulls: None,
                })),
                Arc::new(Vector::from_scalars(&DataType::Int64, &metrics).unwrap()),
            ],
        )
        .unwrap();
        naive_sum += batch.approx_memory_bytes();
        upstream.push(batch.clone()).unwrap();
        source.push(batch);
    }
    // Without shared-slab deduplication, 32 batches x ~320 KiB labels exceeds 8 MiB
    // and would spuriously trigger spilling inside a 2 MiB pool.
    assert!(naive_sum > pool.limit_bytes() * 4);
    let stream = upstream.finish().unwrap();
    let exprs = vec![WindowExpr {
        func: WindowFunc::Rank,
        args: vec![],
        partition_by: vec![col("grp")],
        order_by: vec![SortExpr::new(col("metric"), false, false)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        output_name: "rk".into(),
    }];
    let limit = Some(10);
    let out_schema = Arc::new(WindowExpr::stage_schema(&exprs, limit, &input_schema).unwrap());
    let config = ExecutionConfig::default().with_num_drivers(2);
    let actual = execute_stream(
        stream,
        Arc::clone(&input_schema),
        &exprs,
        limit,
        Arc::clone(&out_schema),
        &config,
        Some(pool.clone()),
        Some(Arc::new(EmptyRuntime)),
        OperatorMetrics::new_arc(),
        None,
        None,
        &|| Ok(()),
    )
    .unwrap()
    .into_batches()
    .unwrap();
    let expected =
        execute_batches(&source, &input_schema, &exprs, limit, &out_schema, &config).unwrap();
    let mut actual_rows: Vec<_> = actual
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
        .collect();
    let mut expected_rows: Vec<_> = expected
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
        .collect();
    actual_rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    expected_rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    assert_eq!(actual_rows, expected_rows);
    assert!(
        pool.peak_bytes() < pool.limit_bytes(),
        "peak={} limit={}",
        pool.peak_bytes(),
        pool.limit_bytes()
    );
    drop(actual);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn dropping_first_batch_or_compacting_prefix_keeps_shared_slab_charged() {
    let label_count = 4_096usize;
    let labels = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &(0..label_count)
                .map(|i| {
                    ScalarValue::Utf8(format!(
                        "shared_slab_survivor_payload_{i:06}_padding_0123456789abcdef"
                    ))
                })
                .collect::<Vec<_>>(),
        )
        .unwrap(),
    );
    let mut slab_bytes = 0usize;
    labels.visit_allocations(&mut |_, bytes| slab_bytes += bytes);
    assert!(slab_bytes > 200 * 1024);

    let input_schema = Arc::new(Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
        Field::new("metric", DataType::Int64, false),
    ]));
    let mk_batch = |metric_base: i64| {
        let rows = 64usize;
        let grps = vec![ScalarValue::Int64(0); rows];
        let indices: Vec<u32> = (0..rows).map(|r| (r % label_count) as u32).collect();
        let metrics: Vec<_> = (0..rows)
            .map(|r| ScalarValue::Int64(metric_base + r as i64))
            .collect();
        RowVector::new(
            Arc::clone(&input_schema),
            vec![
                Arc::new(Vector::from_scalars(&DataType::Int64, &grps).unwrap()),
                Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                    indices: goose_vector::AlignedBuffer::from_slice(&indices),
                    values: Arc::clone(&labels),
                    nulls: None,
                })),
                Arc::new(Vector::from_scalars(&DataType::Int64, &metrics).unwrap()),
            ],
        )
        .unwrap()
    };

    // 1. Dropping earlier batches and their reservations while later batches still hold the shared
    //    `Arc` slab must keep `pool.reserved_bytes() >= slab_bytes` until the very last surviving
    //    owner drops.
    let pool = MemoryPool::new(4 << 20);
    let mut batches = vec![mk_batch(0), mk_batch(1_000), mk_batch(2_000)];
    let mut charges: Vec<MemoryReservation> = batches
        .iter()
        .map(|b| charge_batch(b, Some(pool.clone()), "WindowExec", None).unwrap())
        .collect();
    let charged_all = pool.reserved_bytes();
    assert!(charged_all >= slab_bytes);
    assert!(charged_all < slab_bytes * 2);
    assert_eq!(Arc::strong_count(&labels), 4); // test local + 3 batches

    batches.remove(0);
    charges.remove(0);
    assert_eq!(Arc::strong_count(&labels), 3);
    assert!(
        pool.reserved_bytes() >= slab_bytes,
        "dropping batch 0 must not release shared slab held by surviving batches: reserved={} slab={}",
        pool.reserved_bytes(),
        slab_bytes
    );

    batches.remove(0);
    charges.remove(0);
    assert_eq!(Arc::strong_count(&labels), 2);
    assert!(
        pool.reserved_bytes() >= slab_bytes,
        "dropping batch 1 must not release shared slab held by final surviving batch: reserved={} slab={}",
        pool.reserved_bytes(),
        slab_bytes
    );

    // 2. Running `compact_prefix` on both a single batch (where `take` may retain `labels`) and
    //    multiple batches (where `RowVector::concat` materializes the surviving rows into fresh
    //    flat strings and releases `labels`): whenever any surviving batch still holds `labels`
    //    (`strong_count > 1`), both `pool.reserved_bytes()` and `buffered_bytes` must stay >=
    //    `slab_bytes`; when all references are released (`strong_count == 1`), reservation tracks
    //    the materialized survivors accurately.
    let exprs = vec![WindowExpr {
        func: WindowFunc::Rank,
        args: vec![],
        partition_by: vec![col("grp")],
        order_by: vec![SortExpr::new(col("metric"), false, false)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        output_name: "rk".into(),
    }];
    let out_schema = Arc::new(WindowExpr::stage_schema(&exprs, Some(4), &input_schema).unwrap());
    let config = ExecutionConfig::default().with_num_drivers(2);
    let check = || Ok(());
    let stage = WindowStage {
        input_schema: Arc::clone(&input_schema),
        exprs: &exprs,
        limit: Some(4),
        schema: out_schema,
        config: &config,
        pool: Some(pool.clone()),
        runtime: None,
        metrics: OperatorMetrics::new_arc(),
        post_filter: None,
        cancelled: None,
        parent_cancelled: None,
        check_cancelled: &check,
    };

    let mut single_seen = TableSet::default();
    let mut single_bytes: usize = batches
        .iter()
        .map(|b| batch_unique_bytes(b, &mut single_seen))
        .sum();
    assert!(
        stage
            .compact_prefix(
                &mut batches,
                &mut charges,
                &mut single_seen,
                &mut single_bytes,
                4,
                WindowFunc::Rank,
            )
            .unwrap()
    );
    assert_eq!(batches.iter().map(RowVector::active_rows).sum::<usize>(), 4);
    if Arc::strong_count(&labels) > 1 {
        assert!(
            pool.reserved_bytes() >= slab_bytes && single_bytes >= slab_bytes,
            "retained dictionary slab must remain charged: reserved={} buffered={} slab={}",
            pool.reserved_bytes(),
            single_bytes,
            slab_bytes
        );
    } else {
        assert!(pool.reserved_bytes() >= single_bytes);
    }
    drop(charges);
    drop(batches);
    assert_eq!(Arc::strong_count(&labels), 1);
    assert_eq!(pool.reserved_bytes(), 0);

    let mut multi_batches = vec![mk_batch(1_000), mk_batch(2_000)];
    let mut multi_charges: Vec<_> = multi_batches
        .iter()
        .map(|b| charge_batch(b, Some(pool.clone()), "WindowExec", None).unwrap())
        .collect();
    let mut seen = TableSet::default();
    let mut buffered_bytes: usize = multi_batches
        .iter()
        .map(|b| batch_unique_bytes(b, &mut seen))
        .sum();
    assert!(
        stage
            .compact_prefix(
                &mut multi_batches,
                &mut multi_charges,
                &mut seen,
                &mut buffered_bytes,
                4,
                WindowFunc::Rank,
            )
            .unwrap()
    );
    assert_eq!(
        multi_batches
            .iter()
            .map(RowVector::active_rows)
            .sum::<usize>(),
        4
    );
    if Arc::strong_count(&labels) > 1 {
        assert!(pool.reserved_bytes() >= slab_bytes && buffered_bytes >= slab_bytes);
    } else {
        assert!(pool.reserved_bytes() >= buffered_bytes);
    }
    drop(multi_charges);
    drop(multi_batches);
    assert_eq!(Arc::strong_count(&labels), 1);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn fused_post_filter_matches_exact_rows_and_preserves_metrics_in_memory_and_spill() {
    use goose_ir::BinaryOp;
    use goose_ir::Field;

    let input = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Int64, false),
        Field::new("o", DataType::Int64, false),
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ]));
    let mut exprs = vec![
        window(
            WindowFunc::Max,
            vec![col("a")],
            Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start: Bound::UnboundedPreceding,
                end: Bound::CurrentRow,
            }),
            None,
            DataType::Int64,
        ),
        window(
            WindowFunc::Max,
            vec![col("b")],
            Some(WindowFrame {
                units: WindowFrameUnits::Rows,
                start: Bound::UnboundedPreceding,
                end: Bound::CurrentRow,
            }),
            None,
            DataType::Int64,
        ),
    ];
    exprs[0].output_name = "max_a".to_string();
    exprs[1].output_name = "max_b".to_string();
    for e in &mut exprs {
        e.partition_by = vec![col("p")];
        e.order_by = vec![SortExpr::new(col("o"), false, false)];
    }
    let schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input).unwrap());
    let w0 = schema.field(4).name.clone();
    let w1 = schema.field(5).name.clone();
    let pred = goose_ir::binary(col(&w0), BinaryOp::Gt, col(&w1));

    let mut batches = Vec::new();
    for chunk in 0..4 {
        let mut p = Vec::new();
        let mut o = Vec::new();
        let mut a = Vec::new();
        let mut b = Vec::new();
        for i in 0..256i64 {
            let row = chunk * 256 + i;
            p.push(ScalarValue::Int64(row % 16));
            o.push(ScalarValue::Int64(row));
            // Only every 32nd row has a > b in running max.
            a.push(ScalarValue::Int64(if row % 32 == 0 { row * 2 } else { 1 }));
            b.push(ScalarValue::Int64(row));
        }
        batches.push(
            RowVector::new(
                input.clone(),
                vec![
                    Arc::new(Vector::from_scalars(&DataType::Int64, &p).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int64, &o).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int64, &a).unwrap()),
                    Arc::new(Vector::from_scalars(&DataType::Int64, &b).unwrap()),
                ],
            )
            .unwrap(),
        );
    }

    let config = ExecutionConfig {
        batch_size: 128,
        ..ExecutionConfig::default().with_num_drivers(2)
    };
    let baseline = execute_batches(&batches, &input, &exprs, None, &schema, &config).unwrap();
    let expected_filter = FilterOp {
        predicate: pred.clone(),
        compaction_threshold: 0.5,
        metrics: OperatorMetrics::new_arc(),
    };
    assert!(expected_filter.can_filter_final_groups(&schema));
    let mut expected_batches = Vec::new();
    for b in baseline {
        if let Some(f) = expected_filter.process(b).unwrap() {
            expected_batches.push(f);
        }
    }
    let expected_rows = rows(&expected_batches);
    assert!(!expected_rows.is_empty());
    assert!(expected_rows.len() < 1024);

    // 1. In-memory fused post_filter.
    let win_metrics = OperatorMetrics::new_arc();
    let filter_op = FilterOp {
        predicate: pred.clone(),
        compaction_threshold: 0.5,
        metrics: OperatorMetrics::new_arc(),
    };
    let mut buf = SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "in");
    for b in &batches {
        buf.push(b.clone()).unwrap();
    }
    let out_stream = execute_stream_filtered(
        buf.finish().unwrap(),
        input.clone(),
        &exprs,
        None,
        schema.clone(),
        &config,
        None,
        None,
        win_metrics.clone(),
        Some(&filter_op),
        None,
        None,
        &|| Ok(()),
    )
    .unwrap();
    let mut actual_inmem = Vec::new();
    while let Some(b) = out_stream.next_batch().unwrap() {
        actual_inmem.push(b);
    }
    assert_eq!(rows(&actual_inmem), expected_rows);
    assert_eq!(win_metrics.snapshot().rows_out, 1024);
    assert_eq!(filter_op.metrics.snapshot().rows_in, 1024);
    assert_eq!(
        filter_op.metrics.snapshot().rows_out,
        expected_rows.len() as u64
    );

    // 2. Forced-spill fused post_filter (tight 64 KiB pool).
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
    let pool = MemoryPool::new(64 * 1024);
    let win_metrics_spill = OperatorMetrics::new_arc();
    let filter_op_spill = FilterOp {
        predicate: pred,
        compaction_threshold: 0.5,
        metrics: OperatorMetrics::new_arc(),
    };
    let mut buf = SpillableBatchBuffer::new(
        Some(pool.clone()),
        Some(runtime.clone()),
        OperatorMetrics::new_arc(),
        "in_spill",
    );
    for b in &batches {
        buf.push(b.clone()).unwrap();
    }
    let out_stream = execute_stream_filtered(
        buf.finish().unwrap(),
        input,
        &exprs,
        None,
        schema,
        &config,
        Some(pool.clone()),
        Some(runtime.clone()),
        win_metrics_spill.clone(),
        Some(&filter_op_spill),
        None,
        None,
        &|| Ok(()),
    )
    .unwrap();
    let mut actual_spill = Vec::new();
    while let Some(b) = out_stream.next_batch().unwrap() {
        actual_spill.push(b);
    }
    drop(out_stream);
    assert_eq!(rows(&actual_spill), expected_rows);
    assert_eq!(win_metrics_spill.snapshot().rows_out, 1024);
    assert_eq!(filter_op_spill.metrics.snapshot().rows_in, 1024);
    assert_eq!(
        filter_op_spill.metrics.snapshot().rows_out,
        expected_rows.len() as u64
    );
    assert_eq!(pool.reserved_bytes(), 0);
    drop(runtime);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn bounded_pool_compact_rank_never_silently_drops_input_on_oom() {
    let n = 2_048usize;
    let labels = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &(0..4usize)
                .map(|i| ScalarValue::Utf8(format!("p{i}_{}", "x".repeat(2_000))))
                .collect::<Vec<_>>(),
        )
        .unwrap(),
    );
    let indices: Vec<u32> = (0..n).map(|r| (r % 4) as u32).collect();
    let ord_vals: Vec<ScalarValue> = (0..n).map(|r| ScalarValue::Int64(r as i64)).collect();
    let input_schema = Arc::new(Schema::new(vec![
        Field::new("part", DataType::Utf8, false),
        Field::new("ord", DataType::Int64, false),
    ]));
    let batch = RowVector::new(
        Arc::clone(&input_schema),
        vec![
            Arc::new(Vector::Dictionary(goose_vector::DictionaryVector {
                indices: goose_vector::AlignedBuffer::from_slice(&indices),
                values: Arc::clone(&labels),
                nulls: None,
            })),
            Arc::new(Vector::from_scalars(&DataType::Int64, &ord_vals).unwrap()),
        ],
    )
    .unwrap();
    let exprs = vec![WindowExpr {
        func: WindowFunc::Rank,
        args: vec![],
        partition_by: vec![col("part")],
        order_by: vec![SortExpr {
            expr: col("ord"),
            asc: true,
            nulls_first: false,
        }],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        output_name: "rk".into(),
    }];
    let out_schema = Arc::new(WindowExpr::stage_schema(&exprs, None, &input_schema).unwrap());
    let config = ExecutionConfig::default().with_num_drivers(2);

    let collect_rows = |stream: BatchStream| -> Vec<(String, i64, i64)> {
        let mut out = Vec::new();
        while let Some(b) = stream.next_batch().unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                let ScalarValue::Utf8(p) = b.column(0).get_scalar(r) else {
                    panic!("expected Utf8 part");
                };
                let ScalarValue::Int64(o) = b.column(1).get_scalar(r) else {
                    panic!("expected Int64 ord");
                };
                let ScalarValue::Int64(rk) = b.column(2).get_scalar(r) else {
                    panic!("expected Int64 rk");
                };
                out.push((p, o, rk));
            }
        }
        out.sort();
        out
    };

    // Reference result under unbounded pool.
    let mut ref_buf = SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "ref_in");
    ref_buf.push(batch.clone()).unwrap();
    let ref_stream = execute_stream(
        ref_buf.finish().unwrap(),
        Arc::clone(&input_schema),
        &exprs,
        None,
        Arc::clone(&out_schema),
        &config,
        None,
        None,
        OperatorMetrics::new_arc(),
        None,
        None,
        &|| Ok(()),
    )
    .unwrap();
    let expected = collect_rows(ref_stream);
    assert_eq!(expected.len(), n);

    // Sweep bounded pool budgets (no spill runtime) across the window between
    // `work_bytes` admission and post-`concat_batches` `charge_vector` OOM so that
    // any failure after `drop_input_early` would have cleared `buffered` is exercised.
    // Every budget must either produce exact `expected` rows or return
    // `MemoryLimitExceeded` — NEVER silently return 0 rows.
    let mut saw_oom_or_fallback = false;
    for kib in [128, 256, 320, 352, 368, 384, 400, 416, 448, 512] {
        let pool = MemoryPool::new(kib * 1024);
        let mut buf = SpillableBatchBuffer::new(
            Some(pool.clone()),
            None,
            OperatorMetrics::new_arc(),
            "bounded_in",
        );
        buf.push(batch.clone()).unwrap();
        let res = execute_stream(
            buf.finish().unwrap(),
            Arc::clone(&input_schema),
            &exprs,
            None,
            Arc::clone(&out_schema),
            &config,
            Some(pool.clone()),
            None,
            OperatorMetrics::new_arc(),
            None,
            None,
            &|| Ok(()),
        );
        match res {
            Ok(stream) => {
                let got = collect_rows(stream);
                assert_eq!(
                    got.len(),
                    expected.len(),
                    "bounded-pool ({kib} KiB) compact_rank returned wrong row count"
                );
                assert!(
                    got == expected,
                    "bounded-pool ({kib} KiB) compact_rank returned mismatched rows"
                );
            }
            Err(err) => {
                assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
                saw_oom_or_fallback = true;
            }
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }
    assert!(
        saw_oom_or_fallback,
        "sweep must exercise MemoryLimitExceeded"
    );
}
