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

use std::fs::File;
use std::fs::{self};
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use goose_io::parquet_decoder::filter_column_morsel;
use goose_io::parquet_decoder::gather_payload_column;
use goose_io::parquet_decoder::CachedFilterCol;
use goose_io::parquet_decoder::EarlyPredicate;
use goose_io::pread::PreadFile;
use goose_io::ParquetTableSource;
use goose_io::RuntimeFilter;
use goose_io::TableSource;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_vector::Vector;
use parquet::basic::Encoding;
use parquet::column::page::Page;
use parquet::column::writer::ColumnWriter;
use parquet::file::metadata::ParquetMetaDataWriter;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::properties::WriterVersion;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
use parquet::file::statistics::Statistics;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;

struct Fixture(PathBuf);

impl Fixture {
    fn new(name: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("goose-hardening-{}-{n}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        Self(dir.join(name))
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.0.parent().unwrap());
    }
}

fn writer(path: &Path, schema: &str, props: WriterProperties) -> SerializedFileWriter<File> {
    SerializedFileWriter::new(
        File::create(path).unwrap(),
        Arc::new(parse_message_type(schema).unwrap()),
        Arc::new(props),
    )
    .unwrap()
}

#[test]
fn scan_tail_bisects_only_independently_seekable_pages() {
    use parquet::data_type::Int32Type;
    for indexed in [true, false] {
        let fixture = Fixture::new("tail.parquet");
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_offset_index_disabled(!indexed)
            .set_data_page_row_count_limit(37)
            .set_write_batch_size(37)
            .build();
        let mut file = writer(&fixture.0, "message data { REQUIRED INT32 v; }", props);
        let mut rg = file.next_row_group().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        let expected: Vec<i32> = (0..4033).collect();
        col.typed::<Int32Type>()
            .write_batch(&expected, None, None)
            .unwrap();
        col.close().unwrap();
        rg.close().unwrap();
        file.close().unwrap();
        let table = ParquetTableSource::open("t", vec![fixture.0.clone()]).unwrap();
        let (mut splits, _) = table.plan_morsels(None, &[], 8192).unwrap();
        assert_eq!(splits.len(), 1);
        if indexed {
            let (head, tail) = table.split_scan_tail(&splits[0], 37).unwrap().unwrap();
            // The 2 KiB window fits an indexed page but not one of these ranges.
            // A 19-row callback usually ends inside a 37-row page.
            let mut read = Vec::new();
            for child in [head, tail] {
                table
                    .read_morsel_streaming(&child, 19, 2048, &mut |batch| {
                        assert!(batch.num_rows <= 19);
                        read.extend((0..batch.num_rows).map(|r| batch.column(0).get_scalar(r)));
                        Ok(true)
                    })
                    .unwrap();
            }
            assert_eq!(
                read,
                expected
                    .iter()
                    .copied()
                    .map(ScalarValue::Int32)
                    .collect::<Vec<_>>()
            );
        }
        let mut leaves = Vec::new();
        while let Some(m) = splits.pop() {
            if let Some((a, b)) = table.split_scan_tail(&m, 37).unwrap() {
                assert!(indexed);
                splits.push(b);
                splits.push(a);
            } else {
                leaves.push(m);
            }
        }
        assert_eq!(leaves.len() > 1, indexed);
        let rows: Vec<_> = leaves
            .iter()
            .flat_map(|m| table.read_morsel(m, 19).unwrap())
            .flat_map(|batch| {
                (0..batch.num_rows)
                    .map(|r| batch.column(0).get_scalar(r))
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(
            rows,
            expected
                .into_iter()
                .map(ScalarValue::Int32)
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn nullable_dictionary_keeps_cache_aligned_across_page_transitions() {
    use parquet::basic::Compression;

    for (version, compression) in [
        (WriterVersion::PARQUET_1_0, Compression::UNCOMPRESSED),
        (WriterVersion::PARQUET_2_0, Compression::UNCOMPRESSED),
        (WriterVersion::PARQUET_1_0, Compression::SNAPPY),
        (WriterVersion::PARQUET_2_0, Compression::SNAPPY),
    ] {
        let fixture = Fixture::new("optional.parquet");
        let mut file = writer(
            &fixture.0,
            "message r { OPTIONAL INT64 k; }",
            WriterProperties::builder()
                .set_writer_version(version)
                .set_compression(compression)
                .set_dictionary_enabled(true)
                .set_data_page_row_count_limit(96)
                .set_write_batch_size(96)
                .build(),
        );
        let mut group = file.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let ColumnWriter::Int64ColumnWriter(values) = column.untyped() else {
            unreachable!()
        };
        let defs: Vec<i16> = (0..288)
            .map(|row| i16::from(row != 103 && row != 111))
            .collect();
        let data: Vec<i64> = (0..288)
            .filter(|&row| defs[row] == 1)
            .map(|row| row as i64)
            .collect();
        values.write_batch(&data, Some(&defs), None).unwrap();
        column.close().unwrap();
        group.close().unwrap();
        file.close().unwrap();

        let pread = PreadFile::open(&fixture.0).unwrap();
        let reader = SerializedFileReader::new(pread.clone()).unwrap();
        let row_group = reader.get_row_group(0).unwrap();
        let mut pages = row_group.get_column_page_reader(0).unwrap();
        assert!(matches!(
            pages.get_next_page().unwrap(),
            Some(Page::DictionaryPage { .. })
        ));
        for _ in 0..3 {
            match pages.get_next_page().unwrap().unwrap() {
                Page::DataPage {
                    num_values,
                    encoding,
                    ..
                }
                | Page::DataPageV2 {
                    num_values,
                    encoding,
                    ..
                } => {
                    assert_eq!(num_values, 96);
                    assert_eq!(encoding, Encoding::RLE_DICTIONARY);
                }
                _ => panic!("expected a dictionary-encoded data page"),
            }
        }
        assert!(pages.get_next_page().unwrap().is_none());

        let meta = reader.metadata().row_group(0);
        let predicates = [EarlyPredicate::Cmp {
            op: BinaryOp::Gt,
            lit: ScalarValue::Int64(0),
        }];
        // The first page enters lazy evaluation. The nullable page builds the
        // dictionary bitmap. The last page exercises sparse and materialized IDs.
        for last_count in [2, 32] {
            let selected: Vec<_> = [0, 86, 87, 94]
                .into_iter()
                .chain(175..175 + last_count)
                .collect();
            let expected: Vec<_> = selected
                .iter()
                .copied()
                .filter(|&r| r != 86 && r != 94)
                .collect();
            for keep_values in [false, true] {
                let (rows, cached) = filter_column_morsel(
                    &pread,
                    meta,
                    0,
                    &DataType::Int64,
                    17,
                    265,
                    Some(&selected),
                    &predicates,
                    keep_values,
                )
                .unwrap()
                .unwrap();
                assert_eq!(rows, expected);
                if keep_values {
                    let narrowed = [rows[0], rows[1], *rows.last().unwrap()];
                    let output = cached
                        .unwrap()
                        .narrow_to(&narrowed, &DataType::Int64)
                        .unwrap();
                    for (i, row) in narrowed.into_iter().enumerate() {
                        assert_eq!(
                            output.get_scalar(i),
                            ScalarValue::Int64(i64::from(row) + 17)
                        );
                    }
                } else {
                    assert!(cached.is_none());
                }
            }
        }

        // This morsel starts inside the nullable page, after both valid and NULL
        // rows, so the physical dictionary cursor differs from the row offset.
        let gathered = gather_payload_column(
            &pread,
            meta,
            0,
            &DataType::Int64,
            108,
            120,
            Some(&[0, 3, 4, 84, 119]),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            (0..gathered.len())
                .map(|i| gathered.get_scalar(i))
                .collect::<Vec<_>>(),
            vec![
                ScalarValue::Int64(108),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(112),
                ScalarValue::Int64(192),
                ScalarValue::Int64(227)
            ]
        );
    }
}

#[test]
fn dictionary_gather_handles_empty_and_single_entry_dictionaries() {
    for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        let fixture = Fixture::new("nulls.parquet");
        let mut file = writer(
            &fixture.0,
            "message r { OPTIONAL INT64 n; OPTIONAL BYTE_ARRAY s (UTF8); REQUIRED INT64 one; }",
            WriterProperties::builder()
                .set_writer_version(version)
                .set_dictionary_enabled(true)
                .set_data_page_row_count_limit(64)
                .set_write_batch_size(64)
                .build(),
        );
        let mut group = file.next_row_group().unwrap();
        for col_idx in 0..3 {
            let mut column = group.next_column().unwrap().unwrap();
            match column.untyped() {
                ColumnWriter::Int64ColumnWriter(w) if col_idx == 0 => {
                    w.write_batch(&[], Some(&[0; 137]), None).unwrap();
                }
                ColumnWriter::ByteArrayColumnWriter(w) => {
                    w.write_batch(&[], Some(&[0; 137]), None).unwrap();
                }
                ColumnWriter::Int64ColumnWriter(w) => {
                    w.write_batch(&[77; 137], None, None).unwrap();
                }
                _ => unreachable!(),
            }
            column.close().unwrap();
        }
        group.close().unwrap();
        file.close().unwrap();

        let pread = PreadFile::open(&fixture.0).unwrap();
        let reader = SerializedFileReader::new(pread.clone()).unwrap();
        let group = reader.get_row_group(0).unwrap();
        let meta = reader.metadata().row_group(0);
        for (col, dt) in [DataType::Int64, DataType::Utf8, DataType::Int64]
            .into_iter()
            .enumerate()
        {
            let mut pages = group.get_column_page_reader(col).unwrap();
            assert!(matches!(pages.get_next_page().unwrap(),
                Some(Page::DictionaryPage { num_values, .. }) if num_values == u32::from(col == 2)
            ));
            let expected = if col == 2 {
                ScalarValue::Int64(77)
            } else {
                ScalarValue::Null(dt.clone())
            };
            for selected in [None, Some(&[0, 45, 46, 112][..])] {
                let vec = gather_payload_column(&pread, meta, col, &dt, 18, 113, selected)
                    .unwrap()
                    .unwrap();
                assert_eq!(vec.len(), selected.map_or(113, |s| s.len()));
                assert!((0..vec.len()).all(|i| vec.get_scalar(i) == expected));
            }
        }
    }
}

#[test]
fn byte_ranges_own_their_data_and_safe_reads_report_truncation() {
    let fixture = Fixture::new("bytes");
    fs::write(&fixture.0, b"0123456789").unwrap();
    let reader = PreadFile::open(&fixture.0).unwrap();
    assert_eq!(&reader.get_bytes(10, 0).unwrap()[..], b"");
    assert!(reader.get_bytes(10, 1).is_err());
    assert!(reader.get_bytes(11, 0).is_err());
    assert!(reader.get_bytes(u64::MAX, 2).is_err());
    let bytes = reader.get_bytes(1, 7).unwrap().slice(1..5);
    for _ in 0..8 {
        assert_eq!(&reader.get_bytes(5, 3).unwrap()[..], b"567");
    }

    let writer = File::options().write(true).open(&fixture.0).unwrap();
    writer.set_len(1).unwrap();
    assert!(reader.get_bytes(1, 7).is_err());
    drop(reader);
    assert_eq!(&bytes[..], b"2345");
    writer.set_len(0).unwrap();
    drop(writer);
    let empty = PreadFile::open(&fixture.0).unwrap();
    assert!(empty.get_bytes(0, 0).unwrap().is_empty());
    assert!(empty.get_bytes(0, 1).is_err());
}

#[test]
fn cached_narrowing_rejects_missing_rows_even_at_equal_length() {
    for requested in [&[1, 3][..], &[3][..]] {
        let cached = CachedFilterCol::Values {
            active_rows: vec![1, 2],
            vec: Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(10), ScalarValue::Int64(20)],
            )
            .unwrap(),
        };
        assert!(cached.narrow_to(requested, &DataType::Int64).is_err());
    }
}

#[test]
fn exact_filter_on_unprojected_column_survives_parquet_fallback() {
    for encoding in [Encoding::PLAIN, Encoding::DELTA_BINARY_PACKED] {
        let fixture = Fixture::new("exact.parquet");
        let mut file = writer(
            &fixture.0,
            "message r { OPTIONAL INT64 k; REQUIRED INT64 payload; }",
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_encoding(encoding)
                .build(),
        );
        let mut group = file.next_row_group().unwrap();
        for (data, defs) in [
            (&[-1, 0, 2, i64::MAX][..], Some(&[1, 0, 1, 1, 1][..])),
            (&[10, 11, 12, 13, 14][..], None),
        ] {
            let mut column = group.next_column().unwrap().unwrap();
            let ColumnWriter::Int64ColumnWriter(w) = column.untyped() else {
                unreachable!()
            };
            w.write_batch(data, defs, None).unwrap();
            column.close().unwrap();
        }
        group.close().unwrap();
        file.close().unwrap();

        let source = ParquetTableSource::open("test", vec![fixture.0.clone()]).unwrap();
        let rf = RuntimeFilter::from_i32_keys("k", &[-1, 2]);
        assert!(source.supports_exact_runtime_filter(&rf));
        let (morsels, _) = source
            .plan_morsels_with_runtime_filters(Some(&[1]), &[], &[rf], 3)
            .unwrap();
        let mut payloads = Vec::new();
        for morsel in morsels {
            for batch in source.read_morsel(&morsel, 2).unwrap() {
                let compact = batch.compact();
                payloads.extend((0..compact.num_rows).map(|row| compact.column(0).get_scalar(row)));
            }
        }
        assert_eq!(
            payloads,
            vec![ScalarValue::Int64(10), ScalarValue::Int64(13)]
        );
    }
}

#[test]
fn missing_parquet_statistics_preserve_extrema_and_null_rows() {
    let with_stats = Fixture::new("with-stats.parquet");
    let without_stats = Fixture::new("without-stats.parquet");
    for (fixture, statistics, values, levels) in [
        (&with_stats, EnabledStatistics::Chunk, [18, 32], [1, 1, 0]),
        (&without_stats, EnabledStatistics::None, [-9, 84], [1, 0, 1]),
    ] {
        let mut file = writer(
            &fixture.0,
            "message r { OPTIONAL INT64 reading; }",
            WriterProperties::builder()
                .set_statistics_enabled(statistics)
                .build(),
        );
        let mut group = file.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let ColumnWriter::Int64ColumnWriter(w) = column.untyped() else {
            unreachable!()
        };
        w.write_batch(&values, Some(&levels), None).unwrap();
        column.close().unwrap();
        let row_group = group.close().unwrap();
        assert_eq!(
            row_group.column(0).statistics().is_some(),
            statistics == EnabledStatistics::Chunk,
        );
        file.close().unwrap();
    }

    let complete = ParquetTableSource::open("readings", vec![with_stats.0.clone()]).unwrap();
    assert_eq!(complete.integer_bounds("reading"), Some((18, 32)));
    let source = ParquetTableSource::open(
        "readings",
        vec![with_stats.0.clone(), without_stats.0.clone()],
    )
    .unwrap();
    assert_eq!(source.integer_bounds("reading"), None);
    assert!(source.column_stats("reading").is_none_or(|stats| {
        stats.min_value.is_none() && stats.max_value.is_none() && stats.null_count.is_none()
    }));

    let high = Expr::BinaryExpr {
        left: Box::new(col("reading")),
        op: BinaryOp::Gt,
        right: Box::new(lit(ScalarValue::Int64(75))),
        data_type: DataType::Boolean,
    };
    let is_null = Expr::IsNull(Box::new(col("reading")));
    for (filter, expected) in [(high, 1), (is_null, 2)] {
        let (morsels, _) = source.plan_morsels(Some(&[]), &[filter], 2).unwrap();
        let rows: usize = morsels
            .iter()
            .flat_map(|morsel| source.read_morsel(morsel, 2).unwrap())
            .map(|batch| batch.active_rows())
            .sum();
        assert_eq!(rows, expected);
    }
}

#[test]
fn parquet_float_predicates_keep_nan_above_numeric_bounds() {
    for dictionary in [false, true] {
        let fixture = Fixture::new("nan.parquet");
        let mut file = writer(
            &fixture.0,
            "message r { REQUIRED DOUBLE x; }",
            WriterProperties::builder()
                .set_dictionary_enabled(dictionary)
                .build(),
        );
        let mut group = file.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let ColumnWriter::DoubleColumnWriter(w) = column.untyped() else {
            unreachable!()
        };
        w.write_batch(&[1.0, f64::NAN, 1.0], None, None).unwrap();
        column.close().unwrap();
        group.close().unwrap();
        file.close().unwrap();

        let source = ParquetTableSource::open("test", vec![fixture.0.clone()]).unwrap();
        for op in [BinaryOp::NotEq, BinaryOp::Gt] {
            let filter = Expr::BinaryExpr {
                left: Box::new(col("x")),
                op,
                right: Box::new(lit(ScalarValue::Float64(1.0))),
                data_type: DataType::Boolean,
            };
            let (morsels, _) = source.plan_morsels(None, &[filter], 2).unwrap();
            let mut count = 0;
            for morsel in morsels {
                for batch in source.read_morsel(&morsel, 2).unwrap() {
                    let compact = batch.compact();
                    for row in 0..compact.num_rows {
                        assert!(
                            matches!(compact.column(0).get_scalar(row), ScalarValue::Float64(v) if v.is_nan())
                        );
                        count += 1;
                    }
                }
            }
            assert_eq!(count, 1, "dictionary={dictionary}, op={op}");
        }
    }
}

#[test]
fn nan_footer_bounds_preserve_finite_and_nan_rows() {
    for (min, max) in [(f64::NAN, 23.0), (-11.0, f64::NAN)] {
        let fixture = Fixture::new("nan-bound.parquet");
        let mut file = writer(
            &fixture.0,
            "message r { REQUIRED DOUBLE x; }",
            WriterProperties::builder()
                .set_statistics_enabled(EnabledStatistics::Chunk)
                .build(),
        );
        let mut group = file.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let ColumnWriter::DoubleColumnWriter(w) = column.untyped() else {
            unreachable!()
        };
        w.write_batch(&[-11.0, -0.0, 0.0, 23.0, f64::NAN], None, None)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
        let mut metadata = file.close().unwrap().into_builder();
        let mut group = metadata.take_row_groups().pop().unwrap().into_builder();
        let column = group
            .take_columns()
            .pop()
            .unwrap()
            .into_builder()
            .set_statistics(Statistics::double(
                Some(min),
                Some(max),
                None,
                Some(0),
                false,
            ))
            .build()
            .unwrap();
        let group = group.set_column_metadata(vec![column]).build().unwrap();
        let metadata = metadata.set_row_groups(vec![group]).build();
        // Keep the generated data pages and replace their footer with the explicit bounds.
        let mut bytes = fs::read(&fixture.0).unwrap();
        let end = bytes.len() - 8;
        let footer_len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
        bytes.truncate(end - footer_len);
        ParquetMetaDataWriter::new(&mut bytes, &metadata)
            .finish()
            .unwrap();
        fs::write(&fixture.0, bytes).unwrap();

        let reader = SerializedFileReader::new(File::open(&fixture.0).unwrap()).unwrap();
        let Some(Statistics::Double(bounds)) =
            reader.metadata().row_group(0).column(0).statistics()
        else {
            panic!("expected explicit floating-point bounds");
        };
        assert_eq!(bounds.min_opt().unwrap().to_bits(), min.to_bits());
        assert_eq!(bounds.max_opt().unwrap().to_bits(), max.to_bits());

        let source = ParquetTableSource::open("readings", vec![fixture.0.clone()]).unwrap();
        for (op, value, expected) in [
            (BinaryOp::Gt, 24.0, 1),
            (BinaryOp::Eq, f64::NAN, 1),
            (BinaryOp::Lt, 0.0, 1),
            (BinaryOp::Eq, 0.0, 2),
        ] {
            let filter = Expr::BinaryExpr {
                left: Box::new(col("x")),
                op,
                right: Box::new(lit(ScalarValue::Float64(value))),
                data_type: DataType::Boolean,
            };
            let (morsels, _) = source.plan_morsels(None, &[filter], 2).unwrap();
            let count: usize = morsels
                .iter()
                .flat_map(|m| source.read_morsel(m, 2).unwrap())
                .map(|batch| batch.active_rows())
                .sum();
            assert_eq!(count, expected, "min={min}, max={max}, op={op:?}");
        }
    }
}

#[test]
fn literal_like_on_dictionary_and_plain_pages_preserves_nulls_and_unicode() {
    use parquet::data_type::ByteArray;
    for dictionary in [false, true] {
        let fixture = Fixture::new("like.parquet");
        let mut file = writer(
            &fixture.0,
            "message r { OPTIONAL BYTE_ARRAY s (UTF8); }",
            WriterProperties::builder()
                .set_dictionary_enabled(dictionary)
                .build(),
        );
        let mut group = file.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let ColumnWriter::ByteArrayColumnWriter(w) = column.untyped() else {
            unreachable!()
        };
        let values = ["a世c", "abc", "", "bc", "a世c"].map(ByteArray::from);
        w.write_batch(&values, Some(&[1, 0, 1, 1, 1, 1]), None)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
        file.close().unwrap();
        let pread = PreadFile::open(&fixture.0).unwrap();
        let reader = SerializedFileReader::new(pread.clone()).unwrap();
        for (pattern, expected) in [
            ("%世%", vec![0, 5]),
            ("a_c", vec![0, 2, 5]),
            ("", vec![3]),
            ("%", vec![0, 2, 3, 4, 5]),
        ] {
            for negated in [false, true] {
                let filter = if negated {
                    EarlyPredicate::NotLike(pattern.into())
                } else {
                    EarlyPredicate::Like(pattern.into())
                };
                for active in [None, Some(&[1u32, 2, 4, 5][..])] {
                    let (rows, _) = filter_column_morsel(
                        &pread,
                        reader.metadata().row_group(0),
                        0,
                        &DataType::Utf8,
                        0,
                        6,
                        active,
                        std::slice::from_ref(&filter),
                        false,
                    )
                    .unwrap()
                    .unwrap();
                    let want: Vec<_> = (0..6)
                        .filter(|row| {
                            *row != 1
                                && active.is_none_or(|a| a.contains(row))
                                && (expected.contains(row) != negated)
                        })
                        .collect();
                    assert_eq!(
                        rows, want,
                        "{pattern}, negated={negated}, active={active:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn negated_like_excludes_null_codes_and_inactive_rows_in_native_dictionaries() {
    use goose_vector::AlignedBuffer;
    use goose_vector::Bitmap;
    use goose_vector::DictionaryVector;
    use goose_vector::SelectivityVector;

    let values = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("bad row".into()),
            ScalarValue::Utf8("good row".into()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap();
    let column = Vector::Dictionary(DictionaryVector {
        values: Arc::new(values),
        indices: AlignedBuffer::from_slice(&[0, 1, 2, u32::MAX, 1]),
        nulls: Some(Bitmap::from_bools(&[true, true, true, false, true])),
    });
    let live = SelectivityVector::from_bitmap(Bitmap::from_bools(&[true, true, true, true, false]));
    let hits = goose_io::parquet_decoder::eval_early_predicates(
        &[
            EarlyPredicate::NotLike("bad%".into()),
            EarlyPredicate::Like("%row".into()),
        ],
        &column,
        Some(&live),
    )
    .unwrap();
    assert_eq!(hits.active_count(), 1);
    assert!(hits.is_selected(1));
}

#[test]
fn float_dictionary_and_plain_predicates_agree_at_special_values() {
    for dictionary in [false, true] {
        let fixture = Fixture::new("float.parquet");
        let mut file = writer(
            &fixture.0,
            "message r { OPTIONAL FLOAT f; OPTIONAL DOUBLE d; }",
            WriterProperties::builder()
                .set_dictionary_enabled(dictionary)
                .set_data_page_row_count_limit(6)
                .set_write_batch_size(6)
                .build(),
        );
        let defs = [1, 1, 1, 1, 1, 1, 1, 0, 1, 1, 1, 1];
        let data = [
            -0.0,
            0.0,
            f64::NEG_INFINITY,
            f64::INFINITY,
            f64::NAN,
            9_007_199_254_740_992.0,
            0.0,
            -0.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        let mut group = file.next_row_group().unwrap();
        for _ in 0..2 {
            let mut column = group.next_column().unwrap().unwrap();
            match column.untyped() {
                ColumnWriter::FloatColumnWriter(w) => {
                    let data: Vec<_> = data.iter().map(|&v| v as f32).collect();
                    w.write_batch(&data, Some(&defs), None).unwrap();
                }
                ColumnWriter::DoubleColumnWriter(w) => {
                    w.write_batch(&data, Some(&defs), None).unwrap();
                }
                _ => unreachable!(),
            }
            column.close().unwrap();
        }
        group.close().unwrap();
        file.close().unwrap();

        let pread = PreadFile::open(&fixture.0).unwrap();
        let reader = SerializedFileReader::new(pread.clone()).unwrap();
        let rg = reader.metadata().row_group(0);
        for (col_idx, dt) in [DataType::Float32, DataType::Float64]
            .into_iter()
            .enumerate()
        {
            let literal = |v: f64| {
                if dt == DataType::Float32 {
                    ScalarValue::Float32(v as f32)
                } else {
                    ScalarValue::Float64(v)
                }
            };
            let next_integer = ScalarValue::Int64(9_007_199_254_740_993);
            let predicates = [
                (
                    EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: next_integer.clone(),
                    },
                    vec![],
                ),
                (
                    EarlyPredicate::Between {
                        low: next_integer.clone(),
                        high: next_integer.clone(),
                    },
                    vec![],
                ),
                (EarlyPredicate::InSet(vec![next_integer]), vec![]),
                (
                    EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: literal(0.0),
                    },
                    vec![0, 1, 6, 8],
                ),
                (
                    EarlyPredicate::Cmp {
                        op: BinaryOp::NotEq,
                        lit: literal(0.0),
                    },
                    vec![2, 3, 4, 5, 9, 10, 11],
                ),
                (
                    EarlyPredicate::Between {
                        low: literal(-0.0),
                        high: literal(f64::INFINITY),
                    },
                    vec![0, 1, 3, 5, 6, 8, 10],
                ),
                (
                    EarlyPredicate::InSet(vec![
                        literal(f64::NAN),
                        literal(-0.0),
                        literal(f64::INFINITY),
                    ]),
                    vec![0, 1, 3, 4, 6, 8, 9, 10],
                ),
            ];
            for (predicate, expected) in predicates {
                let (rows, cached) =
                    filter_column_morsel(&pread, rg, col_idx, &dt, 0, 12, None, &[predicate], true)
                        .unwrap()
                        .unwrap();
                assert_eq!(rows, expected);
                if !rows.is_empty() {
                    assert_eq!(
                        cached.unwrap().narrow_to(&rows, &dt).unwrap().len(),
                        rows.len()
                    );
                }
            }

            let values = gather_payload_column(&pread, rg, col_idx, &dt, 0, 12, Some(&[0, 1, 7]))
                .unwrap()
                .unwrap();
            match (values.get_scalar(0), values.get_scalar(1)) {
                (ScalarValue::Float32(negative), ScalarValue::Float32(positive)) => {
                    assert_eq!(negative.to_bits(), (-0.0f32).to_bits());
                    assert_eq!(positive.to_bits(), 0.0f32.to_bits());
                }
                (ScalarValue::Float64(negative), ScalarValue::Float64(positive)) => {
                    assert_eq!(negative.to_bits(), (-0.0f64).to_bits());
                    assert_eq!(positive.to_bits(), 0.0f64.to_bits());
                }
                _ => panic!("expected floating point zeros"),
            }
            assert!(values.is_null(2));
        }
    }
}

#[test]
fn gzip_v2_column_uses_fallback_and_preserves_filtered_rows() {
    use parquet::basic::Compression;

    let fixture = Fixture::new("gzip.parquet");
    let mut file = writer(
        &fixture.0,
        "message r { OPTIONAL INT64 k; }",
        WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_compression(Compression::GZIP(Default::default()))
            .set_dictionary_enabled(false)
            .set_encoding(Encoding::PLAIN)
            .set_data_page_row_count_limit(16)
            .set_write_batch_size(16)
            .build(),
    );
    let mut group = file.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    let ColumnWriter::Int64ColumnWriter(values) = column.untyped() else {
        unreachable!()
    };
    let defs: Vec<_> = (0..96).map(|row| i16::from(row % 3 != 0)).collect();
    let values_in: Vec<_> = (0..96)
        .filter(|&row| defs[row] != 0)
        .map(|row| row as i64)
        .collect();
    values.write_batch(&values_in, Some(&defs), None).unwrap();
    column.close().unwrap();
    group.close().unwrap();
    file.close().unwrap();

    let source = ParquetTableSource::open("codec", vec![fixture.0.clone()]).unwrap();
    let (morsels, _) = source
        .plan_morsels(None, &[col("k").gt(lit(60i64))], 45)
        .unwrap();
    let mut result = Vec::new();
    for morsel in &morsels {
        for batch in source.read_morsel(morsel, 8).unwrap() {
            let batch = batch.compact();
            result.extend((0..batch.num_rows).map(|row| batch.column(0).get_scalar(row)));
        }
    }
    for nulls in [true, false] {
        let pred = if nulls {
            Expr::IsNull(Box::new(col("k")))
        } else {
            Expr::IsNotNull(Box::new(col("k")))
        };
        let (parts, _) = source.plan_morsels(Some(&[]), &[pred], 45).unwrap();
        let mut count = 0;
        for part in parts {
            count += source
                .read_morsel(&part, 8)
                .unwrap()
                .iter()
                .map(|b| b.active_rows())
                .sum::<usize>();
        }
        assert_eq!(count, if nulls { 32 } else { 64 });
    }
    let expected: Vec<_> = values_in
        .into_iter()
        .filter(|&k| k > 60)
        .map(ScalarValue::Int64)
        .collect();
    assert_eq!(result, expected);
}

#[test]
fn sparse_then_dense_dictionary_pages_keep_values_in_row_order() {
    let fixture = Fixture::new("mixed-selection.parquet");
    let props = WriterProperties::builder()
        .set_dictionary_enabled(true)
        .set_data_page_row_count_limit(16)
        .set_write_batch_size(16)
        .build();
    let mut file = writer(&fixture.0, "message data { OPTIONAL INT32 k; }", props);
    let mut group = file.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    let ColumnWriter::Int32ColumnWriter(w) = column.untyped() else {
        unreachable!()
    };
    let def: Vec<_> = (0..256).map(|i| i16::from(i != 38)).collect();
    let values: Vec<_> = (0..256).filter(|&i| i != 38).collect();
    w.write_batch(&values, Some(&def), None).unwrap();
    column.close().unwrap();
    group.close().unwrap();
    file.close().unwrap();
    let reader = SerializedFileReader::new(File::open(&fixture.0).unwrap()).unwrap();
    let active: Vec<_> = [5, 13].into_iter().chain(16..48).collect();
    let (rows, cache) = filter_column_morsel(
        &PreadFile::open(&fixture.0).unwrap(),
        reader.metadata().row_group(0),
        0,
        &DataType::Int32,
        0,
        256,
        Some(&active),
        &[EarlyPredicate::Cmp {
            op: BinaryOp::Gt,
            lit: ScalarValue::Int32(6),
        }],
        true,
    )
    .unwrap()
    .unwrap();
    let expected: Vec<_> = active.into_iter().filter(|&i| i > 6 && i != 38).collect();
    assert_eq!(rows, expected);
    let result = cache.unwrap().narrow_to(&rows, &DataType::Int32).unwrap();
    assert_eq!(result.len(), expected.len());
    for (i, row) in expected.into_iter().enumerate() {
        assert_eq!(result.get_scalar(i), ScalarValue::Int32(row as i32));
    }
}

#[test]
fn native_decimals_filter_and_gather_nullable_plain_and_dictionary_pages() {
    use goose_io::parquet_decoder::supports_native_col;
    use parquet::data_type::FixedLenByteArray;
    for (physical, precision) in [
        ("INT32", 8),
        ("INT64", 17),
        ("FIXED_LEN_BYTE_ARRAY(16)", 36),
    ] {
        let ty = DataType::Decimal(precision, 2);
        for dict in [false, true] {
            for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
                let fixture = Fixture::new("amounts.parquet");
                let props = WriterProperties::builder()
                    .set_writer_version(version)
                    .set_dictionary_enabled(dict)
                    .set_encoding(Encoding::PLAIN)
                    .set_data_page_row_count_limit(64)
                    .set_write_batch_size(64)
                    .build();
                let mut file = writer(
                    &fixture.0,
                    &format!(
                        "message data {{ OPTIONAL {physical} amount (DECIMAL({precision},2)); }}"
                    ),
                    props,
                );
                let mut group = file.next_row_group().unwrap();
                let mut column = group.next_column().unwrap().unwrap();
                let defs: Vec<i16> = (0..256).map(|r| i16::from(r % 9 != 0)).collect();
                let coeff = |r: usize| (r as i128 % 13 - 6) * 100;
                let data: Vec<i128> = (0..256).filter(|&r| defs[r] != 0).map(coeff).collect();
                match column.untyped() {
                    ColumnWriter::Int32ColumnWriter(w) => w.write_batch(
                        &data.iter().map(|&v| v as i32).collect::<Vec<_>>(),
                        Some(&defs),
                        None,
                    ),
                    ColumnWriter::Int64ColumnWriter(w) => w.write_batch(
                        &data.iter().map(|&v| v as i64).collect::<Vec<_>>(),
                        Some(&defs),
                        None,
                    ),
                    ColumnWriter::FixedLenByteArrayColumnWriter(w) => w.write_batch(
                        &data
                            .iter()
                            .map(|v| FixedLenByteArray::from(v.to_be_bytes().to_vec()))
                            .collect::<Vec<_>>(),
                        Some(&defs),
                        None,
                    ),
                    _ => unreachable!(),
                }
                .unwrap();
                column.close().unwrap();
                group.close().unwrap();
                file.close().unwrap();
                let pread = PreadFile::open(&fixture.0).unwrap();
                let reader = SerializedFileReader::new(File::open(&fixture.0).unwrap()).unwrap();
                let meta = reader.metadata().row_group(0);
                assert!(supports_native_col(meta, 0, &ty));
                let active: Vec<u32> = (0..143).step_by(3).collect();
                let start = 17;
                let value = |r: u32| {
                    let i = start + r as usize;
                    if defs[i] == 0 {
                        ScalarValue::Null(ty.clone())
                    } else {
                        ScalarValue::Decimal128(coeff(i), precision, 2)
                    }
                };
                let v = gather_payload_column(&pread, meta, 0, &ty, start, 143, Some(&active))
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    (0..v.len()).map(|r| v.get_scalar(r)).collect::<Vec<_>>(),
                    active.iter().copied().map(value).collect::<Vec<_>>()
                );
                // Exercise non-word-aligned morsels and selections across page boundaries.
                for nulls in [false, true] {
                    let pred = if nulls {
                        EarlyPredicate::IsNull
                    } else {
                        EarlyPredicate::IsNotNull
                    };
                    for selected in [None, Some(active.as_slice())] {
                        let (rows, cache) = filter_column_morsel(
                            &pread,
                            meta,
                            0,
                            &ty,
                            start,
                            143,
                            selected,
                            std::slice::from_ref(&pred),
                            true,
                        )
                        .unwrap()
                        .unwrap();
                        let expected = (0..143u32)
                            .filter(|&r| {
                                selected.is_none_or(|s| s.binary_search(&r).is_ok())
                                    && value(r).is_null() == nulls
                            })
                            .collect::<Vec<_>>();
                        assert_eq!(rows, expected);
                        let decoded = match cache {
                            Some(c) => c.narrow_to(&rows, &ty).unwrap(),
                            None => {
                                gather_payload_column(&pread, meta, 0, &ty, start, 143, Some(&rows))
                                    .unwrap()
                                    .unwrap()
                            }
                        };
                        assert_eq!(
                            (0..decoded.len())
                                .map(|r| decoded.get_scalar(r))
                                .collect::<Vec<_>>(),
                            rows.into_iter().map(value).collect::<Vec<_>>()
                        );
                    }
                }
                let preds = [
                    EarlyPredicate::Cmp {
                        op: BinaryOp::Lt,
                        lit: ScalarValue::Decimal128(2501, 8, 3),
                    },
                    EarlyPredicate::Between {
                        low: ScalarValue::Int32(-2),
                        high: ScalarValue::Int32(3),
                    },
                    EarlyPredicate::InSet(vec![
                        ScalarValue::Int32(-2),
                        ScalarValue::Int32(1),
                        ScalarValue::Int32(3),
                    ]),
                ];
                for filters in [&preds[..], &preds[1..]] {
                    let (rows, cached) = filter_column_morsel(
                        &pread,
                        meta,
                        0,
                        &ty,
                        start,
                        143,
                        Some(&active),
                        filters,
                        true,
                    )
                    .unwrap()
                    .unwrap();
                    let expected=active.iter().copied().filter(|&r|matches!(value(r),ScalarValue::Decimal128(x,..) if x == -200 || x == 100 || x==300 && filters.len()==2)).collect::<Vec<_>>();
                    assert_eq!(rows, expected);
                    let narrow = cached.unwrap().narrow_to(&rows, &ty).unwrap();
                    assert_eq!(
                        (0..narrow.len())
                            .map(|i| narrow.get_scalar(i))
                            .collect::<Vec<_>>(),
                        rows.into_iter().map(value).collect::<Vec<_>>()
                    );
                }
            }
        }
    }
}

#[test]
fn row_group_morsels_adapt_to_surviving_groups_and_driver_count() {
    let fixture = Fixture::new("row-groups.parquet");
    let mut file = writer(
        &fixture.0,
        "message data { REQUIRED INT64 k; }",
        WriterProperties::builder().build(),
    );
    for group_id in 0..6 {
        let mut group = file.next_row_group().unwrap();
        let mut col = group.next_column().unwrap().unwrap();
        let ColumnWriter::Int64ColumnWriter(w) = col.untyped() else {
            unreachable!()
        };
        let rows: Vec<i64> = (0..12).map(|i| 12 * group_id + i).collect();
        w.write_batch(&rows, None, None).unwrap();
        col.close().unwrap();
        group.close().unwrap();
    }
    file.close().unwrap();
    let source = ParquetTableSource::open("r", vec![fixture.0.clone()]).unwrap();
    for (drivers, minimum, splits) in [(3, 0, 6), (4, 0, 12), (2, 48, 4), (1, 48, 2)] {
        let (morsels, _) = source
            .plan_morsels_for_drivers(None, &[col("k").gte(lit(minimum))], &[], 8, drivers)
            .unwrap();
        assert_eq!(morsels.len(), splits);
        let mut output = Vec::new();
        for m in morsels {
            for b in source.read_morsel(&m, 8).unwrap() {
                let b = b.compact();
                output.extend((0..b.num_rows).map(|r| b.column(0).get_scalar(r)));
            }
        }
        assert_eq!(
            output,
            (minimum..72).map(ScalarValue::Int64).collect::<Vec<_>>()
        );
    }
}

#[test]
fn native_boolean_column_decodes_plain_and_rle_with_nulls() {
    use goose_io::parquet_decoder::filter_column_morsel;
    use goose_io::parquet_decoder::gather_payload_column;
    use goose_io::parquet_decoder::supports_native_col;
    use parquet::file::properties::WriterVersion;

    for (label, version) in [
        ("v1-plain", WriterVersion::PARQUET_1_0),
        ("v2-rle", WriterVersion::PARQUET_2_0),
    ] {
        let fixture = Fixture::new(&format!("bool-{label}.parquet"));
        let mut file = writer(
            &fixture.0,
            "message data { OPTIONAL BOOLEAN flag; }",
            WriterProperties::builder()
                .set_writer_version(version)
                .set_data_page_row_count_limit(37)
                .build(),
        );
        let total = 150usize;
        let defs: Vec<i16> = (0..total).map(|i| i16::from(i % 5 != 0)).collect();
        let non_null_vals: Vec<bool> = (0..total)
            .filter(|i| i % 5 != 0)
            .map(|i| (i * 7 + 3) % 3 == 0)
            .collect();
        let mut group = file.next_row_group().unwrap();
        let mut col = group.next_column().unwrap().unwrap();
        let ColumnWriter::BoolColumnWriter(w) = col.untyped() else {
            unreachable!()
        };
        w.write_batch(&non_null_vals, Some(&defs), None).unwrap();
        col.close().unwrap();
        group.close().unwrap();
        file.close().unwrap();

        let pread = PreadFile::open(&fixture.0).unwrap();
        let reader = SerializedFileReader::new(File::open(&fixture.0).unwrap()).unwrap();
        let meta = reader.metadata().row_group(0);
        assert!(
            supports_native_col(meta, 0, &DataType::Boolean),
            "{label} boolean column must be supported natively"
        );

        let expected: Vec<ScalarValue> = (0..total)
            .map(|i| {
                if i % 5 == 0 {
                    ScalarValue::Null(DataType::Boolean)
                } else {
                    ScalarValue::Boolean((i * 7 + 3) % 3 == 0)
                }
            })
            .collect();

        let active: Vec<u32> = (0..110).step_by(2).collect();
        let start = 19usize;
        let gathered = gather_payload_column(
            &pread,
            meta,
            0,
            &DataType::Boolean,
            start,
            110,
            Some(&active),
        )
        .unwrap()
        .unwrap();
        let got: Vec<ScalarValue> = (0..gathered.len())
            .map(|r| gathered.get_scalar(r))
            .collect();
        let want: Vec<ScalarValue> = active
            .iter()
            .map(|&r| expected[start + r as usize].clone())
            .collect();
        assert_eq!(got, want, "gather mismatch for {label}");

        let (rows, _) = filter_column_morsel(
            &pread,
            meta,
            0,
            &DataType::Boolean,
            start,
            110,
            None,
            &[EarlyPredicate::Cmp {
                op: goose_ir::BinaryOp::Eq,
                lit: ScalarValue::Boolean(true),
            }],
            false,
        )
        .unwrap()
        .unwrap();
        let want_rows: Vec<u32> = (0..110u32)
            .filter(|&r| expected[start + r as usize] == ScalarValue::Boolean(true))
            .collect();
        assert_eq!(rows, want_rows, "filter mismatch for {label}");
    }
}

#[path = "suites/decoder.rs"]
mod decoder;

#[test]
fn dense_selected_decimal_dictionary_uses_page_relative_rows() {
    let fixture = Fixture::new("decimal-page-offset.parquet");
    let mut file = writer(
        &fixture.0,
        "message t { REQUIRED INT64 x (DECIMAL(15,2)); }",
        WriterProperties::builder()
            .set_dictionary_enabled(true)
            .set_write_batch_size(128)
            .set_data_page_row_count_limit(128)
            .build(),
    );
    let values = (0..512).map(|i| (i % 13) as i64 - 6).collect::<Vec<_>>();
    let mut rg = file.next_row_group().unwrap();
    let mut col = rg.next_column().unwrap().unwrap();
    let ColumnWriter::Int64ColumnWriter(w) = col.untyped() else {
        unreachable!()
    };
    w.write_batch(&values, None, None).unwrap();
    col.close().unwrap();
    rg.close().unwrap();
    file.close().unwrap();

    let reader = SerializedFileReader::new(File::open(&fixture.0).unwrap()).unwrap();
    let pread = PreadFile::open(&fixture.0).unwrap();
    let meta = reader.metadata().row_group(0);
    assert!(meta.column(0).dictionary_page_offset().is_some());
    // Exercise a selection inside a later page, then one that spans two pages.
    for start in [136, 224] {
        let selected: Vec<u32> = (0..96).filter(|i| i % 8 != 0).collect();
        let column = gather_payload_column(
            &pread,
            meta,
            0,
            &DataType::Decimal(15, 2),
            start,
            96,
            Some(&selected),
        )
        .unwrap()
        .unwrap();
        assert!(matches!(&column, Vector::Dictionary(_)));
        assert_eq!(column.len(), selected.len());
        for (i, offset) in selected.iter().enumerate() {
            assert_eq!(
                column.get_scalar(i),
                ScalarValue::Decimal128(i128::from(values[start + *offset as usize]), 15, 2),
            );
        }
    }
}

#[test]
fn projected_decimal_dictionary_validates_selected_coefficients() {
    let fixture = Fixture::new("decimal-precision.parquet");
    let mut file = writer(
        &fixture.0,
        "message t { REQUIRED INT32 amount (DECIMAL(2,1)); }",
        WriterProperties::builder()
            .set_dictionary_enabled(true)
            .build(),
    );
    let mut rg = file.next_row_group().unwrap();
    let mut col = rg.next_column().unwrap().unwrap();
    let ColumnWriter::Int32ColumnWriter(writer) = col.untyped() else {
        unreachable!()
    };
    let values = (0..256)
        .map(|r| if r < 128 { -99 } else { 100 })
        .collect::<Vec<_>>();
    writer.write_batch(&values, None, None).unwrap();
    col.close().unwrap();
    rg.close().unwrap();
    file.close().unwrap();
    let reader = SerializedFileReader::new(File::open(&fixture.0).unwrap()).unwrap();
    let pread = PreadFile::open(&fixture.0).unwrap();
    let meta = reader.metadata().row_group(0);
    assert!(meta.column(0).dictionary_page_offset().is_some());
    let gather = |ids: &[u32]| {
        gather_payload_column(&pread, meta, 0, &DataType::Decimal(2, 1), 0, 256, Some(ids))
    };
    let valid = (0..128).collect::<Vec<_>>();
    let selected = gather(&valid).unwrap().unwrap();
    assert_eq!(selected.len(), valid.len());
    assert_eq!(selected.get_scalar(127), ScalarValue::Decimal128(-99, 2, 1));
    assert!(gather(&[128]).is_err());
    assert!(gather(&(0..256).collect::<Vec<_>>()).is_err());
}

#[test]
fn compressed_long_text_views_survive_decoder_scratch_reuse() {
    use parquet::basic::Compression;
    use parquet::data_type::ByteArray;
    let fixture = Fixture::new("long-views.parquet");
    let mut writer = writer(
        &fixture.0,
        "message r { OPTIONAL BYTE_ARRAY s (UTF8); }",
        WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_encoding(Encoding::PLAIN)
            .set_data_page_row_count_limit(32)
            .set_write_batch_size(32)
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    let mut group = writer.next_row_group().unwrap();
    let mut col = group.next_column().unwrap().unwrap();
    let ColumnWriter::ByteArrayColumnWriter(w) = col.untyped() else {
        unreachable!()
    };
    let rows = (0..127)
        .map(|r| {
            (r % 13 != 0).then(|| {
                if r % 5 == 0 {
                    "短".to_string()
                } else {
                    format!("{r}:{}", "長いUTF-8 text ".repeat(5))
                }
            })
        })
        .collect::<Vec<_>>();
    let values = rows
        .iter()
        .flatten()
        .map(|v| ByteArray::from(v.as_str()))
        .collect::<Vec<_>>();
    let defs = rows
        .iter()
        .map(|r| i16::from(r.is_some()))
        .collect::<Vec<_>>();
    w.write_batch(&values, Some(&defs), None).unwrap();
    col.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();
    let file = PreadFile::open(&fixture.0).unwrap();
    let reader = SerializedFileReader::new(File::open(&fixture.0).unwrap()).unwrap();
    let meta = reader.metadata().row_group(0);
    let read = || {
        gather_payload_column(&file, meta, 0, &DataType::Utf8, 0, rows.len(), None)
            .unwrap()
            .unwrap()
    };
    let first = read();
    drop(read());
    for (i, value) in rows.into_iter().enumerate() {
        assert_eq!(
            first.get_scalar(i),
            value.map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8)
        );
    }
}
