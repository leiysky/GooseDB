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

use std::sync::Arc;

use goose_io::ensure_wire_chunk_compression;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::parse_json;
use goose_vector::COMPRESSED_CHUNK_FLAG;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::decode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk;
use goose_vector::encode_row_vector_chunk_compressed;

use crate::common::make_batch;

#[test]
fn wire_lz4_compression_and_codec_roundtrip() {
    ensure_wire_chunk_compression();

    let n = 512usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("i64_col", DataType::Int64, true),
        Field::new("dec_col", DataType::Decimal(24, 2), true),
        Field::new("str_col", DataType::Utf8, true),
        Field::new("var_col", DataType::Variant, true),
        Field::new("bool_col", DataType::Boolean, true),
        Field::new("const_col", DataType::Int64, false),
        Field::new("dict_col", DataType::Utf8, true),
    ]));

    let mut i64s = Vec::with_capacity(n);
    let mut decs = Vec::with_capacity(n);
    let mut strs = Vec::with_capacity(n);
    let mut vars = Vec::with_capacity(n);
    let mut bools = Vec::with_capacity(n);
    for i in 0..n {
        i64s.push(if i.is_multiple_of(13) {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64((i % 7) as i64 * 1_000)
        });
        decs.push(if i.is_multiple_of(11) {
            ScalarValue::Null(DataType::Decimal(24, 2))
        } else {
            ScalarValue::Decimal128((i % 5) as i128 * 999_999, 24, 2)
        });
        strs.push(if i.is_multiple_of(9) {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!(
                "repetitive_region_label_{:02}_aaaaaaaaaaaaaaaaaaaa",
                i % 6
            ))
        });
        vars.push(if i.is_multiple_of(10) {
            ScalarValue::Null(DataType::Variant)
        } else {
            ScalarValue::Variant(
                parse_json(&format!(
                    r#"{{"region":"us-east-{}","active":true,"tier":{}}}"#,
                    i % 4,
                    i % 3
                ))
                .unwrap(),
            )
        });
        bools.push(if i.is_multiple_of(17) {
            ScalarValue::Null(DataType::Boolean)
        } else {
            ScalarValue::Boolean(i.is_multiple_of(2))
        });
    }

    let dict_values = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("alpha".into()),
                ScalarValue::Utf8("beta".into()),
                ScalarValue::Utf8("gamma".into()),
                ScalarValue::Utf8("delta".into()),
            ],
        )
        .unwrap(),
    );
    let dict_indices: Vec<u32> = (0..n).map(|i| (i % 4) as u32).collect();

    let batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Arc::new(Vector::from_scalars(&DataType::Int64, &i64s).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Decimal(24, 2), &decs).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Utf8, &strs).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Variant, &vars).unwrap()),
            Arc::new(Vector::from_scalars(&DataType::Boolean, &bools).unwrap()),
            Arc::new(Vector::new_constant(ScalarValue::Int64(42), n)),
            Arc::new(Vector::Dictionary(DictionaryVector {
                indices: dict_indices.into(),
                values: dict_values,
                nulls: None,
            })),
        ],
        n,
    )
    .unwrap();

    let raw = encode_row_vector_chunk(std::slice::from_ref(&batch));
    let compressed = encode_row_vector_chunk_compressed(std::slice::from_ref(&batch));
    let header_word = u32::from_le_bytes(compressed[..4].try_into().unwrap());
    assert_ne!(
        header_word & COMPRESSED_CHUNK_FLAG,
        0,
        "repetitive multi-type chunk must set COMPRESSED_CHUNK_FLAG"
    );
    assert!(
        compressed.len() < raw.len(),
        "compressed wire chunk ({}) must shrink repetitive payload ({})",
        compressed.len(),
        raw.len()
    );
    let decoded = decode_row_vector_chunk(&compressed).unwrap();
    assert_eq!(decoded.len(), 1);
    for row in 0..n {
        assert_eq!(decoded[0].get_row(row), batch.get_row(row));
    }

    // Small (<1 KiB) and high-entropy incompressible chunks must skip compression cleanly and still
    // roundtrip identically; truncated chunks must return DataCorruption.
    let small_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let small_batch = make_batch(
        &small_schema,
        vec![vec![
            ScalarValue::Utf8("tiny".into()),
            ScalarValue::Utf8("payload".into()),
        ]],
    );
    let small_wire = encode_row_vector_chunk_compressed(std::slice::from_ref(&small_batch));
    assert_eq!(
        u32::from_le_bytes(small_wire[..4].try_into().unwrap()) & COMPRESSED_CHUNK_FLAG,
        0
    );
    assert_eq!(
        sorted_canonical_rows(&decode_row_vector_chunk(&small_wire).unwrap()),
        sorted_canonical_rows(&[small_batch])
    );

    let entropy_vals: Vec<ScalarValue> = (0..128_u64)
        .map(|i| ScalarValue::Utf8(high_entropy_tag(i + 777, 64)))
        .collect();
    let entropy_batch = make_batch(&small_schema, vec![entropy_vals]);
    let entropy_wire = encode_row_vector_chunk_compressed(std::slice::from_ref(&entropy_batch));
    assert_eq!(
        sorted_canonical_rows(&decode_row_vector_chunk(&entropy_wire).unwrap()),
        sorted_canonical_rows(&[entropy_batch])
    );
    let trunc_err = decode_row_vector_chunk(&compressed[..compressed.len() - 5]).unwrap_err();
    assert_eq!(trunc_err.code, ErrorCode::DataCorruption);
}

fn collect_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for b in batches {
        let c = b.compact();
        for r in 0..c.num_rows {
            rows.push(c.get_row(r));
        }
    }
    rows
}

fn canonical_row_key(row: &[ScalarValue]) -> String {
    row.iter()
        .map(|sv| match sv {
            ScalarValue::Float64(v) if v.is_finite() => format!("f64:{v:.6}"),
            ScalarValue::Float32(v) if v.is_finite() => format!("f32:{v:.5}"),
            other => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join("|")
}

fn sorted_canonical_rows(batches: &[RowVector]) -> Vec<String> {
    let mut keys: Vec<String> = collect_rows(batches)
        .iter()
        .map(|r| canonical_row_key(r))
        .collect();
    keys.sort();
    keys
}

fn high_entropy_tag(seed: u64, width: usize) -> String {
    let mut x = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut out = String::with_capacity(width);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    while out.len() < width {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        let v = x.wrapping_mul(0x2545_f491_4f6c_dd1d);
        for shift in (0..16).step_by(4) {
            if out.len() >= width {
                break;
            }
            out.push(HEX[((v >> (shift * 4)) & 0xf) as usize] as char);
        }
        x = x.wrapping_add(0x6c8e_9cf5_7093_2bd5);
    }
    out
}
