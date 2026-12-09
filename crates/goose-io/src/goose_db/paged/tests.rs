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

use goose_ir::BinaryOp;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::Vector;

use super::bitpack::compress_page;
use super::bitpack::encode_null_header;
use super::decode::decode_byte_stream_split;
use super::encode::write_u64_column;
use super::encode::IntLikeKind;
use super::encode_bytes::encode_utf8_plain_body;
use super::*;
use crate::adaptive_encoder::EncoderProfile;
use crate::goose_db::codec::CodecChoice;
use crate::goose_db::codec::ColumnCodec;
use crate::goose_db::codec::DEFAULT_ZSTD_LEVEL;
use crate::goose_db::encoding::EncodingChoice;
use crate::parquet_decoder::EarlyPredicate;

/// Decodes every page of a written column, through both the full and selective decoders.
fn decode_column(
    bytes: &[u8],
    meta: &PagedColumnMeta,
    field: &Field,
    active_rows: &[u32],
) -> (Vec<PageEncoding>, Vec<ScalarValue>, Vec<ScalarValue>) {
    let span = meta.page_index;
    let start = span.offset as usize;
    let index = PageIndex::decode(
        &bytes[start..start + span.compressed_len as usize],
        meta.page_count,
        meta.data_len,
    )
    .unwrap();
    let narrow = meta.is_narrow_decimal(&field.data_type);
    let mut decomp = V2PageDecompressor::new(None).unwrap();
    let mut ctx = V2StripeDecomp::new();
    let mut scratch = PageDecodeScratch::new();
    let (mut encodings, mut full, mut selected) = (Vec::new(), Vec::new(), Vec::new());
    for entry in &index.pages {
        let start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
        let stored = &bytes[start..start + entry.compressed_len as usize];
        assert_eq!(crc32fast::hash(stored), entry.crc32);
        let raw = decomp
            .decompress(
                stored,
                entry.uncompressed_len as usize,
                entry.codec,
                &mut ctx,
            )
            .unwrap()
            .to_vec();
        encodings.push(entry.encoding);
        let page = decode_v2_page(&raw, entry, field, narrow, None, None, &mut scratch).unwrap();
        full.extend((0..page.len()).map(|r| page.get_scalar(r)));
        let page = decode_v2_page_selected(
            &raw,
            entry,
            field,
            narrow,
            None,
            None,
            active_rows,
            &mut scratch,
        )
        .unwrap();
        selected.extend((0..page.len()).map(|r| page.get_scalar(r)));
    }
    (encodings, full, selected)
}

#[test]
fn plain_u64_pages_round_trip_through_full_and_selective_decoders() {
    let field = Field::new("u", DataType::UInt64, true);
    let validity = [true, true, true, false, true, true];
    let nulls = Bitmap::from_bools(&validity);
    let expect = |vals: &[u64]| -> Vec<ScalarValue> {
        vals.iter()
            .zip(validity)
            .map(|(&v, valid)| {
                if valid {
                    ScalarValue::UInt64(v)
                } else {
                    ScalarValue::Null(DataType::UInt64)
                }
            })
            .collect()
    };
    let wide = [0, u64::MAX, 7, 3, u64::MAX - 1, 1 << 63];
    let narrow = [10, 12, 11, 0, 15, 13];
    let active = [1u32, 3, 4];
    for (vals, choice, codec, encoding) in [
        // A page whose range needs all 64 bits is stored plain even when not requested.
        (
            wide,
            EncodingChoice::Auto,
            CodecChoice::default(),
            PageEncoding::Plain,
        ),
        (
            wide,
            EncodingChoice::Plain,
            CodecChoice::Explicit(ColumnCodec::Lz4),
            PageEncoding::Plain,
        ),
        (
            narrow,
            EncodingChoice::Plain,
            CodecChoice::default(),
            PageEncoding::Plain,
        ),
        (
            narrow,
            EncodingChoice::Auto,
            CodecChoice::default(),
            PageEncoding::ForBitPack,
        ),
        (
            wide,
            EncodingChoice::ByteStreamSplit,
            CodecChoice::default(),
            PageEncoding::ByteStreamSplit,
        ),
    ] {
        let mut out = std::io::Cursor::new(vec![0u8; 16]);
        out.set_position(16);
        let written =
            write_u64_column(&mut out, &vals, Some(&nulls), 48, codec, 4096, choice).unwrap();
        let (encodings, full, selected) =
            decode_column(out.get_ref(), &written.meta, &field, &active);
        assert_eq!(encodings, [encoding], "{vals:?} {choice:?}");
        let expected = expect(&vals);
        assert_eq!(full, expected);
        let expected_selected: Vec<_> = active
            .iter()
            .map(|&r| expected[r as usize].clone())
            .collect();
        assert_eq!(selected, expected_selected);
        let valid = vals
            .iter()
            .zip(validity)
            .filter(|(_, ok)| *ok)
            .map(|(v, _)| *v);
        assert_eq!(written.min, valid.clone().min().map(ScalarValue::UInt64));
        assert_eq!(written.max, valid.max().map(ScalarValue::UInt64));
    }
}

#[test]
fn byte_stream_split_pages_round_trip_every_lane_width() {
    let cases: Vec<(DataType, Vec<ScalarValue>)> = vec![
        (
            DataType::Int8,
            vec![
                ScalarValue::Int8(-128),
                ScalarValue::Int8(127),
                ScalarValue::Int8(5),
            ],
        ),
        (
            DataType::Int32,
            vec![
                ScalarValue::Int32(i32::MIN),
                ScalarValue::Int32(i32::MAX),
                ScalarValue::Int32(0),
            ],
        ),
        (
            DataType::Int64,
            vec![
                ScalarValue::Int64(i64::MIN),
                ScalarValue::Int64(i64::MAX),
                ScalarValue::Int64(-1),
            ],
        ),
        (
            DataType::UInt32,
            vec![
                ScalarValue::UInt32(u32::MAX),
                ScalarValue::UInt32(1),
                ScalarValue::UInt32(9),
            ],
        ),
        (
            DataType::UInt64,
            vec![
                ScalarValue::UInt64(u64::MAX),
                ScalarValue::UInt64(0),
                ScalarValue::UInt64(1 << 63),
            ],
        ),
        (
            DataType::Float32,
            vec![
                ScalarValue::Float32(-0.0),
                ScalarValue::Float32(f32::NAN),
                ScalarValue::Float32(1.5),
            ],
        ),
        (
            DataType::Float64,
            vec![
                ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_0003)),
                ScalarValue::Float64(f64::NEG_INFINITY),
                ScalarValue::Float64(-0.0),
            ],
        ),
        (
            DataType::Date32,
            vec![
                ScalarValue::Date32(-719_162),
                ScalarValue::Date32(2_932_896),
                ScalarValue::Date32(0),
            ],
        ),
        (
            DataType::TimestampMicros,
            vec![
                ScalarValue::TimestampMicros(-9_000_000_000_000_000),
                ScalarValue::TimestampMicros(9_000_000_000_000_000),
                ScalarValue::TimestampMicros(1),
            ],
        ),
        (
            DataType::Decimal(12, 2),
            vec![
                ScalarValue::Decimal128(-999_999_999_999, 12, 2),
                ScalarValue::Decimal128(43, 12, 2),
                ScalarValue::Decimal128(0, 12, 2),
            ],
        ),
        (
            DataType::Decimal(38, 4),
            vec![
                ScalarValue::Decimal128(-(10i128.pow(37)), 38, 4),
                ScalarValue::Decimal128(10i128.pow(37) + 7, 38, 4),
                ScalarValue::Decimal128(-1, 38, 4),
            ],
        ),
    ];
    let active = [0u32, 1];
    for (ty, values) in cases {
        // Two pages of 4 and 2 rows; neither page is constant and the first holds a NULL.
        let scalars = vec![
            values[0].clone(),
            ScalarValue::Null(ty.clone()),
            values[1].clone(),
            values[2].clone(),
            values[1].clone(),
            values[0].clone(),
        ];
        let vector = Arc::new(Vector::from_scalars(&ty, &scalars).unwrap());
        let field = Field::new("v", ty.clone(), true);
        let mut out = std::io::Cursor::new(vec![0u8; 16]);
        out.set_position(16);
        let written = write_paged_column(
            &mut out,
            &field,
            &vector,
            EncodingChoice::ByteStreamSplit,
            CodecChoice::default(),
            EncoderProfile::default(),
            4,
        )
        .unwrap();
        let lane_width = if written.meta.physical_type == fb::PhysicalType::Int128 {
            16
        } else {
            8
        };
        assert_eq!(
            lane_width == 16,
            matches!(ty, DataType::Decimal(38, _)),
            "{ty}"
        );
        let (encodings, full, selected) =
            decode_column(out.get_ref(), &written.meta, &field, &active);
        assert_eq!(encodings, [PageEncoding::ByteStreamSplit; 2], "{ty}");
        let debug = |v: &[ScalarValue]| format!("{v:?}");
        assert_eq!(debug(&full), debug(&scalars), "{ty}");
        let expected_selected: Vec<_> = [0usize, 1, 4, 5]
            .iter()
            .map(|&r| scalars[r].clone())
            .collect();
        assert_eq!(debug(&selected), debug(&expected_selected), "{ty}");
    }
    let truncated = decode_byte_stream_split(
        &[0u8; 15],
        2,
        None,
        &DataType::Int64,
        IntLikeKind::from_data_type(&DataType::Int64),
        None,
    );
    assert_eq!(
        truncated.err().unwrap().code,
        goose_ir::ErrorCode::DataCorruption
    );
}

#[test]
fn dict_mask_ignores_predicates_that_can_select_nulls() {
    let dict = Vector::from_scalars(
        &DataType::Int64,
        &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
    )
    .unwrap();
    let cmp = |op| EarlyPredicate::Cmp {
        op,
        lit: ScalarValue::Int64(9),
    };
    assert_eq!(
        precompute_dict_pred_mask(&dict, &[cmp(BinaryOp::Eq)]).unwrap(),
        Some(vec![false, false])
    );
    for preds in [
        vec![EarlyPredicate::IsNull],
        vec![cmp(BinaryOp::IsNotDistinctFrom)],
        vec![cmp(BinaryOp::IsDistinctFrom)],
        vec![cmp(BinaryOp::Eq), cmp(BinaryOp::IsDistinctFrom)],
    ] {
        assert_eq!(precompute_dict_pred_mask(&dict, &preds).unwrap(), None);
    }
}

#[test]
fn snappy_pages_require_the_exact_decoded_length() {
    let raw: Vec<u8> = (0..4096u32).map(|i| (i % 7) as u8).collect();
    let compressed = compress_page(&raw, PageCodec::Snappy, DEFAULT_ZSTD_LEVEL, None).unwrap();
    let mut decomp = V2PageDecompressor::new(None).unwrap();
    let mut ctx = V2StripeDecomp::new();
    let got = decomp
        .decompress(&compressed, raw.len(), PageCodec::Snappy, &mut ctx)
        .unwrap();
    assert_eq!(got, raw.as_slice());
    let owned = decomp
        .decompress_owned(&compressed, raw.len(), PageCodec::Snappy, &mut ctx)
        .unwrap();
    assert_eq!(owned, raw);
    for wrong in [raw.len() - 1, raw.len() + 1] {
        let err = decomp
            .decompress(&compressed, wrong, PageCodec::Snappy, &mut ctx)
            .err()
            .unwrap();
        assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
    }
}

#[test]
fn zstd_dict_sub_blocks_decode_with_the_column_dictionary() {
    let field = Field::new("s", DataType::Utf8, true);
    let dict = b"goose sub-block payload shared by every row of the column ".repeat(32);
    let rows: Vec<Option<String>> = (0..5)
        .map(|i| (i != 2).then(|| format!("goose sub-block payload row {i}")))
        .collect();
    let validity: Vec<bool> = rows.iter().map(Option::is_some).collect();
    let nulls = Bitmap::from_bools(&validity);
    let mut payload = Vec::new();
    let mut sub_blocks = Vec::new();
    for (start, len) in [(0usize, 3usize), (3, 2)] {
        let mut raw = Vec::new();
        let _ = encode_null_header(len, Some(&nulls), start, &mut raw);
        encode_utf8_plain_body(
            len,
            |i| rows[start + i].as_deref().map(str::as_bytes),
            &mut raw,
        );
        let compressed =
            compress_page(&raw, PageCodec::ZstdDict, DEFAULT_ZSTD_LEVEL, Some(&dict)).unwrap();
        sub_blocks.push(SubBlockEntry {
            rel_offset: payload.len() as u32,
            compressed_len: compressed.len() as u32,
            uncompressed_len: raw.len() as u32,
            crc32: crc32fast::hash(&compressed),
            num_rows: len as u32,
            codec: PageCodec::ZstdDict,
        });
        payload.extend_from_slice(&compressed);
    }
    let entry = PageEntry {
        rel_offset: 0,
        compressed_len: payload.len() as u32,
        uncompressed_len: sub_blocks.iter().map(|sb| sb.uncompressed_len).sum(),
        crc32: crc32fast::hash(&payload),
        num_rows: rows.len() as u32,
        null_count: 1,
        encoding: PageEncoding::SubBlocks,
        codec: PageCodec::None,
        min_max: PageMinMax::None,
        sub_blocks,
    };
    let expected: Vec<ScalarValue> = rows
        .iter()
        .map(|row| match row {
            Some(s) => ScalarValue::Utf8(s.clone()),
            None => ScalarValue::Null(DataType::Utf8),
        })
        .collect();

    let mut decomp = V2PageDecompressor::new(Some(&dict)).unwrap();
    let mut ctx = V2StripeDecomp::new();
    let mut scratch = PageDecodeScratch::new();
    // The pooled state is reused across pages without carrying anything between them.
    for _ in 0..2 {
        let page = decode_v2_sub_blocks(
            &payload,
            &entry,
            &field,
            &mut decomp,
            &mut ctx,
            &mut scratch,
        )
        .unwrap();
        let got: Vec<_> = (0..page.len()).map(|r| page.get_scalar(r)).collect();
        assert_eq!(got, expected);
    }

    let mut without_dict = V2PageDecompressor::new(None).unwrap();
    let error = decode_v2_sub_blocks(
        &payload,
        &entry,
        &field,
        &mut without_dict,
        &mut ctx,
        &mut scratch,
    )
    .err()
    .unwrap();
    assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
    let truncated = decode_v2_sub_blocks(
        &payload[..payload.len() - 1],
        &entry,
        &field,
        &mut decomp,
        &mut ctx,
        &mut scratch,
    )
    .err()
    .unwrap();
    assert_eq!(truncated.code, goose_ir::ErrorCode::DataCorruption);
}
