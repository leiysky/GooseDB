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

use super::*;

pub(super) enum DictBytes<'a> {
    Chunk(&'a [u8]),
    Scratch(usize),
}

impl<'a> DictBytes<'a> {
    #[inline(always)]
    pub(super) fn as_slice<'b>(&'b self, scratch_dict_buf: &'b [u8]) -> &'b [u8]
    where
        'a: 'b,
    {
        match self {
            DictBytes::Chunk(s) => s,
            DictBytes::Scratch(len) => &scratch_dict_buf[..*len],
        }
    }
}

pub(super) struct PendingDict<'a> {
    pub(super) compressed: &'a [u8],
    pub(super) uncompressed_size: usize,
    pub(super) num_values: usize,
}

pub(super) enum FilterDictState<'a> {
    None,
    /// Zero-copy fixed-width dictionary bytes
    /// (`Int32`/`Date32`/`Int64`/`TimestampMicros`/`Float32`/`Float64`) backed by either the
    /// chunk slice (uncompressed) or reusable `scratch.dict_buf` (compressed).
    RawFixed {
        buf: DictBytes<'a>,
        num_values: usize,
        /// `Some(pass_count)` when `scratch.dict_pass_words` has been populated; `None` when
        /// lazy active-only evaluation is active (`active_in.len() * 2 < num_values`).
        pass_count: Option<usize>,
    },
    Decoded {
        values: DictionaryValues<'a>,
        pass: SelectivityVector,
    },
}

pub(super) enum DictionaryValues<'a> {
    Vector(Arc<Vector>),
    Bytes {
        buf: DictBytes<'a>,
        offsets: Vec<u32>,
    },
    Omitted,
}

impl DictionaryValues<'_> {
    pub(super) fn take(
        &self,
        ids: &[u32],
        dt: &DataType,
        scratch: &[u8],
    ) -> exn::Result<Vector, IoError> {
        let DictionaryValues::Bytes { buf, offsets } = self else {
            return match self {
                Self::Vector(vector) => Ok(vector.take(ids)),
                _ => exn::bail!(IoError::internal("Missing Parquet dictionary payload")),
            };
        };
        let data = buf.as_slice(scratch);
        if *dt == DataType::Utf8
            && data.len().saturating_add(
                offsets
                    .len()
                    .saturating_mul(size_of::<goose_vector::StringView>()),
            ) <= ids
                .len()
                .saturating_mul(size_of::<goose_vector::StringView>() / 2)
        {
            if ids.iter().any(|&id| id as usize >= offsets.len()) {
                exn::bail!(IoError::data_corruption(
                    "Parquet dictionary ID out of range"
                ));
            }
            // Copy the small dictionary once. Repeated IDs copy only their views.
            let values =
                super::rle_bitpack::gather_plain_utf8(data, offsets.len(), None, 0..offsets.len())?;
            return Ok(values.take_shared(ids));
        }
        let bytes = |id: u32| -> exn::Result<&[u8], IoError> {
            let id = id as usize;
            let end = *offsets
                .get(id)
                .ok_or_else(|| IoError::data_corruption("Parquet dictionary ID out of range"))?
                as usize;
            let previous = id.checked_sub(1).map_or(0, |i| offsets[i] as usize);
            Ok(&data[previous + 4..end])
        };
        if *dt == DataType::Utf8 {
            let mut builder = StringViewBuilder::with_capacity(ids.len());
            for &id in ids {
                let text = std::str::from_utf8(bytes(id)?)
                    .map_err(|_| IoError::data_corruption("Invalid Parquet dictionary UTF-8"))?;
                builder
                    .try_append_str(text)
                    .map_err(crate::error::from_vector)?;
            }
            Ok(Vector::Flat(builder.finish()))
        } else {
            let mut builder = BinaryViewBuilder::with_capacity(ids.len());
            for &id in ids {
                builder
                    .try_append(bytes(id)?)
                    .map_err(crate::error::from_vector)?;
            }
            Ok(Vector::Flat(builder.finish()))
        }
    }
}

pub(super) enum GatherDictState<'a> {
    None,
    RawFixed(DictBytes<'a>),
    RawDecimalInt {
        raw: DictBytes<'a>,
        is_i64: bool,
        precision: u8,
        scale: i8,
    },
    Decoded(DictionaryValues<'a>, usize),
}

pub(super) fn load_column_chunk_slice<F>(
    col_meta: &ColumnChunkMetaData,
    load_chunk: F,
) -> exn::Result<ColumnChunkSlice, IoError>
where
    F: FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
{
    let (chunk_start, chunk_len) = col_meta.byte_range();
    let chunk_len = usize::try_from(chunk_len)
        .map_err(|_| IoError::data_corruption("Parquet column chunk exceeds addressable size"))?;
    load_chunk(chunk_start, chunk_len)
}

#[inline]
pub(super) fn slice_page_active(
    active: &[u32],
    ov_start: usize,
    ov_end: usize,
    morsel_start: usize,
) -> &[u32] {
    let lo = (ov_start - morsel_start) as u32;
    let hi = (ov_end - morsel_start) as u32;
    &active[active.partition_point(|&r| r < lo)..active.partition_point(|&r| r < hi)]
}

pub(super) struct DataPageWindow<'a> {
    pub(super) raw: thrift_scan::RawPage<'a>,
    pub(super) page_rows: usize,
    pub(super) page_row_base: usize,
    pub(super) ov_start: usize,
    pub(super) ov_end: usize,
    pub(super) local_start: usize,
    pub(super) local_end: usize,
    pub(super) is_comp: bool,
    pub(super) v2_prefix: usize,
    pub(super) page_enc: Encoding,
    pub(super) active: Option<&'a [u32]>,
}

impl<'a> DataPageWindow<'a> {
    /// Collapse an active slice that covers every row of this page overlap so callers can take
    /// their dense decoder fast path.
    #[inline]
    pub(super) fn non_dense_active(&self, morsel_start: usize) -> Option<&'a [u32]> {
        let lo = (self.ov_start - morsel_start) as u32;
        let hi = (self.ov_end - morsel_start) as u32;
        self.active
            .filter(|rows| rows.len() != (hi - lo) as usize || !rows.iter().copied().eq(lo..hi))
    }

    pub(super) fn parse<'b>(
        &self,
        page_bytes: &'b [u8],
        max_def: i16,
        scratch: &mut Vec<u32>,
    ) -> exn::Result<Option<ParsedDataPage<'b>>, IoError> {
        let Some(parsed) = parse_raw_data_page(&self.raw.kind, page_bytes, max_def, scratch)?
        else {
            return Ok(None);
        };
        if parsed.page_rows != self.page_rows {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Parquet data page row count disagrees with page header",
            )));
        }
        Ok(Some(parsed))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DictMode {
    Skip,
    Defer,
    Eager,
}

pub(super) enum PageStep<'a> {
    Done,
    Fallback,
    EagerDict(PendingDict<'a>),
    Data(DataPageWindow<'a>),
}

/// Shared column-chunk page cursor for both filter and payload-gather decoding.
/// Handles compression gating, OffsetIndex row alignment, deferred/eager dictionary
/// capture, page-overlap skipping, and one-shot active-row slicing per page.
pub(super) struct ChunkPageCursor<'a> {
    scanner: FastPageScanner<'a>,
    indexed_rows: Option<std::slice::Iter<'a, std::ops::Range<usize>>>,
    compression: Compression,
    row_group_rows: usize,
    morsel_start: usize,
    target_start: usize,
    target_end: usize,
    page_row_base: usize,
    pending_dict: Option<PendingDict<'a>>,
    has_dict: bool,
    dict_mode: DictMode,
    active_rows: Option<&'a [u32]>,
}

impl<'a> ChunkPageCursor<'a> {
    pub(super) fn new(
        chunk_slice: &'a ColumnChunkSlice,
        rg_meta: &RowGroupMetaData,
        col_meta: &ColumnChunkMetaData,
        morsel_start: usize,
        target: std::ops::Range<usize>,
        active_rows: Option<&'a [u32]>,
        dict_mode: DictMode,
    ) -> exn::Result<Option<Self>, IoError> {
        let compression = col_meta.compression();
        if !matches!(
            compression,
            Compression::UNCOMPRESSED | Compression::SNAPPY | Compression::ZSTD(_)
        ) {
            return Ok(None);
        }
        let row_group_rows = usize::try_from(rg_meta.num_rows())
            .map_err(|_| IoError::data_corruption("Invalid Parquet row group size"))?;
        Ok(Some(Self {
            scanner: FastPageScanner::new(chunk_slice.data().as_ref()),
            indexed_rows: chunk_slice.indexed_rows().map(<[_]>::iter),
            compression,
            row_group_rows,
            morsel_start,
            target_start: target.start,
            target_end: target.end,
            page_row_base: 0,
            pending_dict: None,
            has_dict: false,
            dict_mode,
            active_rows,
        }))
    }

    #[inline]
    pub(super) fn compression(&self) -> Compression {
        self.compression
    }

    #[inline]
    pub(super) fn page_row_base(&self) -> usize {
        self.page_row_base
    }

    #[inline]
    pub(super) fn has_indexed_rows(&self) -> bool {
        self.indexed_rows.is_some()
    }

    #[inline]
    pub(super) fn take_pending_dict(&mut self) -> Option<PendingDict<'a>> {
        self.pending_dict.take()
    }

    pub(super) fn next_step(&mut self) -> exn::Result<PageStep<'a>, IoError> {
        loop {
            if self.page_row_base >= self.target_end {
                return Ok(PageStep::Done);
            }
            let raw = match self.scanner.next_page() {
                Ok(Some(p)) => p,
                Ok(None) => return Ok(PageStep::Done),
                Err(FastPageError::Fallback) => return Ok(PageStep::Fallback),
                Err(FastPageError::Invalid(e)) => {
                    return Err(exn::Exn::new(IoError::data_corruption(e)));
                }
            };
            let (p_rows, is_comp, v2_prefix, page_enc) = match raw.kind {
                RawPageKind::Index => continue,
                RawPageKind::Dictionary { .. } if self.dict_mode == DictMode::Skip => continue,
                RawPageKind::Dictionary { num_values } => {
                    if self.has_dict {
                        return Err(exn::Exn::new(IoError::data_corruption(
                            "Multiple Parquet dictionary pages in one column chunk",
                        )));
                    }
                    self.has_dict = true;
                    let pd = PendingDict {
                        compressed: raw.compressed,
                        uncompressed_size: raw.uncompressed_size,
                        num_values,
                    };
                    if self.dict_mode == DictMode::Eager {
                        return Ok(PageStep::EagerDict(pd));
                    }
                    self.pending_dict = Some(pd);
                    continue;
                }
                RawPageKind::DataV1 {
                    num_values,
                    encoding,
                    ..
                } => (num_values, true, 0usize, encoding),
                RawPageKind::DataV2 {
                    num_values,
                    encoding,
                    def_levels_byte_len,
                    rep_levels_byte_len,
                    is_compressed,
                    ..
                } => (
                    num_values,
                    is_compressed,
                    def_levels_byte_len + rep_levels_byte_len,
                    encoding,
                ),
            };

            if let Some(pages) = &mut self.indexed_rows {
                let rows = pages
                    .next()
                    .filter(|rows| rows.len() == p_rows)
                    .ok_or_else(|| {
                        IoError::data_corruption("Parquet OffsetIndex row count mismatch")
                    })?;
                self.page_row_base = rows.start;
            }
            let page_row_base = self.page_row_base;
            let page_end = page_row_base
                .checked_add(p_rows)
                .filter(|&end| end <= self.row_group_rows)
                .ok_or_else(|| {
                    IoError::data_corruption("Parquet page rows exceed the row group size")
                })?;
            self.page_row_base = page_end;
            if page_end <= self.target_start {
                continue;
            }
            if page_row_base >= self.target_end {
                return Ok(PageStep::Done);
            }
            let ov_start = self.target_start.max(page_row_base);
            let ov_end = self.target_end.min(page_end);
            let active = self
                .active_rows
                .map(|rows| slice_page_active(rows, ov_start, ov_end, self.morsel_start));
            if active.is_some_and(<[u32]>::is_empty) {
                continue;
            }
            return Ok(PageStep::Data(DataPageWindow {
                raw,
                page_rows: p_rows,
                page_row_base,
                ov_start,
                ov_end,
                local_start: ov_start - page_row_base,
                local_end: ov_end - page_row_base,
                is_comp,
                v2_prefix,
                page_enc,
                active,
            }));
        }
    }
}

pub(super) fn validate_raw_fixed_dict<'a>(
    compressed: &'a [u8],
    dict_slice: &[u8],
    num_values: usize,
    compression: Compression,
    dt: &DataType,
) -> exn::Result<DictBytes<'a>, IoError> {
    let need = num_values
        .checked_mul(fixed_elem_size(dt))
        .ok_or_else(|| IoError::data_corruption("Parquet dictionary size overflow"))?;
    if dict_slice.len() < need {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Truncated DictionaryPage buffer: {} < {need}",
            dict_slice.len()
        ))));
    }
    Ok(if compression == Compression::UNCOMPRESSED {
        DictBytes::Chunk(&compressed[..need])
    } else {
        DictBytes::Scratch(need)
    })
}

pub(super) fn check_plain_fixed_len(
    values_buf: &[u8],
    non_null_count: usize,
    dt: &DataType,
) -> exn::Result<(), IoError> {
    let need = non_null_count
        .checked_mul(fixed_elem_size(dt))
        .ok_or_else(|| IoError::data_corruption("Parquet PLAIN size overflow"))?;
    if values_buf.len() < need {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Truncated PLAIN page buffer: {} < {need}",
            values_buf.len()
        ))));
    }
    Ok(())
}

pub(super) fn decode_plain_or_rle_page(
    parsed: &ParsedDataPage<'_>,
    dt: &DataType,
    col_meta: &ColumnChunkMetaData,
    rle_buf: &mut Vec<u32>,
) -> exn::Result<Vector, IoError> {
    let dense = if parsed.encoding == Encoding::RLE {
        decode_rle_bool_values(parsed.values_buf, parsed.non_null_count, rle_buf)?
    } else {
        decode_plain_values(parsed.values_buf, parsed.non_null_count, dt, col_meta)?
    };
    match &parsed.valid_bm {
        None => Ok(dense),
        Some(bm) => expand_plain_with_nulls(&dense, bm, parsed.page_rows, dt),
    }
}

pub(super) fn flush_typed_sink(
    typed_sink: &mut Option<TypedSink>,
    plain_pieces: &mut Vec<Vector>,
    dt: &DataType,
) {
    if let Some(sink) = typed_sink.take() {
        if sink.len() > 0 {
            plain_pieces.push(sink.finish(None, dt));
        }
    }
}

pub(super) fn concat_pieces(
    mut pieces: Vec<Vector>,
    dt: &DataType,
) -> exn::Result<Vector, IoError> {
    if pieces.len() == 1 {
        Ok(pieces.pop().unwrap())
    } else {
        let refs: Vec<&Vector> = pieces.iter().collect();
        Vector::concat(dt, &refs).map_err(IoError::from_vector)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn repeated_long_dictionary_values_share_one_payload() {
        let text = "a repeated non-inline UTF-8 value 🪲";
        let mut bytes = Vec::from((text.len() as u32).to_le_bytes());
        bytes.extend_from_slice(text.as_bytes());
        let dict = DictionaryValues::Bytes {
            buf: DictBytes::Chunk(&bytes),
            offsets: vec![bytes.len() as u32],
        };
        let mut ids = [0; 257];
        let result = dict.take(&ids, &DataType::Utf8, &[]).unwrap();
        assert_eq!(result.get_scalar(256), ScalarValue::Utf8(text.into()));
        let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = result else {
            panic!("expected string views")
        };
        assert_eq!(buffers.iter().map(|b| b.len()).sum::<usize>(), text.len());
        ids[144] = 1;
        assert!(dict.take(&ids, &DataType::Utf8, &[]).is_err());
    }

    #[test]
    fn expand_plain_with_nulls_shares_utf8_buffers_and_rejects_short_values() {
        let long = "long_non_inline_string_payload_for_zero_copy_scatter";
        let mut sb = StringViewBuilder::with_capacity(2);
        sb.try_append_str("tiny").unwrap();
        sb.try_append_str(long).unwrap();
        let dense = Vector::Flat(sb.finish());

        let mut valid = MutableBitmap::new_all_unset(4);
        valid.set(1);
        valid.set(3);
        let valid_bm = valid.freeze();
        let expanded = expand_plain_with_nulls(&dense, &valid_bm, 4, &DataType::Utf8).unwrap();
        assert_eq!(expanded.get_scalar(0), ScalarValue::Null(DataType::Utf8));
        assert_eq!(expanded.get_scalar(1), ScalarValue::Utf8("tiny".into()));
        assert_eq!(expanded.get_scalar(2), ScalarValue::Null(DataType::Utf8));
        assert_eq!(expanded.get_scalar(3), ScalarValue::Utf8(long.into()));

        // Valid bitmap with more set bits than dense values must return an error instead of
        // panicking.
        let mut too_many = MutableBitmap::new_all_set(3);
        too_many.set(0);
        assert!(expand_plain_with_nulls(&dense, &too_many.freeze(), 3, &DataType::Utf8).is_err());
    }

    #[test]
    fn expand_plain_with_nulls_preserves_logical_types_and_checks_boolean_len() {
        use parquet::schema::parser::parse_message_type;
        use parquet::schema::types::SchemaDescriptor;

        let ty = parse_message_type(
            "message root { OPTIONAL INT32 d; OPTIONAL INT64 ts; OPTIONAL INT64 dec; }",
        )
        .unwrap();
        let desc = Arc::new(SchemaDescriptor::new(Arc::new(ty)));
        let col = |i| {
            ColumnChunkMetaData::builder(desc.column(i))
                .build()
                .unwrap()
        };
        let mut valid = MutableBitmap::new_all_unset(4);
        valid.set(0);
        valid.set(2);
        let valid_bm = valid.freeze();

        let date_bytes: Vec<u8> = [100_i32, 200]
            .into_iter()
            .flat_map(i32::to_le_bytes)
            .collect();
        let date_dense = decode_plain_values(&date_bytes, 2, &DataType::Date32, &col(0)).unwrap();
        let date_out =
            expand_plain_with_nulls(&date_dense, &valid_bm, 4, &DataType::Date32).unwrap();
        assert_eq!(date_out.data_type(), DataType::Date32);
        assert_eq!(date_out.get_scalar(0), ScalarValue::Date32(100));
        assert_eq!(date_out.get_scalar(1), ScalarValue::Null(DataType::Date32));
        assert_eq!(date_out.get_scalar(2), ScalarValue::Date32(200));

        let ts_bytes: Vec<u8> = [1_000_i64, 2_000]
            .into_iter()
            .flat_map(i64::to_le_bytes)
            .collect();
        let ts_dense =
            decode_plain_values(&ts_bytes, 2, &DataType::TimestampMicros, &col(1)).unwrap();
        let ts_out =
            expand_plain_with_nulls(&ts_dense, &valid_bm, 4, &DataType::TimestampMicros).unwrap();
        assert_eq!(ts_out.data_type(), DataType::TimestampMicros);
        assert_eq!(ts_out.get_scalar(2), ScalarValue::TimestampMicros(2_000));

        let dec_dt = DataType::Decimal(10, 2);
        let dec_bytes: Vec<u8> = [1234_i64, 5678]
            .into_iter()
            .flat_map(i64::to_le_bytes)
            .collect();
        let dec_dense = decode_plain_values(&dec_bytes, 2, &dec_dt, &col(2)).unwrap();
        let dec_out = expand_plain_with_nulls(&dec_dense, &valid_bm, 4, &dec_dt).unwrap();
        assert_eq!(dec_out.data_type(), dec_dt);
        assert_eq!(dec_out.get_scalar(0), ScalarValue::Decimal128(1234, 10, 2));
        assert_eq!(dec_out.get_scalar(1), ScalarValue::Null(dec_dt.clone()));
        assert_eq!(dec_out.get_scalar(2), ScalarValue::Decimal128(5678, 10, 2));

        // Type mismatch must error rather than silently emitting the wrong logical variant.
        assert!(expand_plain_with_nulls(&date_dense, &valid_bm, 4, &DataType::Int32).is_err());

        // Short Boolean dense values must error instead of panicking on out-of-bounds bit read.
        let mut short_bool = MutableBitmap::new_all_set(1);
        short_bool.set(0);
        let bool_dense = Vector::Flat(FlatVector::Boolean {
            values: short_bool.freeze(),
            nulls: None,
            len: 1,
        });
        assert!(expand_plain_with_nulls(&bool_dense, &valid_bm, 4, &DataType::Boolean).is_err());
    }

    #[test]
    fn chunk_page_cursor_handles_offset_index_gaps_late_dict_and_empty_pages() {
        use parquet::schema::parser::parse_message_type;
        use parquet::schema::types::SchemaDescriptor;

        fn push_zigzag_i32(out: &mut Vec<u8>, v: i32) {
            let mut u = ((v << 1) ^ (v >> 31)) as u32;
            loop {
                let mut b = (u & 0x7F) as u8;
                u >>= 7;
                if u != 0 {
                    b |= 0x80;
                }
                out.push(b);
                if u == 0 {
                    break;
                }
            }
        }
        fn push_data_v1_page(out: &mut Vec<u8>, num_values: i32, payload: &[u8]) {
            let len = payload.len() as i32;
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, 0); // DATA_PAGE
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, len);
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, len);
            out.push((2 << 4) | 12); // field 5 = DataPageHeader
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, num_values);
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, 0); // PLAIN
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, 3); // RLE def
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, 3); // RLE rep
            out.push(0); // end DataPageHeader
            out.push(0); // end PageHeader
            out.extend_from_slice(payload);
        }
        fn push_dict_page(out: &mut Vec<u8>, num_values: i32, payload: &[u8]) {
            let len = payload.len() as i32;
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, 2); // DICTIONARY_PAGE
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, len);
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, len);
            out.push((4 << 4) | 12); // field 7 = DictionaryPageHeader
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, num_values);
            out.push((1 << 4) | 5);
            push_zigzag_i32(out, 0); // PLAIN
            out.push(0); // end DictionaryPageHeader
            out.push(0); // end PageHeader
            out.extend_from_slice(payload);
        }

        let ty = parse_message_type("message root { REQUIRED INT32 k; }").unwrap();
        let desc = Arc::new(SchemaDescriptor::new(Arc::new(ty)));
        let col_meta = ColumnChunkMetaData::builder(desc.column(0))
            .build()
            .unwrap();
        let rg_meta = RowGroupMetaData::builder(desc)
            .set_num_rows(100)
            .set_column_metadata(vec![col_meta.clone()])
            .build()
            .unwrap();

        // 1) Empty data page (0 rows), then data page (3 rows), then late dict page, then data page
        //    (2 rows).
        let mut buf = Vec::new();
        push_data_v1_page(&mut buf, 0, &[]);
        push_data_v1_page(&mut buf, 3, &[0u8; 12]);
        push_dict_page(&mut buf, 2, &[0u8; 8]);
        push_data_v1_page(&mut buf, 2, &[0u8; 8]);

        let len = buf.len() as u64;
        let chunk = ColumnChunkSlice::from_bytes(Bytes::from(buf), 0, len);
        let mut cursor =
            ChunkPageCursor::new(&chunk, &rg_meta, &col_meta, 0, 0..5, None, DictMode::Defer)
                .unwrap()
                .unwrap();
        let PageStep::Data(first) = cursor.next_step().unwrap() else {
            panic!("expected first non-empty data page");
        };
        assert_eq!((first.page_row_base, first.page_rows), (0, 3));
        assert!(cursor.take_pending_dict().is_none());
        let PageStep::Data(second) = cursor.next_step().unwrap() else {
            panic!("expected second data page after late dictionary");
        };
        assert_eq!((second.page_row_base, second.page_rows), (3, 2));
        assert_eq!(cursor.take_pending_dict().unwrap().num_values, 2);
        assert!(matches!(cursor.next_step().unwrap(), PageStep::Done));

        // 2) OffsetIndex with a gap (pages at 10..13 and 50..52) aligns page_row_base across gaps.
        let mut gapped = Vec::new();
        push_data_v1_page(&mut gapped, 3, &[0u8; 12]);
        push_data_v1_page(&mut gapped, 2, &[0u8; 8]);
        let gapped_len = gapped.len() as u64;
        let indexed = ColumnChunkSlice::from_bytes(Bytes::from(gapped), 0, gapped_len)
            .with_indexed_rows(vec![10..13, 50..52]);
        let mut cursor = ChunkPageCursor::new(
            &indexed,
            &rg_meta,
            &col_meta,
            0,
            40..60,
            None,
            DictMode::Skip,
        )
        .unwrap()
        .unwrap();
        let PageStep::Data(p) = cursor.next_step().unwrap() else {
            panic!("expected gapped page at 50..52");
        };
        assert_eq!((p.page_row_base, p.ov_start, p.ov_end), (50, 50, 52));
        assert!(matches!(cursor.next_step().unwrap(), PageStep::Done));
    }
}
