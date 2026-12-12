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
use std::sync::atomic::Ordering;

use bytes::Bytes;
use exn::Result;
use goose_ir::ErrorCode;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;

use super::GooseMorsel;
use super::GooseTableSource;
use super::SharedColMeta;
use super::prefetch::PAGE_DICT_MASK_SLOT;
use super::prefetch::check_coalesce_whole_col;
use super::prefetch::slice_coalesced_paged_col;
use super::prefetch::verified_page_dict_mask;
use super::prefetch::wanted_page_dict_mask;
use crate::IoError;
use crate::goose_db::fsst::FsstTable;
use crate::goose_db::paged::PageCodec;
use crate::goose_db::paged::PageDecodeScratch;
use crate::goose_db::paged::PageEncoding;
use crate::goose_db::paged::PageIndex;
use crate::goose_db::paged::PagedColumnMeta;
use crate::goose_db::paged::V2PageDecompressor;
use crate::goose_db::paged::V2StripeDecomp;
use crate::goose_db::paged::decode_dict_vector;
use crate::goose_db::paged::decode_sub_block_raw;
use crate::goose_db::paged::decode_v2_page;
use crate::goose_db::paged::decode_v2_page_selected;
use crate::goose_db::paged::decode_v2_plain_bytes_owned;
use crate::goose_db::paged::decode_v2_sub_blocks;
use crate::goose_db::paged::eval_v2_page_predicates;
use crate::goose_db::paged::page_pruned_by_predicates;
use crate::goose_db::paged::precompute_dict_pred_mask;
use crate::goose_db::skip_index::pages_with_selected_codes;
use crate::goose_db::skip_index::predicates_reject_nulls;
use crate::goose_db::stripe::BlockSpan;
use crate::goose_db::stripe::ColumnChunkMeta;
use crate::goose_db::stripe::READ_BATCH_ROWS;

impl GooseTableSource {
    pub(super) fn read_v2_stripe_streaming(
        &self,
        morsel: &GooseMorsel,
        columns: &[ColumnChunkMeta],
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
    ) -> Result<(), IoError> {
        if morsel.location != self.location {
            exn::bail!(IoError::data_corruption(
                "Goose morsel belongs to another database"
            ));
        }
        struct GooseMorselReleaseGuard<'a>(&'a GooseMorsel);
        impl Drop for GooseMorselReleaseGuard<'_> {
            fn drop(&mut self) {
                self.0.release_resources();
            }
        }
        let _release_guard = GooseMorselReleaseGuard(morsel);
        // Fetch any cross-stripe prefetched slices BEFORE acquiring `shared_meta` lock so
        // waiting on an in-flight S3 GET never stalls sibling sub-stripe morsels.
        let prefetched_chunks = match morsel.prefetch() {
            Some(ticket) => ticket.try_get_chunks()?,
            None => None,
        };
        let col_count = columns.len();
        if col_count == 0 {
            if morsel.num_rows > 0 {
                let batch = RowVector::new_with_rows(
                    morsel.output_schema.clone(),
                    Vec::new(),
                    morsel.num_rows,
                )
                .map_err(IoError::from_vector)?;
                crate::table_source::emit_window(batch, batch_size.max(1), on_batch)?;
            }
            return Ok(());
        }

        let budget = ScanByteBudget::current();
        let mut charged = 0usize;
        let page_range_opt = morsel.page_range;
        let charge_col = |chunk: &ColumnChunkMeta, charged: &mut usize| -> Result<(), IoError> {
            let eff = chunk.effective_bytes();
            let per_page = eff.div_ceil(u64::from(chunk.paged.page_count.max(1)));
            let total_need_u64 = match page_range_opt {
                Some((s, e)) => per_page
                    .saturating_mul((e.saturating_sub(s)) as u64)
                    .min(eff),
                None => eff,
            };
            let window_need_u64 = per_page;
            let total_need = usize::try_from(total_need_u64)
                .ok()
                .ok_or_else(|| IoError::overflow("Goose column exceeds addressable size"))?;
            let window_need = usize::try_from(window_need_u64)
                .ok()
                .ok_or_else(|| IoError::overflow("Goose column exceeds addressable size"))?;
            if window_need > max_window_bytes.saturating_sub(*charged) {
                exn::bail!(IoError::new(
                    ErrorCode::MemoryLimitExceeded,
                    "Goose stripe exceeds scan memory window"
                ));
            }
            budget.charge(total_need)?;
            *charged += window_need;
            Ok(())
        };

        struct V2ColMeta {
            shared: Arc<SharedColMeta>,
            decomp: V2PageDecompressor,
            prefetched_data: Option<Bytes>,
        }
        let mut col_metas: Vec<Option<V2ColMeta>> = (0..col_count).map(|_| None).collect();
        let pred_col_set: Vec<bool> = {
            let mut s = vec![false; col_count];
            for st in &morsel.stages {
                s[st.local_col] = true;
            }
            s
        };
        let is_unfiltered = morsel.stages.is_empty();
        let mut raw_idx: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_dict: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_fsst: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_zdict: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_data: Vec<Option<Bytes>> = vec![None; col_count];
        let mut raw_masks: Vec<Option<Bytes>> = vec![None; col_count];
        let mut page_row_starts: Vec<(usize, usize)> = Vec::new();
        let register_page_layout =
            |page_row_starts: &mut Vec<(usize, usize)>, index: &PageIndex| -> Result<(), IoError> {
                if page_row_starts.is_empty() {
                    let mut row_cursor = 0usize;
                    page_row_starts.reserve(index.pages.len());
                    for entry in &index.pages {
                        page_row_starts.push((row_cursor, entry.num_rows as usize));
                        row_cursor += entry.num_rows as usize;
                    }
                    if row_cursor != morsel.num_rows {
                        exn::bail!(IoError::data_corruption(
                            "Goose page row counts do not sum to stripe num_rows"
                        ));
                    }
                } else if index.pages.len() != page_row_starts.len()
                    || index.pages.iter().zip(page_row_starts.iter()).any(
                        |(entry, &(_, expected_rows))| entry.num_rows as usize != expected_rows,
                    )
                {
                    exn::bail!(IoError::data_corruption(
                        "Mismatched Goose page layout across columns"
                    ));
                }
                Ok(())
            };

        let prefetched_data_for = |col_i: usize, p: &PagedColumnMeta| -> Option<Bytes> {
            let orig_col = morsel.needed_cols[col_i];
            let slice = prefetched_chunks.as_ref()?.get(&orig_col)?;
            let dl = usize::try_from(p.data_len).ok()?;
            (dl <= slice.data().len()).then(|| slice.data().slice(0..dl))
        };

        if let Some(shared_stripe) = morsel.shared_meta.as_ref() {
            let initial_cols: Vec<usize> = (0..col_count)
                .filter(|&i| is_unfiltered || pred_col_set[i])
                .collect();
            for (i, shared) in self.load_shared_v2_col_metas_mapped(
                shared_stripe,
                &initial_cols,
                &morsel.needed_cols,
                columns,
                &morsel.schema,
                &morsel.stages,
                is_unfiltered,
                prefetched_chunks.as_deref(),
            )? {
                register_page_layout(&mut page_row_starts, &shared.index)?;
                let decomp = V2PageDecompressor::new(shared.raw_zdict.as_deref())?;
                let prefetched_data = shared
                    .prefetched_data
                    .clone()
                    .or_else(|| prefetched_data_for(i, &columns[i].paged));
                col_metas[i] = Some(V2ColMeta {
                    shared,
                    decomp,
                    prefetched_data,
                });
            }
        } else {
            let mut meta_ranges: Vec<(u64, usize)> = Vec::new();
            // kind: 0=page_index, 1=dict, 2=fsst, 3=zstd_dict, 4=whole_contiguous_column,
            // PAGE_DICT_MASK_SLOT=page-level dictionary bitmap
            let mut meta_slots: Vec<(usize, u8, Option<BlockSpan>)> = Vec::new();
            for (i, chunk) in columns.iter().enumerate() {
                let p = &chunk.paged;
                if !is_unfiltered && !pred_col_set[i] {
                    continue;
                }
                let orig_col = morsel.needed_cols[i];
                if let Some(pre_slice) = prefetched_chunks.as_ref().and_then(|m| m.get(&orig_col)) {
                    let (data, idx, dict, fsst, zdict) =
                        slice_coalesced_paged_col(p, pre_slice.data())?;
                    raw_data[i] = Some(data);
                    raw_idx[i] = Some(idx);
                    raw_dict[i] = dict;
                    raw_fsst[i] = fsst;
                    raw_zdict[i] = zdict.map(|b| Bytes::copy_from_slice(&b));
                    self.scan_metrics
                        .bytes_read
                        .fetch_add(pre_slice.data().len() as u64, Ordering::Relaxed);
                    continue;
                }
                let allow_coalesce = morsel.page_range.is_none()
                    && (is_unfiltered || (p.page_count == 1 && p.data_len <= (4 << 20)));
                if let Some(contiguous_len) = check_coalesce_whole_col(p).filter(|_| allow_coalesce)
                {
                    meta_ranges.push((p.data_offset, contiguous_len));
                    meta_slots.push((i, 4, None));
                } else {
                    // Push metadata spans in on-disk order (dict -> fsst -> zstd_dict ->
                    // page_index) so read_ranges_coalesced merges them into a single local pread.
                    if let Some(d) = p.dict {
                        meta_ranges.push((d.offset, d.compressed_len as usize));
                        meta_slots.push((i, 1, Some(d)));
                    }
                    if let Some(f) = p.fsst {
                        meta_ranges.push((f.offset, f.compressed_len as usize));
                        meta_slots.push((i, 2, Some(f)));
                    }
                    if let Some(z) = p.zstd_dict {
                        meta_ranges.push((z.offset, z.compressed_len as usize));
                        meta_slots.push((i, 3, Some(z)));
                    }
                    meta_ranges.push((p.page_index.offset, p.page_index.compressed_len as usize));
                    meta_slots.push((i, 0, Some(p.page_index)));
                }
                // The bitmap immediately follows `page_index`, contiguous with `[dict ..
                // page_index]` so a filtered scan fetches all three in one range
                // read without bridging other columns.
                if let Some(m) = wanted_page_dict_mask(chunk, i, &morsel.stages) {
                    meta_ranges.push((m.offset, m.compressed_len as usize));
                    meta_slots.push((i, PAGE_DICT_MASK_SLOT, Some(m)));
                }
            }
            if !meta_ranges.is_empty() {
                let (meta_bytes, meta_read_bytes) = self.reader.read_ranges_coalesced_with_gap(
                    &self.location,
                    &meta_ranges,
                    self.coalesce_gap(false),
                )?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(meta_read_bytes, Ordering::Relaxed);

                for ((col_i, kind, span), bytes) in meta_slots.into_iter().zip(meta_bytes) {
                    if kind == PAGE_DICT_MASK_SLOT {
                        raw_masks[col_i] = verified_page_dict_mask(span.as_ref(), bytes);
                    } else if kind == 4 {
                        let p = &columns[col_i].paged;
                        let (data, idx, dict, fsst, zdict) = slice_coalesced_paged_col(p, &bytes)?;
                        raw_data[col_i] = Some(data);
                        raw_idx[col_i] = Some(idx);
                        raw_dict[col_i] = dict;
                        raw_fsst[col_i] = fsst;
                        raw_zdict[col_i] = zdict;
                    } else {
                        span.as_ref().unwrap().verify(&bytes)?;
                        match kind {
                            0 => raw_idx[col_i] = Some(bytes),
                            1 => raw_dict[col_i] = Some(bytes),
                            2 => raw_fsst[col_i] = Some(bytes),
                            3 => raw_zdict[col_i] = Some(bytes),
                            _ => {}
                        }
                    }
                }
            }

            for (i, chunk) in columns.iter().enumerate() {
                if raw_idx[i].is_none() {
                    continue;
                }
                {
                    let p = &chunk.paged;
                    let field = morsel.schema.field(i);
                    let narrow_dec = p.is_narrow_decimal(&field.data_type);
                    let idx_bytes = raw_idx[i].as_ref().unwrap();
                    let index = PageIndex::decode(idx_bytes, p.page_count, p.data_len)?;
                    register_page_layout(&mut page_row_starts, &index)?;
                    let dict = match &raw_dict[i] {
                        Some(b) => Some(decode_dict_vector(b, &field.data_type, narrow_dec)?),
                        None => None,
                    };
                    let fsst = match &raw_fsst[i] {
                        Some(b) => Some(Arc::new(FsstTable::deserialize(b)?)),
                        None => None,
                    };
                    let raw_z = raw_zdict[i].take();
                    let decomp = V2PageDecompressor::new(raw_z.as_deref())?;
                    col_metas[i] = Some(V2ColMeta {
                        shared: Arc::new(SharedColMeta {
                            index,
                            dict,
                            fsst,
                            raw_zdict: raw_z,
                            narrow_decimal_i64: narrow_dec,
                            prefetched_data: None,
                            page_dict_masks: raw_masks[i].take(),
                        }),
                        decomp,
                        prefetched_data: raw_data[i].take(),
                    });
                }
            }
        }
        let page_count = page_row_starts.len();
        if page_count == 0 {
            return Ok(());
        }
        let (p_start, p_end) = match morsel.page_range {
            Some((s, e)) => (s.min(page_count), e.min(page_count)),
            None => (0, page_count),
        };
        if p_start >= p_end {
            return Ok(());
        }
        let assigned_pages = p_end - p_start;
        self.scan_metrics
            .total_pages
            .fetch_add(assigned_pages as u64, Ordering::Relaxed);

        // Exact per-code predicate results for dictionary columns, one per predicate entry. When
        // the column's metadata load brought its page-level dictionary bitmap and the predicates
        // reject NULL, `DictBitPack` pages that hold no selected code are skipped before they are
        // read.
        let mut pred_dict_masks: Vec<Option<Vec<bool>>> = Vec::with_capacity(morsel.stages.len());
        let mut pred_dict_pages: Vec<Option<Vec<bool>>> = Vec::with_capacity(morsel.stages.len());
        for stage in &morsel.stages {
            let col_idx = &stage.local_col;
            let preds = &stage.preds;
            let meta = col_metas[*col_idx].as_ref();
            let dict_mask = match meta.and_then(|m| m.shared.dict.as_ref()) {
                Some(dv) => precompute_dict_pred_mask(dv, preds)?,
                None => None,
            };
            let pages = match (
                meta,
                dict_mask.as_deref(),
                meta.and_then(|m| m.shared.page_dict_masks.as_deref()),
            ) {
                (Some(meta), Some(mask), Some(bitmap)) if predicates_reject_nulls(preds) => {
                    pages_with_selected_codes(bitmap, mask, meta.shared.index.pages.len())
                }
                _ => None,
            };
            pred_dict_masks.push(dict_mask);
            pred_dict_pages.push(pages);
        }

        let mut surviving_pages: Vec<usize> = Vec::with_capacity(assigned_pages);
        for p_idx in p_start..p_end {
            let mut pruned = false;
            for (entry_idx, stage) in morsel.stages.iter().enumerate() {
                let col_idx = &stage.local_col;
                let preds = &stage.preds;
                if let Some(meta) = &col_metas[*col_idx] {
                    let page = &meta.shared.index.pages[p_idx];
                    let no_selected_code = page.encoding == PageEncoding::DictBitPack
                        && pred_dict_pages[entry_idx]
                            .as_ref()
                            .is_some_and(|pages| !pages[p_idx]);
                    if no_selected_code
                        || page_pruned_by_predicates(
                            page,
                            &morsel.schema.field(*col_idx).data_type,
                            preds,
                        )
                    {
                        pruned = true;
                        break;
                    }
                }
            }
            if !pruned {
                surviving_pages.push(p_idx);
            }
        }
        let zm_pruned = (assigned_pages - surviving_pages.len()) as u64;
        if zm_pruned > 0 {
            self.scan_metrics
                .pruned_pages
                .fetch_add(zm_pruned, Ordering::Relaxed);
        }
        if surviving_pages.is_empty() {
            return Ok(());
        }

        struct PooledStripeState<'a> {
            pool: &'a parking_lot::Mutex<Vec<(PageDecodeScratch, V2StripeDecomp)>>,
            state: Option<(PageDecodeScratch, V2StripeDecomp)>,
        }
        impl Drop for PooledStripeState<'_> {
            fn drop(&mut self) {
                if let Some(st) = self.state.take() {
                    self.pool.lock().push(st);
                }
            }
        }
        let mut pooled = PooledStripeState {
            pool: &self.scratch_pool,
            state: Some(
                self.scratch_pool
                    .lock()
                    .pop()
                    .unwrap_or_else(|| (PageDecodeScratch::new(), V2StripeDecomp::new())),
            ),
        };
        let (scratch, decomp_ctx) = pooled.state.as_mut().unwrap();
        let projected_set: Vec<bool> = {
            let mut s = vec![false; col_count];
            for &p in &morsel.projection {
                s[p] = true;
            }
            s
        };

        // Fast Path A: Unfiltered full scan — single coalesced read across adjacent columns
        // covering only this morsel's assigned page range `[p_start..p_end)`.
        if is_unfiltered {
            for chunk in columns {
                charge_col(chunk, &mut charged)?;
            }
            let mut col_data: Vec<Option<Bytes>> = vec![None; col_count];
            let mut col_base_off: Vec<usize> = vec![0; col_count];
            let mut data_ranges: Vec<(u64, usize)> = Vec::new();
            let mut data_cols: Vec<usize> = Vec::new();
            for (i, chunk) in columns.iter().enumerate() {
                if let Some(meta) = &mut col_metas[i] {
                    if let Some(pre) = meta.prefetched_data.take() {
                        col_data[i] = Some(pre);
                    } else {
                        let p = &chunk.paged;
                        if morsel.page_range.is_some() {
                            let mut min_off = usize::MAX;
                            let mut max_end = 0usize;
                            for entry in &meta.shared.index.pages[p_start..p_end] {
                                let s = entry.rel_offset as usize;
                                let e = s + entry.compressed_len as usize;
                                min_off = min_off.min(s);
                                max_end = max_end.max(e);
                            }
                            col_base_off[i] = min_off;
                            data_ranges.push((p.data_offset + min_off as u64, max_end - min_off));
                            data_cols.push(i);
                        } else {
                            data_ranges.push((p.data_offset, p.data_len as usize));
                            data_cols.push(i);
                        }
                    }
                }
            }
            if !data_ranges.is_empty() {
                let gap = self.coalesce_gap(morsel.page_range.is_some());
                let (chunks, read_bytes) = self.reader.read_ranges_coalesced_with_gap(
                    &self.location,
                    &data_ranges,
                    gap,
                )?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(read_bytes, Ordering::Relaxed);
                for (i, bytes) in data_cols.into_iter().zip(chunks) {
                    col_data[i] = Some(bytes);
                }
            }

            for (p_idx, &(_, p_rows)) in
                page_row_starts.iter().enumerate().take(p_end).skip(p_start)
            {
                let mut page_vecs: Vec<Option<Arc<goose_vector::Vector>>> = vec![None; col_count];
                for i in 0..col_count {
                    if let Some(meta) = &mut col_metas[i] {
                        let entry = &meta.shared.index.pages[p_idx];
                        let buf = col_data[i].as_ref().unwrap();
                        let s = entry.rel_offset as usize - col_base_off[i];
                        let e = s + entry.compressed_len as usize;
                        let slice = &buf[s..e];
                        if crc32fast::hash(slice) != entry.crc32 {
                            exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
                        }
                        let field = morsel.schema.field(i);
                        let vec = if entry.encoding == PageEncoding::SubBlocks {
                            decode_v2_sub_blocks(
                                slice,
                                entry,
                                field,
                                &mut meta.decomp,
                                decomp_ctx,
                                scratch,
                            )?
                        } else if entry.encoding == PageEncoding::Plain
                            && matches!(
                                field.data_type,
                                goose_ir::DataType::Utf8 | goose_ir::DataType::Binary
                            )
                            && entry.codec != PageCodec::None
                        {
                            let owned = meta.decomp.decompress_owned(
                                slice,
                                entry.uncompressed_len as usize,
                                entry.codec,
                                decomp_ctx,
                            )?;
                            decode_v2_plain_bytes_owned(owned, p_rows, &field.data_type, scratch)?
                        } else {
                            let raw = meta.decomp.decompress(
                                slice,
                                entry.uncompressed_len as usize,
                                entry.codec,
                                decomp_ctx,
                            )?;
                            decode_v2_page(
                                raw,
                                entry,
                                field,
                                meta.shared.narrow_decimal_i64,
                                meta.shared.dict.as_ref(),
                                meta.shared.fsst.as_deref(),
                                scratch,
                            )?
                        };
                        if !field.nullable
                            && vec.may_have_nulls()
                            && (0..p_rows).any(|r| vec.is_null(r))
                        {
                            exn::bail!(IoError::data_corruption(
                                "Invalid null in a nonnullable Goose column"
                            ));
                        }
                        page_vecs[i] = Some(Arc::new(vec));
                    } else {
                        exn::bail!(IoError::internal("Missing Goose column page metadata"));
                    }
                }
                let cols = morsel
                    .projection
                    .iter()
                    .map(|&i| page_vecs[i].as_ref().unwrap().clone())
                    .collect();
                let batch = RowVector::new_with_rows(morsel.output_schema.clone(), cols, p_rows)
                    .map_err(IoError::from_vector)?;
                if !crate::table_source::emit_window(batch, batch_size.max(1), on_batch)? {
                    return Ok(());
                }
            }
            return Ok(());
        }

        // Fast Path B: Filtered scan with page-level late materialization & FSST/Dict pushdown.
        type ActiveV2Page = (
            usize,
            Option<goose_vector::SelectivityVector>,
            Vec<Option<Arc<goose_vector::Vector>>>,
        );
        let mut active_pages: Vec<ActiveV2Page> = surviving_pages
            .into_iter()
            .map(|p_idx| (p_idx, None, vec![None; col_count]))
            .collect();

        let mut evaluated_col = vec![false; col_count];
        for (entry_idx, stage) in morsel.stages.iter().enumerate() {
            let col_idx = &stage.local_col;
            let preds = &stage.preds;
            evaluated_col[*col_idx] = true;
            if active_pages.is_empty() {
                return Ok(());
            }
            let Some(meta) = &mut col_metas[*col_idx] else {
                exn::bail!(IoError::internal("Missing Goose column page metadata"));
            };
            // The stripe dictionary answers the predicates once. When no dictionary value
            // passes, no row of a `DictBitPack` page and no row of an all-NULL page can pass
            // either (every mask predicate rejects NULL), so drop those pages before charging
            // or reading anything.
            let dict_mask = pred_dict_masks[entry_idx].take();
            if dict_mask.as_deref().is_some_and(|m| !m.iter().any(|&b| b)) {
                let pages = &meta.shared.index.pages;
                let before = active_pages.len();
                active_pages.retain(|(p_idx, _, _)| {
                    let entry = &pages[*p_idx];
                    entry.encoding != PageEncoding::DictBitPack && entry.null_count < entry.num_rows
                });
                self.scan_metrics
                    .pruned_pages
                    .fetch_add((before - active_pages.len()) as u64, Ordering::Relaxed);
                if active_pages.is_empty() {
                    return Ok(());
                }
            }
            charge_col(&columns[*col_idx], &mut charged)?;
            let paged_meta = &columns[*col_idx].paged;
            let page_bytes: Vec<Bytes> = if let Some(pre) = &meta.prefetched_data {
                active_pages
                    .iter()
                    .map(|(p_idx, _, _)| {
                        let e = &meta.shared.index.pages[*p_idx];
                        let s = e.rel_offset as usize;
                        pre.slice(s..s + e.compressed_len as usize)
                    })
                    .collect()
            } else {
                let ranges: Vec<(u64, usize)> = active_pages
                    .iter()
                    .map(|(p_idx, _, _)| {
                        let e = &meta.shared.index.pages[*p_idx];
                        (
                            paged_meta.data_offset + u64::from(e.rel_offset),
                            e.compressed_len as usize,
                        )
                    })
                    .collect();
                let gap = self.coalesce_gap(morsel.page_range.is_some());
                let (bytes, read_bytes) =
                    self.reader
                        .read_ranges_coalesced_with_gap(&self.location, &ranges, gap)?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(read_bytes, Ordering::Relaxed);
                bytes
            };

            let field = morsel.schema.field(*col_idx);
            let need_out = projected_set[*col_idx];
            let mut next_active = Vec::with_capacity(active_pages.len());
            for ((p_idx, cur_sel, mut decoded_cols), bytes) in
                active_pages.into_iter().zip(page_bytes)
            {
                let entry = &meta.shared.index.pages[p_idx];
                if crc32fast::hash(&bytes) != entry.crc32 {
                    exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
                }
                let (sel, opt_vec) = if entry.encoding == PageEncoding::SubBlocks {
                    let vec = decode_v2_sub_blocks(
                        &bytes,
                        entry,
                        field,
                        &mut meta.decomp,
                        decomp_ctx,
                        scratch,
                    )?;
                    let sel = crate::parquet_decoder::eval_early_predicates(
                        preds,
                        &vec,
                        cur_sel.as_ref(),
                    )?;
                    let keep = need_out && sel.active_count() > 0;
                    (sel, keep.then_some(vec))
                } else {
                    let raw = meta.decomp.decompress(
                        &bytes,
                        entry.uncompressed_len as usize,
                        entry.codec,
                        decomp_ctx,
                    )?;
                    eval_v2_page_predicates(
                        raw,
                        entry,
                        field,
                        meta.shared.narrow_decimal_i64,
                        meta.shared.dict.as_ref(),
                        dict_mask.as_deref(),
                        meta.shared.fsst.as_deref(),
                        preds,
                        cur_sel.as_ref(),
                        need_out,
                        scratch,
                    )?
                };
                if sel.active_count() > 0 {
                    if let Some(v) = opt_vec {
                        if !field.nullable
                            && v.may_have_nulls()
                            && (0..entry.num_rows as usize).any(|r| v.is_null(r))
                        {
                            exn::bail!(IoError::data_corruption(
                                "Invalid null in a nonnullable Goose column"
                            ));
                        }
                        decoded_cols[*col_idx] = Some(Arc::new(v));
                    }
                    next_active.push((p_idx, Some(sel), decoded_cols));
                }
            }
            active_pages = next_active;
        }

        if active_pages.is_empty() {
            return Ok(());
        }

        // Late materialization for remaining projected payload columns.
        // When >= 50% of pages survive, coalesce each contiguous `[data..page_index]` column
        // into one read so adjacent projected columns merge into a single large `pread`.
        let payload_cols: Vec<usize> = (0..col_count)
            .filter(|&i| projected_set[i] && !evaluated_col[i])
            .collect();
        if let Some(shared_stripe) = morsel.shared_meta.as_ref() {
            let mut missing_payload = Vec::new();
            for &col_idx in &payload_cols {
                charge_col(&columns[col_idx], &mut charged)?;
                if col_metas[col_idx].is_none() {
                    missing_payload.push(col_idx);
                }
            }
            if !missing_payload.is_empty() {
                for (col_idx, shared) in self.load_shared_v2_col_metas_mapped(
                    shared_stripe,
                    &missing_payload,
                    &morsel.needed_cols,
                    columns,
                    &morsel.schema,
                    &[],
                    false,
                    prefetched_chunks.as_deref(),
                )? {
                    register_page_layout(&mut page_row_starts, &shared.index)?;
                    let decomp = V2PageDecompressor::new(shared.raw_zdict.as_deref())?;
                    let prefetched_data = shared
                        .prefetched_data
                        .clone()
                        .or_else(|| prefetched_data_for(col_idx, &columns[col_idx].paged));
                    col_metas[col_idx] = Some(V2ColMeta {
                        shared,
                        decomp,
                        prefetched_data,
                    });
                }
            }
        } else {
            let coalesce_whole_payload =
                morsel.page_range.is_none() && active_pages.len().saturating_mul(2) >= page_count;
            let mut p_meta_ranges: Vec<(u64, usize)> = Vec::new();
            let mut p_meta_slots: Vec<(usize, u8, Option<BlockSpan>)> = Vec::new();
            for &col_idx in &payload_cols {
                let chunk = &columns[col_idx];
                {
                    let p = &chunk.paged;
                    charge_col(chunk, &mut charged)?;
                    if col_metas[col_idx].is_none() {
                        let orig_col = morsel.needed_cols[col_idx];
                        if let Some(pre_slice) =
                            prefetched_chunks.as_ref().and_then(|m| m.get(&orig_col))
                        {
                            let (data, idx, dict, fsst, zdict) =
                                slice_coalesced_paged_col(p, pre_slice.data())?;
                            raw_data[col_idx] = Some(data);
                            raw_idx[col_idx] = Some(idx);
                            raw_dict[col_idx] = dict;
                            raw_fsst[col_idx] = fsst;
                            raw_zdict[col_idx] = zdict;
                            self.scan_metrics
                                .bytes_read
                                .fetch_add(pre_slice.data().len() as u64, Ordering::Relaxed);
                            continue;
                        }
                        if let Some(contiguous_len) = check_coalesce_whole_col(p)
                            .filter(|_| coalesce_whole_payload && p.data_len <= (4 << 20))
                        {
                            p_meta_ranges.push((p.data_offset, contiguous_len));
                            p_meta_slots.push((col_idx, 4, None));
                        } else {
                            if let Some(d) = p.dict {
                                p_meta_ranges.push((d.offset, d.compressed_len as usize));
                                p_meta_slots.push((col_idx, 1, Some(d)));
                            }
                            if let Some(f) = p.fsst {
                                p_meta_ranges.push((f.offset, f.compressed_len as usize));
                                p_meta_slots.push((col_idx, 2, Some(f)));
                            }
                            if let Some(z) = p.zstd_dict {
                                p_meta_ranges.push((z.offset, z.compressed_len as usize));
                                p_meta_slots.push((col_idx, 3, Some(z)));
                            }
                            p_meta_ranges
                                .push((p.page_index.offset, p.page_index.compressed_len as usize));
                            p_meta_slots.push((col_idx, 0, Some(p.page_index)));
                        }
                    }
                }
            }
            if !p_meta_ranges.is_empty() {
                let (p_bytes, read_b) = self.reader.read_ranges_coalesced_with_gap(
                    &self.location,
                    &p_meta_ranges,
                    self.coalesce_gap(false),
                )?;
                self.scan_metrics
                    .bytes_read
                    .fetch_add(read_b, Ordering::Relaxed);
                for ((col_i, kind, span), bytes) in p_meta_slots.into_iter().zip(p_bytes) {
                    if kind == 4 {
                        let p = &columns[col_i].paged;
                        let (data, idx, dict, fsst, zdict) = slice_coalesced_paged_col(p, &bytes)?;
                        raw_data[col_i] = Some(data);
                        raw_idx[col_i] = Some(idx);
                        raw_dict[col_i] = dict;
                        raw_fsst[col_i] = fsst;
                        raw_zdict[col_i] = zdict;
                    } else {
                        span.as_ref().unwrap().verify(&bytes)?;
                        match kind {
                            0 => raw_idx[col_i] = Some(bytes),
                            1 => raw_dict[col_i] = Some(bytes),
                            2 => raw_fsst[col_i] = Some(bytes),
                            3 => raw_zdict[col_i] = Some(bytes),
                            _ => {}
                        }
                    }
                }
            }
            for &col_idx in &payload_cols {
                if col_metas[col_idx].is_none() && raw_idx[col_idx].is_some() {
                    {
                        let p = &columns[col_idx].paged;
                        let field = morsel.schema.field(col_idx);
                        let narrow_dec = p.is_narrow_decimal(&field.data_type);
                        let index = PageIndex::decode(
                            raw_idx[col_idx].as_ref().unwrap(),
                            p.page_count,
                            p.data_len,
                        )?;
                        register_page_layout(&mut page_row_starts, &index)?;
                        let dict = match &raw_dict[col_idx] {
                            Some(b) => Some(decode_dict_vector(b, &field.data_type, narrow_dec)?),
                            None => None,
                        };
                        let fsst = match &raw_fsst[col_idx] {
                            Some(b) => Some(Arc::new(FsstTable::deserialize(b)?)),
                            None => None,
                        };
                        let raw_z = raw_zdict[col_idx].take();
                        let decomp = V2PageDecompressor::new(raw_z.as_deref())?;
                        col_metas[col_idx] = Some(V2ColMeta {
                            shared: Arc::new(SharedColMeta {
                                index,
                                dict,
                                fsst,
                                raw_zdict: raw_z,
                                narrow_decimal_i64: narrow_dec,
                                prefetched_data: None,
                                page_dict_masks: None,
                            }),
                            decomp,
                            prefetched_data: raw_data[col_idx].take(),
                        });
                    }
                }
            }
        }

        // Gather all non-prefetched payload page (or selective sub-block) reads into ONE
        // coalesced batch call. For `PageEncoding::SubBlocks` pages with selective predicates,
        // read ONLY the sub-block(s) intersecting surviving rows.
        enum PayloadSlotData {
            FullPage(Bytes),
            SubBlocks(Vec<(usize, Bytes)>),
        }
        let mut payload_raw: Vec<Option<Vec<PayloadSlotData>>> =
            (0..col_count).map(|_| None).collect();
        let mut all_p_ranges: Vec<(u64, usize)> = Vec::new();
        // Per-slot plan: `(col_idx, slot_idx, optional_sub_block_idx)`
        let mut range_targets: Vec<(usize, usize, Option<usize>)> = Vec::new();
        for &col_idx in &payload_cols {
            if let Some(meta) = &col_metas[col_idx] {
                if let Some(pre) = &meta.prefetched_data {
                    let slices: Vec<PayloadSlotData> = active_pages
                        .iter()
                        .map(|(p_idx, _, _)| {
                            let e = &meta.shared.index.pages[*p_idx];
                            let s = e.rel_offset as usize;
                            PayloadSlotData::FullPage(pre.slice(s..s + e.compressed_len as usize))
                        })
                        .collect();
                    payload_raw[col_idx] = Some(slices);
                } else {
                    let paged_meta = &columns[col_idx].paged;
                    let mut slots = Vec::with_capacity(active_pages.len());
                    for (slot, (p_idx, sel, _)) in active_pages.iter().enumerate() {
                        let e = &meta.shared.index.pages[*p_idx];
                        let use_selective_sb = e.encoding == PageEncoding::SubBlocks
                            && sel
                                .as_ref()
                                .is_some_and(|s| s.active_count() < e.num_rows as usize);
                        if use_selective_sb {
                            let s = sel.as_ref().unwrap();
                            let mut sb_row_start = 0usize;
                            for (sb_idx, sb) in e.sub_blocks.iter().enumerate() {
                                let sb_rows = sb.num_rows as usize;
                                let any_hit = (sb_row_start..sb_row_start + sb_rows)
                                    .any(|r| s.is_selected(r));
                                if any_hit {
                                    all_p_ranges.push((
                                        paged_meta.data_offset
                                            + u64::from(e.rel_offset)
                                            + u64::from(sb.rel_offset),
                                        sb.compressed_len as usize,
                                    ));
                                    range_targets.push((col_idx, slot, Some(sb_idx)));
                                }
                                sb_row_start += sb_rows;
                            }
                            slots.push(PayloadSlotData::SubBlocks(Vec::new()));
                        } else {
                            all_p_ranges.push((
                                paged_meta.data_offset + u64::from(e.rel_offset),
                                e.compressed_len as usize,
                            ));
                            range_targets.push((col_idx, slot, None));
                            slots.push(PayloadSlotData::FullPage(Bytes::new()));
                        }
                    }
                    payload_raw[col_idx] = Some(slots);
                }
            }
        }
        if !all_p_ranges.is_empty() {
            let gap = self.coalesce_gap(morsel.page_range.is_some());
            let (all_bytes, read_bytes) =
                self.reader
                    .read_ranges_coalesced_with_gap(&self.location, &all_p_ranges, gap)?;
            self.scan_metrics
                .bytes_read
                .fetch_add(read_bytes, Ordering::Relaxed);
            for ((col_idx, slot, sb_opt), bytes) in range_targets.into_iter().zip(all_bytes) {
                let slots = payload_raw[col_idx].as_mut().unwrap();
                match (&mut slots[slot], sb_opt) {
                    (PayloadSlotData::FullPage(dst), None) => *dst = bytes,
                    (PayloadSlotData::SubBlocks(vec), Some(sb_idx)) => vec.push((sb_idx, bytes)),
                    _ => unreachable!("mismatched payload slot kind"),
                }
            }
        }

        let target_batch_rows = batch_size.clamp(1, READ_BATCH_ROWS);
        let mut pending: Vec<RowVector> = Vec::new();
        let mut pending_rows = 0usize;
        let flush_pending = |pending: &mut Vec<RowVector>,
                             pending_rows: &mut usize,
                             on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>|
         -> Result<bool, IoError> {
            if pending.is_empty() {
                return Ok(true);
            }
            let combined = if pending.len() == 1 {
                pending.pop().unwrap()
            } else {
                let b = RowVector::concat(morsel.output_schema.clone(), pending)
                    .map_err(IoError::from_vector)?;
                pending.clear();
                b
            };
            *pending_rows = 0;
            crate::table_source::emit_window(combined, batch_size.max(1), on_batch)
        };

        for (slot, (p_idx, sel, mut decoded_cols)) in active_pages.into_iter().enumerate() {
            let (_, p_rows) = page_row_starts[p_idx];
            if sel.as_ref().is_some_and(|s| s.active_count() == 0) {
                continue;
            }
            let sparse_indices: Option<Vec<u32>> = sel.as_ref().and_then(|s| {
                let active = s.active_count();
                (active < p_rows && active.saturating_mul(4) < p_rows).then(|| s.to_indices())
            });
            for &col_idx in &payload_cols {
                if let Some(meta) = &mut col_metas[col_idx] {
                    let entry = &meta.shared.index.pages[p_idx];
                    let field = morsel.schema.field(col_idx);
                    let vec = match &payload_raw[col_idx].as_ref().unwrap()[slot] {
                        PayloadSlotData::FullPage(bytes) => {
                            if crc32fast::hash(bytes) != entry.crc32 {
                                exn::bail!(IoError::data_corruption("Invalid Goose page checksum"));
                            }
                            let vec = if entry.encoding == PageEncoding::SubBlocks {
                                let full = decode_v2_sub_blocks(
                                    bytes,
                                    entry,
                                    field,
                                    &mut meta.decomp,
                                    decomp_ctx,
                                    scratch,
                                )?;
                                match sparse_indices.as_deref() {
                                    Some(active_rows) => full.take(active_rows),
                                    None => full,
                                }
                            } else if let Some(active_rows) = sparse_indices.as_deref() {
                                let raw = meta.decomp.decompress(
                                    bytes,
                                    entry.uncompressed_len as usize,
                                    entry.codec,
                                    decomp_ctx,
                                )?;
                                decode_v2_page_selected(
                                    raw,
                                    entry,
                                    field,
                                    meta.shared.narrow_decimal_i64,
                                    meta.shared.dict.as_ref(),
                                    meta.shared.fsst.as_deref(),
                                    active_rows,
                                    scratch,
                                )?
                            } else if entry.encoding == PageEncoding::Plain
                                && matches!(
                                    field.data_type,
                                    goose_ir::DataType::Utf8 | goose_ir::DataType::Binary
                                )
                                && entry.codec != PageCodec::None
                            {
                                let owned = meta.decomp.decompress_owned(
                                    bytes,
                                    entry.uncompressed_len as usize,
                                    entry.codec,
                                    decomp_ctx,
                                )?;
                                decode_v2_plain_bytes_owned(
                                    owned,
                                    entry.num_rows as usize,
                                    &field.data_type,
                                    scratch,
                                )?
                            } else {
                                let raw = meta.decomp.decompress(
                                    bytes,
                                    entry.uncompressed_len as usize,
                                    entry.codec,
                                    decomp_ctx,
                                )?;
                                decode_v2_page(
                                    raw,
                                    entry,
                                    field,
                                    meta.shared.narrow_decimal_i64,
                                    meta.shared.dict.as_ref(),
                                    meta.shared.fsst.as_deref(),
                                    scratch,
                                )?
                            };
                            if !field.nullable
                                && vec.may_have_nulls()
                                && (0..vec.len()).any(|r| vec.is_null(r))
                            {
                                exn::bail!(IoError::data_corruption(
                                    "Invalid null in a nonnullable Goose column"
                                ));
                            }
                            vec
                        }
                        PayloadSlotData::SubBlocks(sb_bytes) => {
                            let mut sb_iter = sb_bytes.iter().peekable();
                            let mut parts = Vec::with_capacity(entry.sub_blocks.len());
                            for (sb_idx, sb) in entry.sub_blocks.iter().enumerate() {
                                if let Some((_, bytes)) =
                                    sb_iter.next_if(|&&(idx, _)| idx == sb_idx)
                                {
                                    let part = decode_sub_block_raw(
                                        bytes,
                                        sb,
                                        field,
                                        &mut meta.decomp,
                                        decomp_ctx,
                                        scratch,
                                    )?;
                                    if !field.nullable
                                        && part.may_have_nulls()
                                        && (0..sb.num_rows as usize).any(|r| part.is_null(r))
                                    {
                                        exn::bail!(IoError::data_corruption(
                                            "Invalid null in a nonnullable Goose column"
                                        ));
                                    }
                                    parts.push(part);
                                } else {
                                    parts.push(goose_vector::Vector::Constant(
                                        goose_vector::ConstantVector {
                                            value: goose_ir::ScalarValue::Null(
                                                field.data_type.clone(),
                                            ),
                                            len: sb.num_rows as usize,
                                        },
                                    ));
                                }
                            }
                            let combined = if parts.len() == 1 {
                                parts.pop().unwrap()
                            } else {
                                let refs: Vec<&goose_vector::Vector> = parts.iter().collect();
                                goose_vector::Vector::concat(&field.data_type, &refs)
                                    .map_err(IoError::from_vector)?
                            };
                            if let Some(active_rows) = sparse_indices.as_deref() {
                                combined.take(active_rows)
                            } else {
                                combined
                            }
                        }
                    };
                    decoded_cols[col_idx] = Some(Arc::new(vec));
                } else {
                    exn::bail!(IoError::internal("Missing Goose column page metadata"));
                }
            }
            let (batch, emit_direct) = if let Some(active_rows) = sparse_indices.as_deref() {
                // Sparse page (<25% selectivity): payload columns are already decoded densely
                // for `active_rows`; gather any already-decoded filter columns without building
                // a full-page batch or calling `batch.compact()`.
                let cols = morsel
                    .projection
                    .iter()
                    .map(|&i| {
                        let col = decoded_cols[i].as_ref().expect("decoded column");
                        if evaluated_col[i] {
                            Arc::new(col.take(active_rows))
                        } else {
                            col.clone()
                        }
                    })
                    .collect();
                let dense =
                    RowVector::new_with_rows(morsel.output_schema.clone(), cols, active_rows.len())
                        .map_err(IoError::from_vector)?;
                (dense, false)
            } else {
                let cols = morsel
                    .projection
                    .iter()
                    .map(|&i| decoded_cols[i].as_ref().expect("decoded column").clone())
                    .collect();
                let mut batch =
                    RowVector::new_with_rows(morsel.output_schema.clone(), cols, p_rows)
                        .map_err(IoError::from_vector)?;
                let mut emit_direct = false;
                if let Some(s) = sel {
                    let active = s.active_count();
                    if active < p_rows {
                        // High-selectivity page (>=25%): emit zero-copy with SelectionVector
                        // (matching Parquet), preserving DictionaryVector encodings and avoiding
                        // full-page compact() + RowVector::concat() copies.
                        batch = batch.with_selection(s);
                        emit_direct = true;
                    }
                }
                (batch, emit_direct)
            };
            if batch.active_rows() > 0 {
                if emit_direct || (pending.is_empty() && batch.num_rows >= target_batch_rows) {
                    if !flush_pending(&mut pending, &mut pending_rows, on_batch)? {
                        return Ok(());
                    }
                    if !crate::table_source::emit_window(batch, batch_size.max(1), on_batch)? {
                        return Ok(());
                    }
                } else {
                    pending_rows += batch.num_rows;
                    pending.push(batch);
                    if pending_rows >= target_batch_rows
                        && !flush_pending(&mut pending, &mut pending_rows, on_batch)?
                    {
                        return Ok(());
                    }
                }
            }
        }
        flush_pending(&mut pending, &mut pending_rows, on_batch)?;
        Ok(())
    }
}
